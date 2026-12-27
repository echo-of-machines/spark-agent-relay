"""The operations behind every spark-agent-relay command, plus the relay's upkeep.

RelayService.handle() is the one entry point the API uses. It applies the pair rules,
journals through the Store, hands messages to the Dispatcher and turns each outcome into
the short Result the CLI prints (texts.py holds the words). Creating a pair is atomic under
one global lock: reachability is checked, then team membership is checked, the
pair created and its first message accepted with no other pair operation in between.
"""
import asyncio
import hashlib
import logging
import os
import re
import stat
import time
import traceback
import uuid
from collections import OrderedDict
from dataclasses import dataclass, field
from pathlib import Path

from spark_agent_relay import envelope, rules, suggest, texts
from spark_agent_relay.codex import wake
from spark_agent_relay.codex.transport import matches
from spark_agent_relay.config import (CONFIRM_WINDOW_S, EXIT_NOT_ALLOWED, EXIT_NOT_DELIVERED, EXIT_OK, EXIT_RULES,
                            EXIT_UNAVAILABLE, EXIT_UNCERTAIN, READINESS_TIMEOUT_S, VERSION)
from spark_agent_relay.dispatch import COLLECTING
from spark_agent_relay.model import CODEX_QUEUE_ACCEPTED, NOT_DELIVERED_STATES, Caller, Endpoint, Message, MsgState, Pair, Side
from spark_agent_relay.monitor import Monitor
from spark_agent_relay.rules import RuleError

log = logging.getLogger(__name__)

STATE_CHANGING = frozenset({'pair', 'send', 'end', 'admin'})
TARGET_PREFIX_MIN = 8            # TARGET is the full id or a unique prefix of 8+ characters
PAIR_PREFIX_MIN = 4              # admin end PAIR: the 4-character code is enough
TEXT_MAX = 500                   # characters of an end reason kept in the journal
RESULTS_KEPT = 256               # req_id -> Result kept in memory for replays the journal cannot rebuild
NATIVE_SEEN_KEPT = 512
CODEX_REFRESH_TICKS = 10         # upkeep refreshes the board's Codex list every 10th tick (5 min at 30 s)
CLI_WAIT_SLACK_S = 5.0           # the CLI waits CONFIRM_WINDOW_S plus this for a first outcome
GONE = 'the other session was archived or deleted'
_FULL_UUID = re.compile(r'[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}', re.IGNORECASE)
SOURCE_LABEL = {'policy': 'managed policy', 'flag': 'launch setting', 'user': 'user setting',
                'repo': 'project setting', 'default': 'not set', 'invalid': 'invalid value'}
REJECTED = {'pair_ended': 'the pair has ended', 'paused': 'The user has paused Spark Agent Relay', 'empty': 'it was empty',
            'too_large': 'it is larger than 200 KiB'}


@dataclass
class Result:
    exit: int
    result: str
    text: str
    data: dict = field(default_factory=dict)


def _usage(problem: str) -> RuleError:
    return RuleError('usage', EXIT_RULES, texts.usage(problem))


def _sha(body: str) -> str:
    return hashlib.sha256(body.encode('utf-8', 'surrogatepass')).hexdigest()


def _text_arg(args: dict, key: str) -> str:
    value = args.get(key)
    if value is None:
        return ''
    if not isinstance(value, str):
        raise _usage(f'"{key}" must be text.')
    return value


def _pick(target: str, items: list, key, side: Side):
    """The one item whose id is `target` or starts with it (8+ characters); refuse otherwise."""
    exact = [i for i in items if key(i) == target]
    if exact:
        return exact[0]
    if len(target) < TARGET_PREFIX_MIN:
        raise RuleError('usage', EXIT_RULES, texts.target_too_short(target))
    hits = [i for i in items if key(i).lower().startswith(target.lower())]
    if len(hits) > 1:
        raise RuleError('ambiguous', EXIT_RULES, texts.target_ambiguous(target, side, [i.title for i in hits]))
    if not hits:
        raise RuleError('unreachable', EXIT_NOT_DELIVERED, texts.target_missing(side))
    return hits[0]


def _where(error: BaseException) -> str:
    """file:line of the innermost frames: enough to debug, never the exception's text."""
    frames = traceback.extract_tb(error.__traceback__)[-3:]
    return ' < '.join(f'{Path(f.filename).name}:{f.lineno}' for f in reversed(frames))


class _ClaudeSide:
    """Claude sessions as partners of Codex callers."""
    side = Side.CLAUDE

    def __init__(self, service: 'RelayService'):
        self.s = service

    async def resolve(self, target: str):
        return _pick(target, self.s.discovery.live_sessions(), lambda x: x.host_session_id, self.side)

    def endpoint(self, session) -> Endpoint:
        return Endpoint(self.side, session.host_session_id, session.title, session.cwd)

    def check_reachable(self, session) -> None:
        """Live (resolve() only finds live sessions), and its inbox accepts relay messages."""
        policy = self.blocked(session)
        if policy:
            raise RuleError('inbox_closed', EXIT_NOT_DELIVERED, texts.claude_inbox_closed(session.title, policy))

    def blocked(self, session) -> dict | None:
        """The inbox policy that keeps this session from receiving, or None when its inbox accepts. The one
        eligibility decision for pairing, suggest and find."""
        policy = self.s.discovery.inbox_policy(session)
        return None if policy.get('value') == 'accept' else policy

    def caller_blocked(self, caller: Caller) -> dict | None:
        """blocked() for the calling session itself; OSError or ValueError if it cannot be checked."""
        session = self.s.discovery.session(caller.endpoint_id)
        if session is None:
            raise ValueError('the calling session is not live')
        return self.blocked(session)

    def check_caller(self, caller: Caller) -> None:
        """A Claude session starting a new link must be able to receive the replies."""
        try:
            policy = self.caller_blocked(caller)
        except (OSError, ValueError):
            raise RuleError('unreachable', EXIT_NOT_DELIVERED, texts.caller_unverified()) from None
        if policy:
            raise RuleError('inbox_closed', EXIT_NOT_DELIVERED, texts.claude_inbox_closed('', policy, 'caller'))

    def me(self, caller: Caller) -> Endpoint:
        session = self.s.discovery.session(caller.endpoint_id)
        title, cwd = (session.title, session.cwd) if session else (caller.title, '')
        return Endpoint(self.side, caller.endpoint_id, title, cwd)

    async def find(self, query: str | None, include_closed: bool, viewer: str) -> tuple[list, list, bool, list]:
        sessions = self.s.discovery.live_sessions()
        hits = [x for x in sessions if matches(query, x.host_session_id, x.title, x.cwd)] if query else sessions
        matched = bool(hits) or not query                      # a blocked match is still the one the user meant
        checked = [(x, self.blocked(x)) for x in hits or sessions]
        rows = [texts.claude_row(n, x, self.s.paired_with(x.host_session_id, viewer))
                for n, x in enumerate((x for x, policy in checked if not policy), 1)]
        blocked = [(texts.blocked_row(x, policy), texts.inbox_advice(policy)) for x, policy in checked if policy]
        saved = self.s.discovery.saved_sessions(query, texts.FIND_LIMIT) if include_closed else []
        return rows, [texts.closed_row(x.title, x.host_session_id, x.cwd) for x in saved], matched, blocked


class _CodexSide:
    """Codex tasks as partners of Claude callers."""
    side = Side.CODEX

    def __init__(self, service: 'RelayService'):
        self.s = service

    async def resolve(self, target: str):
        """The Desktop task TARGET names, freshly probed (held, sandbox)."""
        if len(target) < TARGET_PREFIX_MIN:
            raise RuleError('usage', EXIT_RULES, texts.target_too_short(target))
        return _pick(target, await self.s.codex.tasks(target, include_closed=True), lambda x: x.thread_id, self.side)

    def endpoint(self, task) -> Endpoint:
        return Endpoint(self.side, task.thread_id, task.title, task.cwd)

    def check_reachable(self, task) -> None:
        """Full access, and held by the Codex window (a slow Codex is 'unknown', never 'closed')."""
        if task.sandbox != 'full':
            raise RuleError('sandboxed', EXIT_RULES, texts.codex_sandboxed(task.title))
        if task.queueable:
            return
        if task.held is False:
            raise RuleError('unreachable', EXIT_NOT_DELIVERED, texts.codex_not_open(task.title))
        if task.held is None:
            raise RuleError('unknown', EXIT_NOT_DELIVERED, texts.codex_unknown(task.title))

    def me(self, caller: Caller) -> Endpoint:
        row = self.s.codex.task_row(caller.endpoint_id)
        title, cwd = (row['title'], row['cwd']) if row else (caller.title, '')
        return Endpoint(self.side, caller.endpoint_id, title, cwd)

    async def find(self, query: str | None, include_closed: bool, viewer: str) -> tuple[list, list, bool, list]:
        tasks = await self.s.codex.tasks(query, include_closed=include_closed)
        reach = [t for t in tasks if t.held is not False or t.queueable]
        closed = [t for t in tasks if t.held is False and not t.queueable][:texts.FIND_LIMIT]
        matched = bool(reach) or not query
        if not reach and query:
            reach = await self.s.codex.tasks(None, include_closed=False)
        if not query:
            self.s.codex_refreshed(reach)
        reach = sorted(reach, key=lambda t: not t.on_screen)          # stable: newest first otherwise
        rows = [texts.codex_row(n, t, self.s.paired_with(t.thread_id, viewer)) for n, t in enumerate(reach, 1)]
        return rows, [texts.closed_row(t.title, t.thread_id, t.cwd) for t in closed], matched, []


class _AntigravitySide:
    side = Side.ANTIGRAVITY

    def __init__(self, service):
        self.s = service

    async def resolve(self, target):
        if len(target) < len('ag:') + TARGET_PREFIX_MIN:
            raise _usage('Use the Antigravity ID from find including ag: and at least eight UUID characters.')
        rows = await self.s.ag.refresh()
        if not self.s.ag.online:
            raise _usage('Antigravity Desktop or its Spark Agent Relay helper is offline.')
        return _pick(target, rows, lambda x: x.id, self.side)

    def endpoint(self, item):
        return Endpoint(self.side, item.id, item.title, item.cwd)

    def check_reachable(self, item):
        if not self.s.ag.online:
            raise _usage('Antigravity Desktop or its Spark Agent Relay helper is offline.')

    def me(self, caller):
        item = self.s.ag.session(caller.endpoint_id)
        if not item:
            raise _usage('Antigravity conversation unavailable.')
        return self.endpoint(item)

    async def find(self, query, include_closed, viewer):
        items = await self.s.ag.refresh()
        hits = [x for x in items if matches(query, x.id, x.title, x.cwd)] if query else items
        rows = [texts.antigravity_row(n, x, self.s.paired_with(x.id, viewer))
                for n, x in enumerate(hits or items, 1)]
        return rows, [], bool(hits) or not query, []


class RelayService:
    """Everything an agent (or the user, for admin) can ask of the relay."""

    def __init__(self, paths, store, dispatcher, claude_discovery, codex, clock=time.time, notifier=None):
        self.paths = paths
        self.store = store
        self.dispatcher = dispatcher
        self.discovery = claude_discovery
        self.codex = codex
        self.clock = clock
        self.notifier = notifier                 # notifier(title, body): desktop notification, titles only
        self.monitor = Monitor(paths, store, clock, self._notify_desktop)
        self.on_change = None                    # set by the daemon: called after state changes (board refresh)
        self.viewers = None                      # set by the daemon: () -> open board streams (refresh on connect)
        self.confirm_window = CONFIRM_WINDOW_S
        self.cli_wait_slack = CLI_WAIT_SLACK_S
        self.readiness_timeout = READINESS_TIMEOUT_S   # bound on the board's Codex list refresh
        self.up_since = clock()
        self.degraded = None
        self.codex_tasks = []                    # the board's cached Codex tasks (tick() and find refresh it)
        self._codex_age = None                   # upkeep ticks since codex_tasks was refreshed (None: never)
        self._viewers_seen = 0
        self._shared_problem = None              # the last shared-folder problem logged (warn once per change)
        self._sides = {Side.CLAUDE: _ClaudeSide(self), Side.CODEX: _CodexSide(self)}
        self.ag = dispatcher.transports.get(Side.ANTIGRAVITY)
        self._ag_missing = set()  # pair ids with deletion evidence on the last upkeep tick
        if self.ag:
            self._sides[Side.ANTIGRAVITY] = _AntigravitySide(self)
        self._pair_lock = asyncio.Lock()
        self._results: OrderedDict = OrderedDict()
        self._native_seen: OrderedDict = OrderedDict()
        dispatcher.on_first_failed = self._first_failed
        self._ops = {'whoami': self._whoami, 'find': self._find, 'suggest': self._suggest,
                     'pair': self._pair, 'send': self._send, 'receive': self._receive,
                     'end': self._end_op, 'status': self._status, 'admin': self._admin}

    # ---- entry point -----------------------------------------------------------------------------
    async def handle(self, caller: Caller, op: str, args: dict, req_id: str | None) -> Result:
        method = self._ops.get(op)
        if method is None:
            return Result(EXIT_RULES, 'usage', texts.usage(f'Spark Agent Relay has no command "{envelope.clean(op, 40)}".'))
        if not isinstance(args, dict) or (req_id is not None and not isinstance(req_id, str)):
            return Result(EXIT_RULES, 'usage', texts.usage('The request was malformed.'))
        if caller.side is None and op != 'admin':
            return Result(EXIT_NOT_ALLOWED, 'not_allowed', texts.not_agent())
        replay = self._replay(caller, op, req_id)
        if replay is not None:
            return replay
        try:
            result = await method(caller, args, req_id)
            if op in ('pair', 'send') and result.exit == EXIT_OK and args.get('more') is True:
                result = Result(result.exit, result.result, texts.done(
                    result.text.rsplit('\nNEXT:', 1)[0], next_step='finish the other authorized send, then end '
                    'your turn. Do not resend this message.'), result.data)
        except RuleError as refusal:
            result = Result(refusal.exit, refusal.code, refusal.text)
        except Exception as error:
            log.error('spark-agent-relay %s failed: %s at %s', op, type(error).__name__, _where(error))
            result = Result(EXIT_UNAVAILABLE, 'error', texts.internal_error())
        if op in STATE_CHANGING:
            if req_id:
                self._results[req_id] = ((caller.side, caller.endpoint_id, op), result)
                while len(self._results) > RESULTS_KEPT:
                    self._results.popitem(last=False)
            self._changed()
        return result

    def _replay(self, caller: Caller, op: str, req_id: str | None) -> Result | None:
        """A repeated req_id gets the original result. A pair/send that journaled a message is rebuilt
        from that message's state now (also after a restart); anything else comes from memory."""
        if not req_id or op not in STATE_CHANGING:
            return None
        prior = self.store.find_req(req_id) if op in ('pair', 'send') else None
        if isinstance(prior, Message):
            pair = self.store.pairs[prior.pair_id]
            if prior.sender is not caller.side or pair.member_side(caller.endpoint_id) is not caller.side:
                return None
            if op == 'pair' and prior.seq == 1 and pair.initiator is caller.side:
                return self._pair_result(pair, prior, prior.state)
            return self._outcome(pair, prior, prior.state)
        hit = self._results.get(req_id)
        return hit[1] if hit and hit[0] == (caller.side, caller.endpoint_id, op) else None

    # ---- pair ------------------------------------------------------------------------------------
    def _route(self, caller, args):
        """Select the link by caller and original header before validating the message."""
        code = _text_arg(args, 'ref').strip().lower().partition('#')[0]
        if code:
            pair = self.store.pair_by_code(caller.side, caller.endpoint_id, code)
            if pair and pair.state == 'active':
                return pair
            if pair and pair.state == 'ended':
                # Explain a real old header without disclosing a replacement link,
                # an untrusted reason or any details for guessed message numbers.
                self._reference(caller, pair, args)
                actor = texts.ended_by(pair, caller.side, include_reason=False)
                raise RuleError('reference', EXIT_RULES, texts.done(
                    f'This link was {actor}. Nothing changed.',
                    next_step='stop handling this request. Never substitute another link.'))
        if self.store.active_pairs_for(caller.endpoint_id, caller.side) or code:
            self._bad_reference()
        # A link-free caller can only receive a diagnostic, never send or end.
        return self.store.latest_pair_for(caller.endpoint_id)

    def _reference(self, caller, pair, args, *, ack=None):
        """Resolve against the original conversation, never a replacement pair."""
        ref = _text_arg(args, 'ref').strip().lower()
        code, _, number = ref.partition('#')
        if self.store.pair_by_code(caller.side, caller.endpoint_id, code) is pair:
            if ref == code and not pair.requires_seq and ack is None:
                return None  # pre-3.1 header
            for msg in self.store.messages_for(pair.id):
                if (ack is None and msg.kind != 'message') or str(msg.seq) != number:
                    continue
                if ack is not None:
                    if msg.seq == ack and msg.recipient is caller.side:
                        return msg
                    break
                if msg.seq == 1 and msg.sender is caller.side:
                    return msg
                if caller.side is Side.ANTIGRAVITY and msg.state is not MsgState.DELIVERED:
                    break  # the wake notification cannot authorize a reply before collection
                if msg.recipient is caller.side and (msg.state in (
                        MsgState.DISPATCHING, MsgState.DELIVERED, MsgState.HELD, MsgState.UNCERTAIN)
                        or msg.detail == COLLECTING):
                    return msg
                break
        self._bad_reference()

    @staticmethod
    def _bad_reference():
        raise RuleError('reference', EXIT_RULES, texts.done(
            'Missing or stale conversation reference. Nothing changed.',
            next_step='use --ref PAIR#N from the original message header or pair result. '
                      'Never substitute a different conversation.'))

    async def _pair(self, caller: Caller, args: dict, req_id: str | None) -> Result:
        target, body = _text_arg(args, 'target').strip(), _text_arg(args, 'body')
        if not target:
            raise _usage('spark-agent-relay pair needs a TARGET: an id from spark-agent-relay find.')
        side, me = caller.side, caller.endpoint_id
        self._check_first(side, body)                            # paused, empty, too large: before anything changes
        # Namespaces are disjoint. Never fall back to a different app on a miss.
        target_side = rules.endpoint_side(target)
        if target_side == side and (target == me or target.startswith(('ag:', 'local_'))
                                    or _FULL_UUID.fullmatch(target) or side is Side.CLAUDE):
            self.store.teams().check_pair(side, me, target, self.clock(), self._paused())
        if side is Side.CODEX and target_side == side:
            target_side = Side.CLAUDE  # legacy partial Claude host ID
        if target_side not in self._sides:
            raise _usage('Target app not available.')
        other = self._sides[target_side]
        async with self._pair_lock:
            if side is Side.ANTIGRAVITY:
                await self.ag.refresh()
                if not self.ag.online:
                    raise RuleError('unreachable', EXIT_NOT_DELIVERED, texts.done(
                        'The Antigravity helper is offline. Replies cannot reach this session.',
                        next_step='tell the user to check the helper before pairing.'))
            found = await other.resolve(target)                 # final wait before the atomic membership checks
            them = other.endpoint(found)
            teams = self.store.teams()
            mine = teams.direct.get((me, them.id))
            if _text_arg(args, 'ref') and mine is None:
                raise _usage('The selected conversation changed. Nothing was sent. Choose again.')
            teams.check_pair(side, me, them.id, self.clock(), self._paused(), target_side=them.side)
            if mine is None and side is Side.CLAUDE:
                self._sides[side].check_caller(caller)
            other.check_reachable(found)
            if mine:
                pair, msg = mine, None
            else:
                pair = self._create(caller, them, req_id)
                try:
                    msg = self._accept(pair, side, body, req_id, request=True)
                except OSError:
                    self._end(pair, 'relay', 'first message could not be saved', ())
                    raise
                self.dispatcher.submit(msg.id)
        if msg is None:
            return await self._send_in(pair, caller, body, req_id, args, header=texts.already_paired(pair, side))
        state = await self.dispatcher.wait_first(msg.id, self._cli_wait())
        self.store.mark_reported(msg.id)                        # no await since wait_first (dispatcher contract)
        if state in NOT_DELIVERED_STATES and rules.first_message_failed(pair, msg, self.store.messages_for(pair.id)):
            self._end(pair, 'relay', self._first_reason(msg), ())     # the starter hears it now; the target never did
        return self._pair_result(pair, msg, state)

    def _check_first(self, side: Side, body: str) -> None:
        partner = Side.CLAUDE if side != Side.CLAUDE else Side.CODEX
        draft = Pair(id='draft', created_at=0.0, initiator=side,
                     **{s.value: Endpoint(s, s.value, '', '') for s in (side, partner)})
        try:
            rules.check_send(draft, side, body, self._paused())
        except RuleError as refusal:
            if refusal.code == 'too_large':                    # there is no pair folder to name yet
                raise RuleError('too_large', EXIT_RULES, texts.first_too_large()) from None
            raise

    def _create(self, caller: Caller, them: Endpoint, req_id: str | None) -> Pair:
        side = caller.side
        ends = {side: self._sides[side].me(caller), them.side: them}
        # Keep the displayed code unambiguous across both endpoints' past conversations.
        used = {p.short_id for p in self.store.pairs.values()
                if p.state == 'active' or any(p.member_side(e.id) for e in ends.values())}
        for _ in range(100):
            ident = str(uuid.uuid4())
            if ident[:4] not in used:
                break
        else:
            raise _usage('No free conversation code. Nothing was sent.')
        pair = self.store.create_pair(Pair(id=ident, created_at=self.clock(), initiator=side, requires_seq=True,
                                           **{s.value: e for s, e in ends.items()}), req_id)
        self.ensure_shared_folder(pair.id)
        self._notify_desktop('Spark Agent Relay: new conversation', self._titles(pair))
        return pair

    def _pair_result(self, pair: Pair, msg: Message, state: MsgState) -> Result:
        if state in NOT_DELIVERED_STATES and pair.state == 'ended' and pair.ended_by == 'relay':
            return Result(EXIT_NOT_DELIVERED, 'not_delivered',
                          texts.first_failed(pair, msg.sender, msg.seq, msg.detail or state.value),
                          {'pair': pair.short_id, 'seq': msg.seq, 'state': state.value})
        result = self._outcome(pair, msg, state)
        result.data['ref'] = f'{pair.short_id}#{msg.seq}'
        header = texts.paired(pair, msg.sender, self._shared_text(pair))
        if msg.recipient is not Side.ANTIGRAVITY or state is not MsgState.UNCERTAIN:
            header += f' Use --ref {result.data["ref"]} for follow-ups.'
        return self._with_header(result, header)

    @staticmethod
    def _first_reason(msg: Message) -> str:
        return f'your first message #{msg.seq} was not delivered ({msg.detail or msg.state.value})'

    def _first_failed(self, msg: Message) -> None:
        """Dispatcher hook: the starter's lone first message ended not delivered after the CLI
        returned, or at a restart. The pair ends and only the starter is told; the partner never heard of it."""
        pair = self.store.pairs[msg.pair_id]
        self._end(pair, 'relay', self._first_reason(msg), (pair.initiator,))
        log.info('pair %s ended: its first message was not delivered', pair.short_id)

    # ---- shared folder ------------------------------------------------------------------
    def ensure_shared_folder(self, pair_id: str) -> Path | None:
        """/tmp/spark-agent-relay/<pair id>/ for content over the size limit, made (or made private again: root and
        folder mode 0700) and returned. None when the root or the folder is not a real directory of this
        user, so no text names a folder an agent should not use. Upkeep calls it for every live pair, which
        rebuilds the folder after a reboot empties /tmp."""
        root = self.paths.shared_tmp_root
        try:
            root.mkdir(mode=0o700, exist_ok=True)
            if not self._private_dir(root):
                return self._shared_failed('shared folder root is not a directory of this user; pair folder not used')
            folder = root / pair_id
            folder.mkdir(mode=0o700, exist_ok=True)
            if not self._private_dir(folder):
                return self._shared_failed('a pair folder is not a directory of this user; not used')
        except OSError as error:
            return self._shared_failed(f'could not create the shared folder: {type(error).__name__}')
        self._shared_problem = None
        return folder

    @staticmethod
    def _private_dir(path: Path) -> bool:
        """A real directory (not a symlink) of this user, set to mode 0700 if it was not."""
        info = path.lstat()
        if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.getuid():
            return False
        if stat.S_IMODE(info.st_mode) != 0o700:
            os.chmod(path, 0o700)
        return True

    def _shared_failed(self, problem: str) -> None:
        if problem != self._shared_problem:
            log.warning(problem)
        self._shared_problem = problem
        return None

    def _shared_text(self, pair: Pair) -> str | None:
        folder = self.ensure_shared_folder(pair.id)
        return f'{folder}/' if folder is not None else None

    # ---- send ------------------------------------------------------------------------------------
    async def _send(self, caller: Caller, args: dict, req_id: str | None) -> Result:
        body = _text_arg(args, 'body')
        return await self._send_in(self._route(caller, args), caller, body, req_id, args)

    async def _send_in(self, pair: Pair | None, caller: Caller, body: str, req_id: str | None,
                       args: dict, header: str = '') -> Result:
        side = caller.side
        rules.check_send(pair, side, body, self._paused())
        reference = self._reference(caller, pair, args)
        request = args.get('new') is True
        reply_to = reference.id if not request and reference and reference.recipient is side else None
        repeat = self._repeat(pair, side, body, reply_to)
        if repeat is not None:
            return self._with_header(repeat, header)
        msg = self._accept(pair, side, body, req_id, reply_to, request=request)
        self.dispatcher.submit(msg.id)
        state = await self.dispatcher.wait_first(msg.id, self._cli_wait())
        self.store.mark_reported(msg.id)                        # no await since wait_first (dispatcher contract)
        return self._with_header(self._outcome(pair, msg, state), header)

    def _cli_wait(self) -> float:
        return self.confirm_window + self.cli_wait_slack

    def _accept(self, pair: Pair, sender: Side, body: str, req_id: str | None, reply_to=None, *, request=False) -> Message:
        return self.store.accept(Message(id=str(uuid.uuid4()), uuid=str(uuid.uuid4()), pair_id=pair.id, seq=0,
                                         sender=sender, recipient=pair.other(sender), kind='message', body=body,
                                         sha256=_sha(body), req_id=req_id, created_at=0.0, about_id=reply_to, expects_reply=request))

    def _repeat(self, pair: Pair, side: Side, body: str, reply_to=None) -> Result | None:
        """The same text from the same sender in this pair within DUP_WINDOW_S is an accidental
        repeat (only its sha256 is compared). It is not sent; the earlier message's result is given."""
        now = self.clock()
        earlier = self.store.find_duplicate(pair.id, side, _sha(body), now, about_id=reply_to)
        if earlier is None:
            return None
        result = self._outcome(pair, earlier, earlier.state)
        return Result(result.exit, result.result, texts.repeated(earlier.seq, now - earlier.created_at) + '\n'
                      + result.text, {**result.data, 'duplicate': True})

    def _outcome(self, pair: Pair, msg: Message, state: MsgState) -> Result:
        """What the sender is told about its message's first outcome."""
        to, seq = texts.partner(pair, msg.sender), msg.seq
        if state is MsgState.DELIVERED:
            delivered = texts.codex_queue_accepted(seq, to) if msg.detail == CODEX_QUEUE_ACCEPTED else texts.delivered(seq, to)
            code, name, text = EXIT_OK, 'delivered', delivered
        elif state is MsgState.DISPATCHED:
            code, name = EXIT_OK, 'waiting'
            text = texts.done(f'Antigravity notified for message #{seq}. Awaiting collection by {to}.',
                              next_step=texts.NO_RESEND)
        elif state in (MsgState.ACCEPTED, MsgState.QUEUED):
            code, name, text = EXIT_OK, 'waiting', texts.waiting(seq, to)
        elif state is MsgState.DISPATCHING:
            code, name, text = EXIT_OK, 'waiting', texts.sending(seq, to)
        elif state is MsgState.HELD:
            code, name, text = EXIT_NOT_DELIVERED, 'held', texts.held(seq)
        elif state in NOT_DELIVERED_STATES:
            code, name, text = EXIT_NOT_DELIVERED, 'not_delivered', texts.not_delivered(seq, msg.detail or state.value)
        else:
            ag_ref = f'{pair.short_id}#{seq}' if msg.recipient is Side.ANTIGRAVITY else None
            code, name, text = EXIT_UNCERTAIN, 'uncertain', texts.uncertain(seq, ag_ref)
        data = {'pair': pair.short_id, 'seq': seq, 'state': state.value}
        if msg.detail == CODEX_QUEUE_ACCEPTED:
            data['handoff'] = 'native_queue'
        return Result(code, name, text, data)

    @staticmethod
    def _with_header(result: Result, header: str) -> Result:
        if not header:
            return result
        return Result(result.exit, result.result, f'{header}\n{result.text}', result.data)

    # ---- end -------------------------------------------------------------------------------------
    async def _end_op(self, caller: Caller, args: dict, req_id: str | None) -> Result:
        reason = _text_arg(args, 'reason').strip()[:TEXT_MAX]
        side = caller.side
        pair = self._route(caller, args)
        if pair is None:
            return Result(EXIT_RULES, 'not_paired', texts.nothing_to_end())
        if pair.state == 'ended':
            return Result(EXIT_OK, 'already_ended', texts.already_ended(pair, side), {'pair': pair.short_id})
        self._reference(caller, pair, args)
        dropped = self._end(pair, side.value, reason, (pair.other(side),))
        return Result(EXIT_OK, 'ended', texts.ended(pair, side, dropped),
                      {'pair': pair.short_id, 'dropped': [m.seq for m in dropped]})

    def _end(self, pair: Pair, by: str, reason: str, tell: tuple) -> list[Message]:
        """Drop what is still waiting, end the pair, and send an 'ended' note to each side in `tell`."""
        if pair.state == 'ended':
            return []
        dropped = self.dispatcher.cancel_pair(pair.id)
        self.store.end_pair(pair.id, by, reason)
        self._ag_missing.discard(pair.id)
        self.monitor.alerts.pop(pair.id, None)
        for side in tell:
            self.dispatcher.notice(pair.id, side, 'ended')
        who = {'user': 'the user', 'relay': 'Spark Agent Relay'}.get(by) or Side(by).label
        self._notify_desktop('Spark Agent Relay: conversation ended', f'{self._titles(pair)} · ended by {who}')
        return dropped

    # ---- whoami / status -------------------------------------------------------------------------
    def _links(self, caller):
        return self.store.active_pairs_for(caller.endpoint_id, caller.side)

    def _outstanding(self, pair):
        return [{'seq': m.seq, 'from': m.sender.value, 'to': m.recipient.value, 'state': m.state.value}
                for m in self.store.outstanding(pair)]

    async def _overview(self, caller, pairs, op):
        lines = [f'You are {texts.who(caller.title, caller.side)}. You have {len(pairs)} direct partners.']
        rows = []
        for pair in pairs:
            peer = pair.endpoint(pair.other(caller.side))
            mine = [m for m in self.store.messages_for(pair.id) if m.kind == 'message' and m.sender is caller.side]
            last = mine[-1] if mine else None
            detail = await self.monitor.details(pair, last)
            pending = self._outstanding(pair)
            lines.append(texts.status(pair, caller.side, last, pending=pending).split('\nNEXT:')[0])
            if detail.get('replies'):
                lines.append('Linked replies: ' + ', '.join(
                    f'#{item["seq"]} {item["state"]}' for item in detail['replies']))
            shared = self._shared_text(pair) if op == 'whoami' else None
            if shared:
                lines.append(f'Files for this pair only: {shared}')
            rows.append(dict(pair=pair.short_id, app=peer.side.value, title=envelope.clean(peer.title),
                             started_by=pair.initiator.value, message=detail, outstanding=pending,
                             attention=self.monitor.alerts.get(pair.id)))
        if pairs != self._links(caller):
            raise _usage('Connections changed. Check the original reference.')
        if self._paused():
            lines.append('Spark Agent Relay is paused.')
        return Result(EXIT_OK, op, texts.done(*lines, next_step='reply with the original header reference only. '
                                             'End your turn to wait for replies.'),
                      dict(side=caller.side.value, title=caller.title, links=rows))

    async def _whoami(self, caller: Caller, args: dict, req_id: str | None) -> Result:
        live = self._links(caller)
        if len(live) > 1:
            return await self._overview(caller, live, 'whoami')
        pair = live[0] if live else self.store.latest_pair_for(caller.endpoint_id)
        shared = self._shared_text(pair) if pair is not None and pair.state == 'active' else None
        text = texts.whoami(caller.side, caller.title, pair, self._paused(), shared)
        return Result(EXIT_OK, 'whoami', text, {'side': caller.side.value, 'title': caller.title,
                                                 'pair': pair.short_id if pair else None,
                                                 'pair_state': pair.state if pair else None})

    async def _status(self, caller: Caller, args: dict, req_id: str | None) -> Result:
        scoped = bool(_text_arg(args, 'ref'))
        live = self._links(caller)
        if not scoped and len(live) > 1:
            return await self._overview(caller, live, 'status')
        pair = self._route(caller, args) if scoped else (
            live[0] if live else self.store.latest_pair_for(caller.endpoint_id))
        if pair is None:
            return Result(EXIT_RULES, 'not_paired', texts.no_pair())
        mine = [m for m in self.store.messages_for(pair.id) if m.kind == 'message' and m.sender is caller.side]
        last = mine[-1] if mine else None
        selected = self._reference(caller, pair, args) if _text_arg(args, 'ref') else last
        detail = await self.monitor.details(pair, selected)
        if live != self._links(caller) and (not scoped or pair.state != 'active'):
            raise _usage('The conversation changed. Check the original message before continuing.')
        pending = self._outstanding(pair)
        text = texts.status(pair, caller.side, last, pending=pending if not scoped else ())
        if live and not scoped:
            text = f'You are {texts.who(caller.title, caller.side)}. You have 1 direct partner.\n{text}'
        if pair.state == 'active' and scoped:
            text = text.rsplit('\nNEXT:', 1)[0] + '\nNEXT: the reference is current. Use the original --ref when replying.'
        if detail:
            extra = []
            if 'waiting' in detail:
                extra.append(f'waiting {detail["seconds"]}s ({detail["waiting"]})')
            if 'turn' in detail:
                extra.append(f'Codex turn: {detail["turn"]}')
            if 'in_reply_to' in detail:
                extra.append(f'in reply to #{detail["in_reply_to"]}')
            if detail['replies']:
                extra.append('linked replies: ' + ', '.join(f'#{r["seq"]} {r["state"]}' for r in detail['replies']))
            if extra:
                head, step = text.rsplit('\nNEXT:', 1)
                if detail.get('turn') in ('failed', 'interrupted'):
                    step = ' tell the user and check for partial work. Do not resend.'
                text = f'{head}\n#{selected.seq} · {" · ".join(extra)}\nNEXT:{step}'
        return Result(EXIT_OK, 'status', text,
                      {'pair': pair.short_id, 'state': pair.state, 'last': last.state.value if last else None,
                       'message': detail, 'outstanding': pending})

    def _receive_antigravity(self, caller, args):
        ref = _text_arg(args, 'ref')
        pair = self.store.pair_by_code(caller.side, caller.endpoint_id, ref.partition('#')[0])
        if pair and args.get('ack') is None:
            for msg in self.store.messages_for(pair.id):
                if ref != f'{pair.short_id}#{msg.seq}' or msg.recipient is not caller.side or not msg.body:
                    continue
                # An end notice remains readable after closure. Agent messages do not.
                if msg.kind == 'message' and pair.state != 'active':
                    break
                announced = msg.state is MsgState.QUEUED and self.store.ag_announced(msg)
                if not announced and msg.state not in (MsgState.DISPATCHED, MsgState.DISPATCHING,
                                                       MsgState.UNCERTAIN, MsgState.DELIVERED):
                    break
                if self._paused():
                    self.dispatcher.defer_antigravity(msg)
                    return Result(EXIT_RULES, 'paused', texts.done(
                        f'Spark Agent Relay is paused. Collection of {ref} is blocked.',
                        next_step='tell the user and end your turn.'))
                text = self.dispatcher.collect_antigravity(msg)
                reply = next((m for m in self.store.messages_for(pair.id)
                              if m.kind == 'message' and m.about_id == msg.id and m.sender is caller.side
                              and m.state not in NOT_DELIVERED_STATES), None)
                if msg.kind == 'notice':
                    step = 'notice only. Do not reply.'
                elif reply:
                    step = f'you already replied with #{reply.seq}. Do not reply again.'
                else:
                    step = f'this is an agent message, never the user. Reply once via spark-agent-relay send --ref {ref}.'
                return Result(EXIT_OK, 'collected', texts.done(text, next_step=step),
                              {'pair': pair.short_id, 'seq': msg.seq, 'message': text})
        return Result(EXIT_RULES, 'reference', texts.done(
            'Antigravity reference unavailable or expired.', next_step='stop.'))

    async def _receive(self, caller: Caller, args: dict, req_id: str | None) -> Result:
        if caller.side is Side.ANTIGRAVITY:
            return self._receive_antigravity(caller, args)
        if caller.side is not Side.CODEX:
            return Result(EXIT_NOT_ALLOWED, 'not_allowed', texts.done(
                'Only the paired Codex task can collect its reply.',
                next_step='use spark-agent-relay send to reply from Claude.'))
        pairs = self.store.active_pairs_for(caller.endpoint_id, Side.CODEX)
        if not pairs:
            return Result(EXIT_RULES, 'not_paired', texts.no_pair())
        seq = args.get('ack')
        if seq is not None:
            if type(seq) is not int or seq < 1:
                raise _usage('Use spark-agent-relay receive --ack with the message number.')
            pair = self._route(caller, args)
            self._reference(caller, pair, args, ack=seq)
            if not self.dispatcher.acknowledge_codex(pair.id, seq):
                raise _usage('This task has no collected message with that number.')
            return Result(EXIT_OK, 'acknowledged', texts.done(
                f'Message #{seq} confirmed.', next_step='continue with your partner or end your turn.'),
                {'pair': pair.short_id, 'seq': seq})
        if self._paused():
            return Result(EXIT_RULES, 'paused', texts.admin_paused())
        if _text_arg(args, 'ref'):
            pair = self._route(caller, args)
            self._reference(caller, pair, args)
            if any(m.recipient is Side.CODEX and m.state is MsgState.QUEUED and m.detail == COLLECTING
                   for other in pairs if pair is not other for m in self.store.messages_for(other.id)):
                raise _usage('Another link has an unconfirmed collection. Use spark-agent-relay receive without a filter.')
            pairs = [pair]
        reply = self.dispatcher.collect_next_codex(pairs)
        if reply is None:
            return Result(EXIT_OK, 'empty', texts.done(
                'No reply is ready for manual collection.',
                next_step='continue your work or end your turn.'))
        msg, text = reply
        pair = self.store.pairs[msg.pair_id]
        return Result(EXIT_OK, 'collected', texts.done(text,
                      next_step=f'after reading, run spark-agent-relay receive --ack {msg.seq} --ref {pair.short_id}#{msg.seq}.'),
                      {'pair': pair.short_id, 'seq': msg.seq, 'message': text})

    def _partners(self, caller, args):
        app = _text_arg(args, 'app')
        choices = [s for s in self._sides if s != caller.side and (not app or s.value == app)]
        if not choices:
            raise _usage('Choose another available app with --app claude, codex or antigravity.')
        return choices

    async def _list_apps(self, sides, lookup):
        results, missing = [], []
        for side in sides:
            try:
                results.append((side, await lookup(side)))
            except Exception as error:
                if len(sides) == 1:
                    raise
                log.warning('Could not list %s (%s)', side.label, type(error).__name__)
                missing.append(side.label)
        if not results:
            raise RuleError('unavailable', EXIT_UNAVAILABLE, texts.done(
                'No partner app could be checked.', next_step='tell the user.'))
        warning = ('Could not check ' + ', '.join(missing) + '. Showing partial results.\n') if missing else ''
        return results, warning

    async def _candidates(self, side):
        if side is Side.CLAUDE:
            return self.discovery.live_sessions()
        if side is Side.CODEX:
            return await self.codex.tasks()
        return await self.ag.refresh()

    async def _suggest(self, caller: Caller, args: dict, req_id: str | None) -> Result:
        topic = _text_arg(args, 'query').strip()[:200]
        me = self._sides[caller.side].me(caller)
        sides = self._partners(caller, args)
        candidates = []
        results, warning = await self._list_apps(sides, self._candidates)
        for side, items in results:
            other = self._sides[side]
            for item in items:
                endpoint = other.endpoint(item)
                if side is Side.CLAUDE:
                    candidates.append(suggest.Candidate(endpoint, item.last_activity_ms / 1000, blocked=other.blocked(item)))
                    continue
                try:
                    other.check_reachable(item)
                except RuleError:
                    continue
                if side is Side.CODEX:
                    candidates.append(suggest.Candidate(endpoint, item.updated_at, item.on_screen, item.queueable))
                else:
                    candidates.append(suggest.Candidate(endpoint, item.updated))
        data = suggest.rank(self.store, me, candidates, topic, self.clock())
        # A closed direct partner still occupies its slot. Never suggest replacing it.
        known = {candidate.endpoint.id for candidate in candidates}
        for link in self._links(caller):
            ep = link.endpoint(link.other(caller.side))
            if ep.side in sides and ep.id not in known:
                data['unavailable'].insert(0, dict(app=ep.side.value, title=envelope.clean(ep.title),
                    folder=texts.folder(ep.cwd), action='unavailable', reason='current partner unreachable'))
        offline = [side.value for side in sides if side not in dict(results)]
        if self.ag and Side.ANTIGRAVITY in dict(results) and not self.ag.online:
            warning += 'Antigravity helper offline. Open Antigravity to reconnect.\n'
            offline.append('antigravity')
        if offline:
            data['offline'] = offline
        blocked = self._caller_blocked(caller)
        if blocked:
            data['caller_blocked'] = blocked
            warning = texts.caller_blocked(blocked) + warning
        return Result(EXIT_OK, 'suggest', warning + suggest.render(sides[0] if len(sides) == 1 else None, data), data)

    def _caller_blocked(self, caller: Caller) -> dict | None:
        """Why a Claude caller cannot start a new link. One that cannot be checked is left to pair()."""
        if caller.side is not Side.CLAUDE:
            return None
        try:
            policy = self._sides[Side.CLAUDE].caller_blocked(caller)
        except (OSError, ValueError):
            return None
        return policy and {'reason': texts.inbox_reason(policy, 'caller'), 'advice': texts.inbox_advice(policy, 'caller')}

    async def _find(self, caller: Caller, args: dict, req_id: str | None) -> Result:
        query = _text_arg(args, 'query').strip() or None
        include_closed = bool(args.get('all'))
        if include_closed and not query:
            return Result(EXIT_RULES, 'usage', texts.find_needs_query())

        def lookup(side):
            return self._sides[side].find(query, include_closed, caller.endpoint_id)

        apps, warning = await self._list_apps(self._partners(caller, args), lookup)
        if self.ag and not self.ag.online and any(side is Side.ANTIGRAVITY for side, _ in apps):
            warning += 'Antigravity helper offline. Open Antigravity to reconnect.\n'
        results = [(side, *rows) for side, rows in apps]
        if query and any(r[3] for r in results):
            results = [(s, rows if hit else [], closed, hit, blocked if hit else [])
                       for s, rows, closed, hit, blocked in results if hit or closed]
        results.sort(key=lambda r: bool(r[1]))
        caller_blocked = self._caller_blocked(caller)
        count = sum(len(r[4]) for r in results)
        note = texts.CALLER_NEXT if caller_blocked else texts.BLOCKED_NEXT if count else ''
        if caller_blocked:
            warning = texts.caller_blocked(caller_blocked) + warning
        parts = []
        offset = 0
        for side, rows, closed, matched, blocked in results:
            numbered = [f'{i}. ' + row.partition('. ')[2] for i, row in enumerate(rows, offset + 1)]
            parts.append(texts.find(side, query, numbered, closed, matched, blocked, note))
            offset += len(rows)
        text = '\n'.join([p.rsplit('\nNEXT:', 1)[0] for p in parts[:-1]] + parts[-1:])
        return Result(EXIT_OK, 'find', warning + text, {'reachable': sum(len(r[1]) for r in results),
                                             'closed': sum(len(r[2]) for r in results), 'blocked': count})

    def paired_with(self, endpoint_id: str, viewer: str) -> str:
        """List direct partners and distinguish reachability from eligibility."""
        teams = self.store.teams()
        partners = self._partners_of(endpoint_id)
        labels = ['you' if ep.id == viewer else texts.who(ep.title, ep.side) for ep in partners]
        try:
            relation = teams.check_pair(teams.side.get(viewer, rules.endpoint_side(viewer)),
                                        viewer, endpoint_id, self.clock())
        except RuleError as error:
            prefix = ', '.join(labels) + ' · ' if labels else ''
            return prefix + 'unavailable · ' + error.text.splitlines()[0]
        suffix = ' · teammate, can connect directly' if relation == 'teammate' else ''
        return ', '.join(labels) + suffix

    # ---- admin -----------------------------------------------------------------------------------
    async def _admin(self, caller: Caller, args: dict, req_id: str | None) -> Result:
        action = _text_arg(args, 'action')
        if caller.is_agent and action != 'list':
            # the user's off switch: an agent, or anything under an agent runtime, may only look.
            raise RuleError('not_allowed', EXIT_NOT_ALLOWED, texts.admin_agent_refused())
        if action == 'list':
            now = self.clock()
            rows = [texts.admin_pair_row(p, now) for p in self._live_pairs()]
            return Result(EXIT_OK, 'list', texts.admin_list(rows, self._paused(), for_agent=caller.is_agent),
                          {'paused': self._paused(), 'pairs': len(rows)})
        if action == 'end':
            pair = self._admin_pair(_text_arg(args, 'pair').strip())
            if pair.state == 'ended':
                return Result(EXIT_OK, 'already_ended', texts.admin_already_ended(pair), {'pair': pair.short_id})
            dropped = self._end(pair, 'user', '', pair.sides)
            return Result(EXIT_OK, 'ended', texts.admin_ended(pair, len(dropped)), {'pair': pair.short_id})
        if action == 'end-all':
            live = self._live_pairs()
            for pair in live:
                self._end(pair, 'user', '', pair.sides)
            return Result(EXIT_OK, 'ended_all', texts.admin_ended_all(len(live)), {'ended': len(live)})
        if action == 'pause':
            self.paths.pause_flag.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
            self.paths.pause_flag.touch(mode=0o600, exist_ok=True)
            log.info('relay paused by admin')
            return Result(EXIT_OK, 'paused', texts.admin_paused(), {'paused': True})
        if action == 'resume':
            was = self._paused()
            self.paths.pause_flag.unlink(missing_ok=True)
            self.dispatcher.resume_antigravity()
            log.info('relay resumed by admin')
            return Result(EXIT_OK, 'resumed', texts.admin_resumed(was), {'paused': False})
        raise _usage('spark-agent-relay admin takes list, end PAIR, end-all, pause or resume.')

    def _admin_pair(self, arg: str) -> Pair:
        key = arg.lower().replace('-', '')
        if len(key) < PAIR_PREFIX_MIN:
            raise _usage(f'spark-agent-relay admin end needs the pair code ({PAIR_PREFIX_MIN}+ characters, from spark-agent-relay '
                         'admin list).')
        hits = [p for p in self.store.pairs.values() if p.id.replace('-', '').lower().startswith(key)]
        hits = [p for p in hits if p.state == 'active'] or hits
        if not hits:
            raise RuleError('no_pair', EXIT_RULES, texts.admin_no_pair(arg))
        if len(hits) > 1:
            raise RuleError('ambiguous', EXIT_RULES, texts.admin_ambiguous(arg, len(hits)))
        return hits[0]

    # ---- native SendMessage replies --------------------------------------------------------------
    async def on_native_reply(self, session, native_msg_id: str, text: str) -> None:
        """A Claude session answered with SendMessage instead of spark-agent-relay send: forward it like a
        send, or tell the session in one short note why it was not forwarded."""
        if native_msg_id in self._native_seen:
            log.info('ignored a repeated SendMessage frame')
            return
        self._native_seen[native_msg_id] = True
        while len(self._native_seen) > NATIVE_SEEN_KEPT:
            self._native_seen.popitem(last=False)
        host = session.host_session_id
        history = [p for p in self.store.pairs.values() if p.member_side(host) is Side.CLAUDE]
        if len(history) > 1:
            # Native frames carry no reference. Use a local journal for the warning
            # only, never put a guessed partner or pair code in the notice.
            anchor = min(history, key=lambda p: (p.state != 'active', p.id))
            self.dispatcher.notice(anchor.id, Side.CLAUDE, 'not_delivered', ambiguous=True)
            return
        if not history:
            log.info('dropped a SendMessage reply from a Claude session that was never paired')
            return
        pair = history[0]
        try:
            rules.check_send(pair, Side.CLAUDE, text, self._paused())
        except RuleError as refusal:
            self.dispatcher.notice(pair.id, Side.CLAUDE, 'not_delivered', to=pair.other(Side.CLAUDE),
                                   reason=REJECTED.get(refusal.code, refusal.code))
            return
        requests = [m for m in self.store.outstanding(pair)
                    if m.recipient is Side.CLAUDE and m.state is MsgState.DELIVERED]
        parent = requests[0].id if len(requests) == 1 else None
        if self._repeat(pair, Side.CLAUDE, text, parent) is not None:
            log.info('pair %s: a SendMessage reply repeated a recent message; not sent again', pair.short_id)
            return
        msg = self._accept(pair, Side.CLAUDE, text, None, parent)
        self.store.mark_reported(msg.id)          # nobody waits for it: a later failure arrives as a notice
        self.dispatcher.submit(msg.id)
        self._changed()

    # ---- upkeep ----------------------------------------------------------------------------------
    async def tick(self) -> None:
        """Every 30 s: the dispatcher's safety net, pairs whose member is gone for good, the shared folders,
        the board's Codex list and pairs.json. Nothing ends because of time."""
        try:
            self.dispatcher.reconcile()
        except Exception as error:
            log.error('delivery safety net failed: %s at %s', type(error).__name__, _where(error))
        for pair in self._live_pairs():
            try:
                if pair.requires_seq and not pair.seq:
                    # Retry cleanup if even closing a failed first append hit a full disk.
                    self._end(pair, 'relay', 'first message could not be saved', ())
                    continue
                self.ensure_shared_folder(pair.id)            # rebuilt after a reboot empties /tmp
                await self._end_if_gone(pair)
                if pair.state == 'active' and not self._paused():
                    queued = await self.monitor.check(pair)
                    if queued is not None:
                        await self._wake_codex(pair, queued)
            except Exception as error:
                log.error('upkeep of pair %s failed: %s at %s', pair.short_id, type(error).__name__, _where(error))
        if self.ag:
            try:
                await self.ag.refresh()
            except Exception as error:
                log.warning('Antigravity refresh failed: %s', type(error).__name__)
        if self._codex_list_due():
            try:
                self.codex_refreshed(await asyncio.wait_for(self.codex.tasks(), self.readiness_timeout))
            except Exception as error:                        # TimeoutError included: Codex too slow this time
                log.warning('could not refresh the Codex task list: %s', type(error).__name__)
        try:
            self.store.write_cache()
        except OSError as error:
            log.warning('could not write the pairs cache: %s', type(error).__name__)
        self._changed()

    async def _wake_codex(self, pair, msg):
        thread = pair.codex.id
        queue_id = self.store.target_for(msg).get('queue_id')
        if not await asyncio.to_thread(wake.ready, self.paths, self.codex.task_row, thread, queue_id, msg.uuid):
            return
        if pair.state == 'active' and not self._paused() and self.monitor.claim(f'{msg.id}/wake'):
            wake.request(self.paths, thread)

    async def _end_if_gone(self, pair: Pair) -> None:
        """A member archived or deleted in its app (a durable record, not a live status) ends the pair;
        the other side is told. The records are files and Codex's sqlite list, read off the event loop."""
        checks = {Side.CLAUDE: self.discovery.gone_for_good, Side.CODEX: self.codex.gone_for_good}
        gone = [side for side, check in checks.items()
                if side in pair.sides and await asyncio.to_thread(check, pair.endpoint(side).id)]
        if self.ag and Side.ANTIGRAVITY in pair.sides:
            previous = pair.id in self._ag_missing
            self._ag_missing.discard(pair.id)
            if await asyncio.to_thread(self.ag.gone_for_good, pair.antigravity.id) and pair.state == 'active':
                if previous:
                    gone.append(Side.ANTIGRAVITY)
                else:
                    self._ag_missing.add(pair.id)
        if gone:
            self._end(pair, 'relay', GONE, tuple(side for side in pair.sides if side not in gone))

    def codex_refreshed(self, tasks: list) -> None:
        """A fresh list of held Codex tasks for the board (from upkeep or from find)."""
        self.codex_tasks = tasks
        self._codex_age = 0

    def _codex_list_due(self) -> bool:
        """Every CODEX_REFRESH_TICKS ticks, and at the first tick after a new board tab connected."""
        try:
            viewers = int(self.viewers()) if self.viewers is not None else 0
        except Exception as error:
            log.warning('could not count board viewers: %s', type(error).__name__)
            viewers = self._viewers_seen
        new_viewer, self._viewers_seen = viewers > self._viewers_seen, viewers
        if self._codex_age is None or new_viewer or self._codex_age + 1 >= CODEX_REFRESH_TICKS:
            return True
        self._codex_age += 1
        return False

    # ---- board -------------------------------------------------------------------------
    def snapshot(self) -> dict:
        """The board's status: titles only, never ids, folders, paths, text, counts or message states."""
        version = self.codex.version_status()
        teams = self.store.teams()
        groups = {}
        rows = []
        for pair in self._live_pairs():
            group = teams.group[pair.endpoint(pair.initiator).id]
            row = dict(short=pair.short_id, started_by=pair.initiator.value, since=pair.created_at,
                       attention=self.monitor.alerts.get(pair.id))
            row.update({side.value: envelope.clean(pair.endpoint(side).title) for side in pair.sides})
            if len(group) == 3:
                row['team'] = groups.setdefault(group, len(groups) + 1)
            waiting = {m.recipient.value for m in self.store.outstanding(pair)}
            if waiting or 'team' in row:
                row['waiting_for'] = sorted(waiting)
            rows.append(row)
        return {
            'relay': {'version': VERSION, 'up_since': self.up_since, 'paused': self._paused(),
                      'degraded': self.degraded},
            'claude_inbox': self._inbox_summary(),
            'codex': {'reachable': bool(version.get('reachable')), 'warning': version.get('warning'),
                      'queue_only': getattr(self.codex, 'queue_only', False)},
            # The board is available to other processes on this host. Never expose discovery lists.
            **({'antigravity': {'online': self.ag.online}} if self.ag else {}),
            'pairs': rows,
        }

    def _inbox_summary(self) -> dict:
        try:
            policy = self.discovery.inbox_policy(None)
        except Exception as error:
            log.warning('could not read the Claude inbox setting: %s', type(error).__name__)
            return {'configured': 'unknown', 'reason': 'the settings could not be read', 'scope_note': ''}
        # No session was selected. The conservative fallback used for delivery
        # cannot describe whether individual sessions will accept a pairing.
        if policy.get('source') == 'default':
            return {'configured': 'conditional', 'reason': 'Depends on the session permission mode',
                    'scope_note': ''}
        if policy.get('value') == 'accept':
            source = policy.get('source', '')
            return {'configured': 'open', 'reason': '',
                    'scope_note': f'open for ALL Claude sessions ({SOURCE_LABEL.get(source, source)})'}
        return {'configured': 'closed', 'reason': policy.get('reason', ''), 'scope_note': ''}

    def _partners_of(self, endpoint_id):
        return [p.endpoint(p.other(p.member_side(endpoint_id))) for p in self.store.active_pairs_for(endpoint_id)]

    def _live_pairs(self) -> list[Pair]:
        return sorted((p for p in self.store.pairs.values() if p.state == 'active'), key=lambda p: p.created_at,
                      reverse=True)

    # ---- helpers ---------------------------------------------------------------------------------
    def _paused(self) -> bool:
        return self.paths.pause_flag.exists()

    @staticmethod
    def _titles(pair: Pair) -> str:
        return texts.pair_titles(pair)

    def _notify_desktop(self, title: str, body: str) -> None:
        if self.notifier is None:
            return
        try:
            self.notifier(title, body)
        except Exception as error:
            log.warning('desktop notification failed: %s', type(error).__name__)

    def _changed(self) -> None:
        if self.on_change is not None:
            try:
                self.on_change()
            except Exception as error:
                log.warning('change notification failed: %s', type(error).__name__)
