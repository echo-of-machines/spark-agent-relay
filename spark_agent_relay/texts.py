"""Every text an agent reads as the result of a spark-agent-relay command.

Pure functions, no IO. Each returns the whole result text: a line or two, then one line
starting 'NEXT: '. Titles, folders and reasons go through envelope.clean(). How to
answer, the turn rules and when to end a conversation live in the skill, not here.
"""
import re

from spark_agent_relay import envelope
from spark_agent_relay.config import BODY_MAX_BYTES
from spark_agent_relay.model import CODEX_QUEUE_ACCEPTED, NOT_DELIVERED_STATES, Message, MsgState, Pair, Side

END_TURN = 'end your turn; the reply arrives as a new message.'
NO_RESEND = "end your turn; don't resend."
RETRY = 'tell the user, or try once more later.'
REPORT = 'report the outcome to the user.'
FIND_NEXT = 'run spark-agent-relay find to choose a partner.'
FIND_LIMIT = 10                       # closed matches listed by find --all
_HOME = re.compile(r'^/home/[^/]+(?=/|$)')
_APP = {Side.CLAUDE: 'Claude Desktop', Side.CODEX: 'the Codex app', Side.ANTIGRAVITY: 'Antigravity'}
_WAITING = 'waiting for your partner to be free'
_LAST = {MsgState.DISPATCHED: 'Antigravity notified, awaiting collection', MsgState.ACCEPTED: _WAITING, MsgState.QUEUED: _WAITING, MsgState.DISPATCHING: 'being delivered',
         MsgState.DELIVERED: 'delivered', MsgState.HELD: "held by Claude's inbox (awaiting approval)"}
_UNSURE = 'uncertain (it may have arrived; do not resend)'


# ---- small pieces --------------------------------------------------------------------------------

def done(*lines: str, next_step: str) -> str:
    """Join the non-empty lines and end with the NEXT line."""
    return '\n'.join([line for line in lines if line] + [f'NEXT: {next_step}'])


def kind(side: Side) -> str:
    return envelope._KIND[side]


def who(title: str, side: Side) -> str:
    return f'{kind(side)} "{envelope.clean(title) or "untitled"}"'


def partner(pair: Pair, viewer: Side) -> str:
    other = pair.other(viewer)
    return who(pair.endpoint(other).title, other)


def folder(cwd: str) -> str:
    return envelope.clean(_HOME.sub('~', cwd or '', count=1)) or 'unknown'


def reason(text: str) -> str:
    return envelope.clean(text, envelope.REASON_MAX).rstrip('. ')


def age(seconds: float) -> str:
    s = max(0, int(seconds))
    if s < 60:
        return 'under 1 min'
    if s < 3600:
        return f'{s // 60} min'
    if s < 48 * 3600:
        return f'{s // 3600} h'
    return f'{s // 86400} d'


def ended_by(pair: Pair, viewer: Side | None, *, include_reason: bool = True) -> str:
    """'ended by <who>[: <reason>]'; a member's reason is its own words, quoted «…» for anyone else."""
    by = pair.ended_by or 'relay'
    said = reason(pair.end_reason) if include_reason else ''
    if by in {s.value for s in Side}:
        own = viewer is not None and by == viewer.value
        name = 'you' if own else ('your partner' if viewer is not None else f'the {kind(Side(by))}')
        said = said if own or not said else f'«{said}»'
    else:
        name = 'the user' if by == 'user' else 'Spark Agent Relay'
    return f'ended by {name}' + (f': {said}' if said else '')


# ---- message results ------------------------------------------------------------------

def delivered(seq: int, to: str) -> str:
    return done(f'Message #{seq} delivered to {to}.', next_step=END_TURN)


def codex_queue_accepted(seq: int, to: str) -> str:
    return done(f'Message #{seq} accepted by the native queue for {to}.',
                next_step='end your turn; Codex starts it when the task is loaded and idle.')


def waiting(seq: int, to: str) -> str:
    return done(f'{to} is busy (or closed); the relay delivers message #{seq} when it is free.', next_step=NO_RESEND)


def sending(seq: int, to: str) -> str:
    """The CLI stopped waiting while the relay was still writing the message."""
    return done(f'Message #{seq} is still being delivered to {to}; the relay tells you if it fails.',
                next_step=NO_RESEND)


def held(seq: int) -> str:
    return done(f"Claude's inbox is holding message #{seq}, awaiting approval in the receiving Claude session.",
                next_step='tell the user to check that Claude session for an approval prompt; never resend.')


def not_delivered(seq: int, why: str) -> str:
    return done(f'Message #{seq} was not delivered ({reason(why) or "no reason given"}).', next_step=RETRY)


def uncertain(seq: int, ag_ref: str | None = None) -> str:
    if ag_ref:
        return done(f'Antigravity notification for message #{seq} could not be confirmed.',
                    next_step=envelope.antigravity_recovery(ag_ref))
    return done(f'Message #{seq} was sent, but delivery could not be confirmed.',
                next_step="don't resend; ask your partner if it arrived.")


def repeated(seq: int, seconds: float) -> str:
    """Header for an accidental repeat: the earlier message's result follows."""
    return f'Not sent again: it repeats your message #{seq} from {age(seconds)} ago.'


# ---- pair ----------------------------------------------------------------------------------------

def paired(pair: Pair, viewer: Side, shared: str | None) -> str:
    """Header of a pair result. shared: the pair's folder for large content, if it could be made."""
    large = f' Large content goes in a file under {shared}; send its path.' if shared else ''
    return f'Paired with {partner(pair, viewer)} (pair {pair.short_id}).{large}'


def already_paired(pair: Pair, viewer: Side) -> str:
    return f'Already paired with {partner(pair, viewer)} (pair {pair.short_id}); this was sent there.'


def first_failed(pair: Pair, viewer: Side, seq: int, why: str) -> str:
    return done(f'Not paired: your first message #{seq} to {partner(pair, viewer)} was not delivered '
                f'({reason(why) or "no reason given"}), so the pair was ended.', next_step=RETRY)


def first_too_large() -> str:
    return done(f'Your first message is over {BODY_MAX_BYTES // 1024} KiB, so nothing was paired or sent.',
                next_step='pair with a short first message; then put large content in a file under the folder the '
                          'pair result names and send its path.')


def target_too_short(target: str) -> str:
    return done(f'"{envelope.clean(target, 40)}" is too short: give the id from spark-agent-relay find (at least its first '
                '8 characters).', next_step='run spark-agent-relay find and copy the id.')


def target_ambiguous(target: str, side: Side, titles: list[str]) -> str:
    names = ', '.join(f'"{envelope.clean(t, 40) or "untitled"}"' for t in titles[:5])
    return done(f'"{envelope.clean(target, 40)}" matches {len(titles)} {kind(side)}s ({names}).',
                next_step='use more of the id from spark-agent-relay find.')


def target_missing(side: Side) -> str:
    return done(f'No {kind(side)} you can reach has that id.',
                next_step='run spark-agent-relay find; if the one the user means is closed, ask them to open it.')


# ---- a Claude inbox that would not accept ------------------------------------------------------
# Worded from ClaudeDiscovery.inbox_policy(). role 'target': the session someone tries to reach;
# 'caller': a Claude session starting a link, which would not get the replies.

_ORIGIN = {'user': 'user settings', 'flag': "this session's --settings flag", 'repo': "this project's .claude settings",
           'policy': 'managed policy'}
_NO_SWITCH = 'and do not switch sessions or retry on your own.'
BLOCKED_NEXT = ('the Claude sessions listed as unable to receive are not choices: tell the user the reason and every option '
                'above, including any warning. Never change a Claude setting yourself, never pick a different session for '
                'them, and do not retry until they tell you to.')
CALLER_NEXT = ('tell the user why this session cannot start a new link, with every option above, including any warning, '
               'before they choose a partner. Existing links still work with their original reference. Never change a '
               'Claude setting yourself, and do not retry until they tell you to.')


def _inbox_what(role: str) -> str:
    return 'replies' if role == 'caller' else 'relay messages'


def _inbox_mode(policy: dict) -> str:
    return envelope.clean(policy['mode'] or '', 40) or 'unknown'


def _inbox_options(policy: dict, role: str) -> tuple[str, str]:
    """(how the NEXT line leads in, what the user is told)."""
    source = policy['source']
    if source == 'invalid':
        return 'tell the user to ', 'correct that value (accept, hold or refuse) in their Claude settings'
    if source == 'policy':
        return 'tell the user ', "their organization's managed policy sets this; it is not something to work around"
    if source in _ORIGIN:
        return 'tell the user ', 'this is their own Claude inbox setting and only they can change it'
    ask = (('start the link from' if role == 'caller' else 'use')
           + ' a Claude session that asks for permission (default, plan or acceptEdits mode)')
    if not policy['user_settings']:
        return 'tell the user their option: ', f'{ask}; this session does not read user settings'
    return ('tell the user, with both options and the warning: ',
            f'(1) {ask}; (2) they can add "crossSessionInbound": "accept" to ~/.claude/settings.json themselves, which '
            'can let other programs running as their user start Claude turns')


def claude_inbox_closed(title: str, policy: dict, role: str = 'target') -> str:
    source, what = policy['source'], _inbox_what(role)
    subject = 'This Claude session' if role == 'caller' else who(title, Side.CLAUDE)
    if source == 'invalid':
        cause = ('A Claude settings file has an invalid crossSessionInbound value, so '
                 f'{"this Claude session" if role == "caller" else subject} may hold {what}.')
    elif source in _ORIGIN:
        verb = 'set' if source in ('user', 'repo') else 'sets'
        cause = (f'{subject} is set to {policy["value"]} {what} ({_ORIGIN[source]} {verb} crossSessionInbound to '
                 f'{policy["value"]}).')
    else:
        cause = (f'{subject} may hold {what} in its permission mode ({_inbox_mode(policy)}): no crossSessionInbound '
                 'setting applies to it.')
    end = 'No link was created and nothing was sent.' if role == 'caller' else 'Nothing was sent.'
    lead, options = _inbox_options(policy, role)
    never = {'policy': 'Never change settings yourself', 'default': 'Never change the setting yourself'}.get(
        source, 'Never change it yourself')
    return done(f'{cause} {end}', next_step=f'{lead}{options}. {never}, {_NO_SWITCH}')


def inbox_reason(policy: dict, role: str = 'target') -> str:
    """One short cause for a listing."""
    source, what = policy['source'], _inbox_what(role)
    if source == 'invalid':
        return 'a settings file has an invalid crossSessionInbound value'
    if source in _ORIGIN:
        return f'set to {policy["value"]} {what} by {_ORIGIN[source]}'
    return f'may hold {what} in its permission mode ({_inbox_mode(policy)}); no crossSessionInbound setting applies'


def inbox_advice(policy: dict, role: str = 'target') -> str:
    """The user's options, printed once per listing."""
    return f'Tell the user: {_inbox_options(policy, role)[1]}.'


def caller_blocked(blocked: dict) -> str:
    """Top of suggest/find for a Claude session that cannot start a new link."""
    return (f'This Claude session cannot start a new link right now · {blocked["reason"]} · existing links still work.\n'
            f'{blocked["advice"]}\n')


def caller_unverified() -> str:
    return done('This Claude session could not be checked just now. No link was created and nothing was sent.',
                next_step='try once more in a minute; if it keeps happening, tell the user.')


def codex_not_open(title: str) -> str:
    return done(f'{who(title, Side.CODEX)} is not open in the Codex window.',
                next_step='ask the user to open it, then run the same spark-agent-relay pair again.')


def codex_unknown(title: str) -> str:
    return done(f'Codex did not answer in time, so {who(title, Side.CODEX)} could not be checked.',
                next_step='try once more in a minute; if it keeps happening, tell the user.')


def codex_sandboxed(title: str) -> str:
    return done(f'{who(title, Side.CODEX)} is not full access, so Spark Agent Relay cannot pair with it.',
                next_step='tell the user, or choose another task from spark-agent-relay find.')


# ---- end -----------------------------------------------------------------------------------------

def _dropped(pair, dropped: list[Message], viewer: Side) -> str:
    groups = [(label, ', '.join(f'#{m.seq}' for m in dropped if m.sender is side))
              for label, side in (('yours', viewer), ("your partner's", pair.other(viewer)))]
    listed = '; '.join(f'{label} {seqs}' for label, seqs in groups if seqs)
    return f'Dropped before delivery: {listed}.' if listed else ''


def ended(pair: Pair, viewer: Side, dropped: list[Message]) -> str:
    return done(f'Pair {pair.short_id} with {partner(pair, viewer)} has ended; your partner gets a one-line note.',
                _dropped(pair, dropped, viewer), next_step=REPORT)


def already_ended(pair: Pair, viewer: Side) -> str:
    return done(f'Pair {pair.short_id} with {partner(pair, viewer)} had already ended ({ended_by(pair, viewer)}).',
                next_step=REPORT)


def nothing_to_end() -> str:
    return done('You are not in a pair, so there is nothing to end.', next_step='nothing to do.')


# ---- whoami / status -----------------------------------------------------------------------------

def whoami(side: Side, title: str, pair: Pair | None, paused: bool, shared: str | None) -> str:
    me = f'You are {who(title, side)}.'
    note = 'Note: The user has paused Spark Agent Relay.' if paused else ''
    if pair is None:
        return done(f'{me} You are not in a pair.', note, next_step=FIND_NEXT)
    if pair.state == 'ended':
        return done(f'{me} Your last pair {pair.short_id} with {partner(pair, side)} has ended '
                    f'({ended_by(pair, side)}).', note, next_step=FIND_NEXT)
    starter = 'you' if pair.initiator is side else 'your partner'
    large = f'Large content goes in a file under {shared}; send its path.' if shared else ''
    return done(f'{me} Partner: {partner(pair, side)} (pair {pair.short_id}, started by {starter}).', large, note,
                next_step='write with spark-agent-relay send --ref PAIR#N from the original header or pair result; to wait for a reply, end your turn.')


def no_pair() -> str:
    return done('You are not in a pair and have not been in one.', next_step=FIND_NEXT)


def _last_state(msg: Message) -> str:
    if msg.state is MsgState.DELIVERED and msg.detail == CODEX_QUEUE_ACCEPTED:
        return CODEX_QUEUE_ACCEPTED
    if msg.state in _LAST:
        return _LAST[msg.state]
    if msg.state in NOT_DELIVERED_STATES:
        return f'not delivered ({reason(msg.detail) or msg.state.value})'
    return _UNSURE


def status(pair: Pair, viewer: Side, last: Message | None, *, pending=()) -> str:
    if pair.state == 'ended':
        head = f'Pair {pair.short_id} with {partner(pair, viewer)} has ended ({ended_by(pair, viewer)}).'
    else:
        head = f'Partner: {partner(pair, viewer)} (pair {pair.short_id}).'
    mine = (f'Your last message #{last.seq}: {_last_state(last)}.' if last
            else 'You have not sent a message in this pair.')
    step = REPORT if pair.state == 'ended' else 'to wait for the reply, end your turn; it arrives as a new message.'
    waiting = [f"Awaiting {Side(item['to']).label} reply to #{item['seq']}." for item in pending]
    return done(head, mine, *waiting, next_step=step)


# ---- find -----------------------------------------------------------------------------

def _row(n: int, title: str, endpoint_id: str, cwd: str, *extra: str) -> str:
    return ' · '.join([f'{n}. "{envelope.clean(title) or "untitled"}"', f'id {envelope.clean(endpoint_id)}',
                       f'folder {folder(cwd)}', *extra])


def _paired(paired_with: str) -> str:
    if paired_with.startswith('unavailable · '):
        return 'not paired · ' + paired_with
    return f'paired with {paired_with}' if paired_with else 'not paired'


def codex_row(n: int, task, paired_with: str) -> str:
    extra = ['ON SCREEN now'] if task.on_screen else []
    if task.queueable:
        extra.append('native queue available')
    if task.sandbox != 'full':
        extra.append('not full access: cannot pair')
    return _row(n, task.title, task.thread_id, task.cwd, *extra, _paired(paired_with))


def antigravity_row(n, session, paired_with):
    return _row(n, session.title, session.id, session.cwd, 'idle' if session.idle else 'busy', _paired(paired_with))


def claude_row(n: int, session, paired_with: str) -> str:
    return _row(n, session.title, session.host_session_id, session.cwd, _paired(paired_with))


def blocked_row(session, policy: dict) -> str:
    """No id: this session is not a choice."""
    return f'- "{envelope.clean(session.title) or "untitled"}" · folder {folder(session.cwd)} · {inbox_reason(policy)}'


def closed_row(title: str, endpoint_id: str, cwd: str) -> str:
    return (f'- "{envelope.clean(title) or "untitled"}" · id {envelope.clean(endpoint_id)} · folder {folder(cwd)} · '
            'closed: the user must open it')


def find(side: Side, query: str | None, rows: list[str], closed: list[str], matched: bool,
         blocked: list[tuple[str, str]] = (), note: str = '') -> str:
    """side: the side listed. matched=False: the query matched nothing reachable, so rows are everything.
    blocked: (row, advice) of Claude sessions that cannot receive; note: BLOCKED_NEXT or CALLER_NEXT when it applies."""
    lines = []
    if query and not matched:
        lines.append(f'Nothing reachable matches "{envelope.clean(query, 60)}"; every {kind(side)} you can reach '
                     'is listed instead.')
    if rows:
        lines += [f'{kind(side)}s you can reach ({len(rows)}):', *rows]
    elif not (blocked and query and matched):
        lines.append(f'No {kind(side)} is reachable right now.')
    if blocked:
        lines += ['Cannot receive relay messages right now (not choices; tell the user why):',
                  *(row for row, _ in blocked), *dict.fromkeys(advice for _, advice in blocked)]
    if closed:
        lines += ['Closed (The user must open one before you can pair):', *closed]
    if rows:
        step = ('if the user named one in this request and exactly one matches, pair with it (spark-agent-relay pair ID, first '
                'message on stdin); otherwise show the user these candidates (title, folder) and let them choose, even if '
                f'only one is listed or you talked to it before; if none fits, suggest they open a new {kind(side)} for '
                'this.')
    else:
        step = (f'tell the user nothing fits and suggest they open a new {kind(side)} in {_APP[side]}, saying which '
                'folder to use and what to ask it (spark-agent-relay find QUERY --all also lists closed ones they can reopen).')
    if note:
        step = f'{note} For the sessions you can reach: {step}' if rows and note == BLOCKED_NEXT else note
    return done(*lines, next_step=step)


def find_needs_query() -> str:
    return done('spark-agent-relay find --all needs a QUERY, because it also lists closed sessions.',
                next_step='run spark-agent-relay find WORDS --all with words from the title or folder.')


# ---- admin ---------------------------------------------------------------------------------------

def pair_titles(pair):
    return ' ↔ '.join(f'{s.label} "{envelope.clean(pair.endpoint(s).title) or "untitled"}"' for s in pair.sides)


def admin_pair_row(pair: Pair, now: float) -> str:
    return (f'{pair.short_id} · {pair_titles(pair)} · started by {pair.initiator.label} · '
            f'{age(now - pair.created_at)} ago')


def admin_list(rows: list[str], paused: bool, for_agent: bool = False) -> str:
    head = 'Spark Agent Relay is PAUSED: nothing can be paired or sent.' if paused else 'Spark Agent Relay is running.'
    if for_agent:
        step = "for your information only: ending other pairs and pausing are the user's commands."
    else:
        step = 'end one with spark-agent-relay admin end PAIR (its 4-character code), or all with spark-agent-relay admin end-all.'
    return done(head, f'Pairs ({len(rows)}):' if rows else 'No pairs.', *rows, next_step=step)


def admin_agent_refused() -> str:
    return done("spark-agent-relay admin is the user's off switch; agents may only run spark-agent-relay admin list.",
                next_step='tell the user if something needs it; to end your own pair, use spark-agent-relay end.')


def admin_ended(pair: Pair, dropped: int) -> str:
    extra = f' {dropped} waiting message{"" if dropped == 1 else "s"} dropped.' if dropped else ''
    return done(f'Ended pair {pair.short_id}; both agents get a one-line note.{extra}',
                next_step='nothing else to do.')


def admin_already_ended(pair: Pair) -> str:
    return done(f'Pair {pair.short_id} had already ended ({ended_by(pair, None)}).', next_step='nothing to do.')


def admin_ended_all(count: int) -> str:
    what = f'Ended {count} pair{"" if count == 1 else "s"}; their agents get a one-line note.' if count else \
        'There were no pairs to end.'
    return done(what, next_step='nothing else to do.')


def admin_no_pair(arg: str) -> str:
    return done(f'No pair has the code "{envelope.clean(arg, 40)}".', next_step='run spark-agent-relay admin list for the codes.')


def admin_ambiguous(arg: str, count: int) -> str:
    return done(f'"{envelope.clean(arg, 40)}" matches {count} pairs.', next_step='give more of the pair id.')


def admin_paused() -> str:
    return done('Spark Agent Relay is paused: nothing can be paired or sent, and waiting messages stay waiting.',
                next_step='run spark-agent-relay admin resume to let messages flow again.')


def admin_resumed(was_paused: bool) -> str:
    what = 'Spark Agent Relay is running again.' if was_paused else 'Spark Agent Relay was not paused; nothing changed.'
    return done(what, next_step='nothing else to do.')


# ---- errors --------------------------------------------------------------------------------------

def usage(problem: str) -> str:
    return done(problem, next_step='check the command and run it again (spark-agent-relay --help shows every form).')


def not_agent() -> str:
    return done('Spark Agent Relay only accepts this command from Claude Desktop, Codex Desktop and Antigravity Desktop.',
                next_step='use spark-agent-relay only from a supported desktop session.')


def internal_error() -> str:
    return done('Spark Agent Relay hit an internal error while handling this command.',
                next_step="don't resend; check once with spark-agent-relay status, and tell the user.")
