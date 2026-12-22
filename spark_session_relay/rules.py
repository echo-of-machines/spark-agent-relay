"""Spark Session Relay pair rules: one session per app in a team, and what may be sent. Pure functions:
no IO and no clock; callers pass `now`.

Every refusal is a RuleError whose text is what the agent reads: one plain-language
line, then a 'NEXT:' line telling the agent what to do.
"""
from spark_session_relay.config import BODY_MAX_BYTES, EXIT_RULES
from spark_session_relay.envelope import MSG_DELIMITER, REASON_MAX, body_bytes, clean
from spark_session_relay.model import NOT_DELIVERED_STATES, Message, MsgState, Pair, Side

_SHARED_ROOT = '/tmp/spark-session-relay/'      # The pair's folder for large content
_MAY_HAVE_ARRIVED = frozenset({MsgState.DISPATCHING, MsgState.DISPATCHED, MsgState.DELIVERED, MsgState.HELD,
                               MsgState.UNCERTAIN})
_KIND = {Side.CLAUDE: 'Claude session', Side.CODEX: 'Codex task', Side.ANTIGRAVITY: 'Antigravity session'}
_STDIN = (f"put your message on stdin (spark-session-relay send <<'{MSG_DELIMITER}' … {MSG_DELIMITER}; that closing line ends "
          'the message, so it must not appear inside it), or pass -m TEXT or --body-file PATH')


class RuleError(Exception):
    """A request the pair rules refuse. `text` ends with a 'NEXT: ...' line."""

    def __init__(self, code: str, exit: int, text: str):
        super().__init__(text)
        self.code = code
        self.exit = exit
        self.text = text


def _refuse(code, text, next_step):
    return RuleError(code, EXIT_RULES, f'{text}\nNEXT: {next_step}')


def _who(pair, side):
    return f'{_KIND[side]} "{clean(pair.endpoint(side).title) or "untitled"}"'


def _age(seconds):
    s = max(0, int(seconds))
    if s < 60:
        return 'under 1 min'
    if s < 3600:
        return f'{s // 60} min'
    if s < 48 * 3600:
        return f'{s // 3600} h'
    return f'{s // 86400} d'


def endpoint_side(endpoint_id):
    """Claude endpoints are Desktop host session ids ('local_…'); Codex ids are bare UUIDs."""
    if endpoint_id.startswith('ag:'):
        return Side.ANTIGRAVITY
    return Side.CLAUDE if endpoint_id.startswith('local_') else Side.CODEX


# --- refusal texts --------------------------------------------------------------------------------

def _paused():
    return _refuse('paused', 'The user has paused Spark Session Relay, so nothing can be paired or sent right now.',
                   'do not retry, and do not try to resume it yourself: only the user can resume it. Tell them here '
                   'if this blocks your work.')


def _ended_by(pair, viewer):
    """'ended by <who>[: <reason>]'; a member's reason is its own words, quoted «…» for anyone else."""
    by = pair.ended_by or ''
    reason = clean(pair.end_reason, REASON_MAX).rstrip('. ')
    if by in {s.value for s in Side}:
        own = viewer is not None and by == viewer.value
        who = 'you' if own else ('your partner' if viewer is not None else f'the {_KIND[Side(by)]}')
        reason = reason if own or not reason else f'«{reason}»'
    else:
        who = 'the user' if by == 'user' else 'Spark Session Relay'
    return f'ended by {who}' + (f': {reason}' if reason else '')


def _ended(pair, viewer):
    """viewer: the member reading this (None when the caller's side is unknown)."""
    if viewer is None:
        members = 'between ' + ' and '.join(_who(pair, s) for s in pair.sides)
    else:
        members = f'with {_who(pair, pair.other(viewer))}'
    return _refuse('pair_ended', f'Pair {pair.short_id} {members} has ended ({_ended_by(pair, viewer)}), '
                                 'so this message was not sent.',
                   'no reply is possible; finish anything the user asked you for, then summarise the outcome for '
                   'the user here.')


def _busy(pair, member_id, now, *, is_caller):
    """The member is already in another active pair (One session per app in a team)."""
    side = pair.member_side(member_id)
    facts = (f'pair {pair.short_id} with {_who(pair, pair.other(side))} (started {_age(now - pair.created_at)} ago). '
             'Each team can include only one session per app.')
    if is_caller:
        return _refuse('busy_elsewhere', f'You are already in {facts}',
                       'tell the user about the conflict. Never replace a link automatically.')
    return _refuse('busy_elsewhere', f'{_who(pair, side)} is already in {facts}',
                   "tell the user; only the user or that pair's members can end it.")


def _same_side(caller_side, yourself):
    what = 'That is your own session.' if yourself else f'That target is another {_KIND[caller_side]}.'
    return _refuse('same_side', f'{what} Spark Session Relay pairs two different apps.',
                   'run spark-session-relay find to list eligible partners in the other apps.')


# --- checks ---------------------------------------------------------------------------------------

class Teams:
    """Connected components of direct links. Rebuilt from live pairs, never titles or history.

    Endpoint IDs have disjoint namespaces. Keep the app from each endpoint record
    authoritative, including for legacy IDs. Removing a link needs no extra journal.
    """

    def __init__(self, pairs):
        self.side = {}
        self.direct = {}
        self.group = {}
        for pair in pairs:
            if pair.state != 'active':
                continue
            a, b = (pair.endpoint(side) for side in pair.sides)
            for ep in (a, b):
                if self.side.setdefault(ep.id, ep.side) != ep.side:
                    raise ValueError('inconsistent app for endpoint')
            if (a.id, b.id) in self.direct:
                raise ValueError('duplicate active link')
            team = self.members(a.side, a.id) | self.members(b.side, b.id)
            if len(team) != len({side for side, ident in team}):
                raise ValueError('multiple sessions for one app in a team')
            for _, ident in team:
                self.group[ident] = team
            self.direct[a.id, b.id] = self.direct[b.id, a.id] = pair

    def members(self, side, ident):
        return self.group.get(ident, frozenset({(side, ident)}))

    def links(self, ident):
        return [self.direct[ident, peer] for _, peer in self.group.get(ident, ())
                if (ident, peer) in self.direct]

    def check_pair(self, caller_side, caller_id, target_id, now, paused=False, *, target_side=None):
        """One admission decision for pairing, search and the picker."""
        if paused:
            raise _paused()
        caller_side = Side(caller_side)
        target_side = self.side.get(target_id, target_side or endpoint_side(target_id))
        if target_id == caller_id or target_side == caller_side:
            raise _same_side(caller_side, target_id == caller_id)
        if (caller_id, target_id) in self.direct:
            return 'existing'
        left = self.members(caller_side, caller_id)
        right = self.members(target_side, target_id)
        if left == right:
            return 'teammate'
        if not ({s for s, _ in left} & {s for s, _ in right}):
            return 'new'
        for member, blocked in ((target_id, caller_side), (caller_id, target_side)):
            for pair in self.links(member):
                if blocked in pair.sides:
                    raise _busy(pair, member, now, is_caller=member == caller_id)
        # A path of length two, or two disjoint pairs sharing an app.
        conflicts = {p.id: p for _, ident in left | right for p in self.links(ident)}
        names = ', '.join(f'{p.short_id} (' + ' ↔ '.join(_who(p, side) for side in p.sides) + ')'
                          for p in sorted(conflicts.values(), key=lambda p: p.id))
        raise _refuse('busy_elsewhere', f'This would join two different sessions of the same app. Links: {names}.',
                      'choose the teammate already connected or tell the user. Never replace a link automatically.')


def check_send(pair: Pair | None, sender: Side, body: str, paused: bool) -> None:
    """Refuse a message the rules do not allow; most fundamental problem first:
    paused, not_paired, pair_ended, empty, too_large."""
    if paused:
        raise _paused()
    if pair is None:
        raise _refuse('not_paired', 'You are not in a pair right now.',
                      'run spark-session-relay find to see who you can reach, then start one with spark-session-relay pair TARGET (your '
                      'first message goes on stdin).')
    if pair.state != 'active':
        raise _ended(pair, Side(sender) if sender else None)
    if not body or not body.strip():
        raise _refuse('empty', 'Your message is empty, so nothing was sent.', f'{_STDIN}, and run the command again.')
    size = body_bytes(body)
    if size > BODY_MAX_BYTES:
        raise _refuse('too_large', f'Your message is {size:,} bytes; the limit is {BODY_MAX_BYTES:,} bytes '
                                   f'({BODY_MAX_BYTES // 1024} KiB), so nothing was sent.',
                      f'write the full content to a file under {_SHARED_ROOT}{pair.id}/ and send its absolute '
                      'path with a short summary.')


def first_message_failed(pair: Pair, msg: Message, store_messages) -> bool:
    """`msg` has just ended not delivered (at once or later). True when it is the starter's first
    message and nothing else in the pair reached, or may have reached, the partner: the partner never
    heard of the pair, so the pair ends and only the starter is told."""
    if pair.state != 'active' or msg.kind != 'message' or msg.sender is not pair.initiator:
        return False
    if msg.state not in NOT_DELIVERED_STATES:
        return False
    others = [m for m in store_messages if m.kind == 'message' and m.id != msg.id]
    if any(m.seq < msg.seq for m in others):
        return False
    return not any(m.sender is not pair.initiator or m.state in _MAY_HAVE_ARRIVED for m in others)
