"""The event log: per-pair journals and the in-memory state folded from them.

Every change is one JSON line appended and fsync'd to journal/<pair_id>.jsonl
before memory changes, and memory is then updated by the same fold code that
rebuilds it at start, so a restart reproduces the live state. The journal holds
events only, never message text: a message's body lives in memory for the
messages accepted this run, and is '' once rebuilt after a restart.
pairs.json is an informational snapshot; nothing reads it back.
"""
import json
import logging
import os
import re
import stat
import tempfile
import time
from dataclasses import fields
from pathlib import Path

from spark_session_relay.config import DUP_WINDOW_S, Paths
from spark_session_relay.rules import Teams
from spark_session_relay.model import NOT_DELIVERED_STATES, Endpoint, Message, MsgState, Pair, Side

log = logging.getLogger(__name__)

_SAFE_ID = re.compile(r'[A-Za-z0-9][A-Za-z0-9_-]{0,127}')
_TAIL_CHUNK = 64 * 1024
_PAIR_FIELDS = tuple(f.name for f in fields(Pair))       # tuples: stable on-disk key order
_MSG_FIELDS = tuple(f.name for f in fields(Message) if f.name != 'body')   # the text is never journaled


class StoreCorrupt(Exception):
    """A journal cannot be trusted; the daemon runs degraded. Reasons never hold content."""

    def __init__(self, reason: str):
        super().__init__(reason)
        self.reason = reason


# ---------------------------------------------------------------- files

def _fsync_dir(directory):
    fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _private_dir(path):
    path.mkdir(mode=0o700, parents=True, exist_ok=True)
    if stat.S_IMODE(path.stat().st_mode) != 0o700:
        os.chmod(path, 0o700)


def _write_all(fd, data):
    view = memoryview(data)
    while view:
        view = view[os.write(fd, view):]


def _parse(raw):
    """A JSON object, or None for anything else (torn, garbage, non-object)."""
    try:
        value = json.loads(raw)
    except ValueError:
        return None
    return value if isinstance(value, dict) else None


def atomic_json_write(path, value) -> None:
    """Replace a snapshot only after its complete contents are flushed to disk (mode 0600)."""
    directory = os.path.dirname(os.path.abspath(path))
    fd, temporary = tempfile.mkstemp(prefix='.spark-session-relay-', suffix='.tmp', dir=directory)
    try:
        with os.fdopen(fd, 'w') as stream:
            os.fchmod(stream.fileno(), 0o600)
            json.dump(value, stream, indent=1)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
        _fsync_dir(directory)
    finally:
        if os.path.exists(temporary):
            os.unlink(temporary)


def _line_start(fd, size):
    """Offset just after the last newline before `size` (0 if there is none)."""
    end = size
    while end > 0:
        begin = max(0, end - _TAIL_CHUNK)
        cut = os.pread(fd, end - begin, begin).rfind(b'\n')
        if cut >= 0:
            return begin + cut + 1
        end = begin
    return 0


def _repair_tail(path, fd, size):
    """Close off an unterminated last line left by a crash before appending after it.

    A complete record that only lost its newline is kept. A partial one moves to
    <journal>.torn (kept for diagnosis), so a malformed line can only ever be last.
    """
    start = _line_start(fd, size)
    tail = os.pread(fd, size - start, start)
    if _parse(tail) is not None:
        _write_all(fd, b'\n')
        return
    aside = path.with_name(path.name + '.torn')
    aside_fd = os.open(aside, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
    try:
        _write_all(aside_fd, tail + b'\n')
        os.fsync(aside_fd)
    finally:
        os.close(aside_fd)
    os.ftruncate(fd, start)
    log.warning('journal %s: moved a %d-byte torn line to %s', path.name, len(tail), aside.name)


def append_event(path, event: dict) -> None:
    """Append one event as a JSON line and fsync it (file mode 0600); torn-last-line safe."""
    path = Path(path)
    payload = (json.dumps(event, separators=(',', ':')) + '\n').encode('ascii')
    created = not path.exists()
    fd = os.open(path, os.O_RDWR | os.O_CREAT | os.O_APPEND, 0o600)
    try:
        info = os.fstat(fd)
        if stat.S_IMODE(info.st_mode) != 0o600:
            os.fchmod(fd, 0o600)
        if info.st_size and os.pread(fd, 1, info.st_size - 1) != b'\n':
            _repair_tail(path, fd, info.st_size)
        _write_all(fd, payload)
        os.fsync(fd)
    finally:
        os.close(fd)
    if created:
        _fsync_dir(path.parent)


def read_events(path) -> list[dict]:
    """All events of a journal. Only the last line may be malformed (a torn write): it is
    skipped and counted in the log. A malformed earlier line raises StoreCorrupt, and so
    does an unreadable file (the daemon must degrade, not crash into an auto-start loop)."""
    path = Path(path)
    try:
        data = path.read_bytes()
    except FileNotFoundError:
        return []
    except OSError as e:
        raise StoreCorrupt(f'journal {path.name}: unreadable ({type(e).__name__})') from None
    lines = [(n, raw) for n, raw in enumerate(data.split(b'\n'), 1) if raw.strip()]
    events, torn = [], 0
    for i, (lineno, raw) in enumerate(lines):
        event = _parse(raw)
        if event is not None:
            events.append(event)
        elif i == len(lines) - 1:
            torn += 1
        else:
            raise StoreCorrupt(f'journal {path.name}: line {lineno} is not a JSON object')
    if torn:
        log.warning('journal %s: skipped %d torn line(s) at the end', path.name, torn)
    return events


# ---------------------------------------------------------------- JSON codec

def _side_value(side):
    return side.value if isinstance(side, Side) else side


def pair_to_json(p: Pair) -> dict:
    d = {name: getattr(p, name) for name in _PAIR_FIELDS}
    d['initiator'] = p.initiator.value
    for side in Side:
        if side in p.sides:
            d[side.value] = p.endpoint(side).to_json()
        else:
            d.pop(side.value)
    return d


def pair_from_json(d) -> Pair:
    kw = {k: v for k, v in d.items() if k in _PAIR_FIELDS}
    kw['initiator'] = Side(d['initiator'])
    for side in Side:
        if side.value in kw:
            kw[side.value] = Endpoint.from_json(kw[side.value])
    return Pair(**kw)


def message_to_json(m: Message) -> dict:
    """Everything about a message except its text."""
    d = {name: getattr(m, name) for name in _MSG_FIELDS}
    d['sender'] = _side_value(m.sender)
    d['recipient'] = m.recipient.value
    d['state'] = m.state.value
    return d


def message_from_json(d) -> Message:
    """A message rebuilt from the journal: its text is not there, so the body is ''."""
    kw = {k: v for k, v in d.items() if k in _MSG_FIELDS}
    kw['body'] = ''
    kw['sender'] = Side(d['sender']) if d.get('sender') is not None else None
    kw['recipient'] = Side(d['recipient'])
    kw['state'] = MsgState(d.get('state', MsgState.ACCEPTED.value))
    return Message(**kw)


# ---------------------------------------------------------------- fold

class _Fold:
    """One pair's state, built by applying its journal events in order."""

    def __init__(self):
        self.pair = None
        self.req_id = None
        self.messages = {}
        self.targets = {}
        self.ag_announced = set()

    def message(self, msg_id):
        msg = self.messages.get(msg_id)
        if msg is None:
            raise StoreCorrupt('event for an unknown message')
        return msg

    def apply(self, event, obj=None):
        """Apply one event. `obj` is the caller's live Pair/Message for the two create events."""
        if not isinstance(event, dict):
            raise StoreCorrupt('event is not an object')
        name = event.get('ev')
        handler = _HANDLERS.get(name) if isinstance(name, str) else None
        if handler is None:
            raise StoreCorrupt(f'unknown event {str(name)[:40]!r}')
        if self.pair is None and name not in ('pair_created', 'team_link_created'):
            raise StoreCorrupt(f'{name} before pair_created')
        try:
            handler(self, event, float(event['t']), obj)
        except (KeyError, TypeError, ValueError, AttributeError) as e:
            raise StoreCorrupt(f'bad {name} event ({type(e).__name__})') from None


def _pair_created(f, event, t, obj):
    if f.pair is not None:
        raise StoreCorrupt('second pair_created')
    pair = obj if obj is not None else pair_from_json(event['pair'])
    pair.seq = 0                           # derived from the messages that follow
    f.pair, f.req_id = pair, event.get('req_id')


def _msg_accepted(f, event, t, obj):
    msg = obj if obj is not None else message_from_json(event['msg'])
    if msg.id in f.messages:
        raise StoreCorrupt('message accepted twice')
    if msg.pair_id != f.pair.id:
        raise StoreCorrupt('message belongs to another pair')
    f.messages[msg.id] = msg
    f.pair.seq = max(f.pair.seq, msg.seq)


def _check_info(event):
    if not isinstance(event.get('info') or {}, dict):
        raise StoreCorrupt(f'{event["ev"]} info is not an object')


def _msg_state(f, event, t, obj):
    msg = f.message(event['id'])
    new = MsgState(event['state'])
    _check_info(event)
    if (event.get('info') or {}).get('queue_id'):
        f.targets.setdefault(msg.id, {})['queue_id'] = event['info']['queue_id']
    if msg.recipient is Side.ANTIGRAVITY and (new in (MsgState.DISPATCHED, MsgState.UNCERTAIN)
                                             or (event.get('info') or {}).get('ag_announced')):
        f.ag_announced.add(msg.id)
    msg.state, msg.detail, msg.state_at = new, event.get('detail', ''), t


def _msg_target(f, event, t, obj):
    """The exact target of a write, journaled right before it: a record only."""
    f.message(event['id'])
    _check_info(event)
    f.targets[event['id']] = event.get('info') or {}


def _msg_reported(f, event, t, obj):
    f.message(event['id']).reported = True


def _pair_ended(f, event, t, obj):
    p = f.pair
    p.state, p.ended_at, p.ended_by, p.end_reason = 'ended', t, event['by'], event.get('reason', '')


_HANDLERS = {'pair_created': _pair_created, 'team_link_created': _pair_created, 'msg_accepted': _msg_accepted, 'msg_state': _msg_state,
             'msg_target': _msg_target, 'msg_reported': _msg_reported, 'pair_ended': _pair_ended}


def _fold_events(events, where=''):
    f = _Fold()
    for i, event in enumerate(events, 1):
        try:
            f.apply(event)
        except StoreCorrupt as e:
            raise StoreCorrupt(f'{where}event {i}: {e.reason}') from None
    return f


def fold(events: list[dict]) -> tuple[Pair | None, dict[str, Message]]:
    """(pair, messages by id) for one pair's events."""
    f = _fold_events(events)
    return f.pair, f.messages


# ---------------------------------------------------------------- Store

class Store:
    """All pairs and messages, always equal to what the journals fold to (plus the texts of the
    messages accepted this run, which only memory holds)."""

    def __init__(self, paths: Paths, clock=time.time):
        self.paths = paths
        self._clock = clock
        self.pairs: dict[str, Pair] = {}
        self.messages: dict[str, Message] = {}
        self._folds: dict[str, _Fold] = {}
        self._req_pairs: dict[str, str] = {}
        self._req_msgs: dict[str, str] = {}

    def open(self) -> None:
        """Create the private dirs and rebuild everything from journal/*.jsonl."""
        for d in (self.paths.state_dir, self.paths.journal_dir, self.paths.logs_dir):
            _private_dir(d)
        folds = {}
        for path in sorted(self.paths.journal_dir.glob('*.jsonl')):
            if not path.is_file() or not _SAFE_ID.fullmatch(path.stem):
                continue
            f = _fold_events(read_events(path), f'journal {path.name}: ')
            if f.pair is None:
                log.warning('journal %s: no complete pair_created; ignored', path.name)
                continue
            if f.pair.id != path.stem:
                raise StoreCorrupt(f'journal {path.name}: pair id does not match the file name')
            folds[f.pair.id] = f
        messages = {}
        for f in folds.values():
            for msg_id, msg in f.messages.items():
                if msg_id in messages:
                    raise StoreCorrupt(f'journal {f.pair.id}.jsonl: duplicate message id')
                messages[msg_id] = msg
        try:
            Teams(f.pair for f in folds.values())
        except ValueError as error:
            raise StoreCorrupt(f'invalid active links: {error}') from None
        self._folds = folds
        self.pairs.clear()
        self.pairs.update((pid, f.pair) for pid, f in folds.items())
        self.messages.clear()
        self.messages.update(messages)
        self._req_pairs = {f.req_id: pid for pid, f in folds.items() if f.req_id}
        self._req_msgs = {}
        for msg in sorted(messages.values(), key=lambda m: m.created_at):
            if msg.req_id:
                self._req_msgs.setdefault(msg.req_id, msg.id)
        log.info('store: %d pair(s), %d message(s)', len(self.pairs), len(self.messages))

    def journal_path(self, pair_id) -> Path:
        if not isinstance(pair_id, str) or not _SAFE_ID.fullmatch(pair_id):
            raise ValueError('unsafe pair id')
        return self.paths.journal_dir / f'{pair_id}.jsonl'

    def _event(self, name, **fields_):
        return {'t': self._clock(), 'ev': name, **fields_}

    def _commit(self, pair_id, event, obj=None):
        """Journal first (fsync'd), then apply the very same event to memory."""
        append_event(self.journal_path(pair_id), event)
        self._folds[pair_id].apply(event, obj)

    # writes

    def create_pair(self, pair: Pair, req_id: str | None) -> Pair:
        path = self.journal_path(pair.id)
        if pair.id in self.pairs:
            raise ValueError('pair id already exists')
        pair.seq = 0
        # The creation record itself is the downgrade guard. Older readers
        # reject the event before routing anything, even after the team splits.
        shared = any(self.active_pairs_for(pair.endpoint(side).id) for side in pair.sides)
        if shared:
            Teams([*self.pairs.values(), pair])  # never persist a graph we cannot reopen
        event = self._event('team_link_created' if shared else 'pair_created',
                            pair=pair_to_json(pair), req_id=req_id)
        append_event(path, event)
        f = _Fold()
        f.apply(event, pair)
        self._folds[pair.id] = f
        self.pairs[pair.id] = pair
        if req_id:
            self._req_pairs[req_id] = pair.id
        return pair

    def accept(self, msg: Message) -> Message:
        """Assign the next seq and created_at, journal msg_accepted (without the text), and keep `msg`,
        text included, as the live object."""
        f = self._folds[msg.pair_id]
        if msg.id in self.messages:
            raise ValueError('message id already used')
        now = self._clock()
        msg.seq = f.pair.seq + 1
        msg.created_at = msg.state_at = now
        msg.state, msg.detail, msg.reported = MsgState.ACCEPTED, '', False
        self._commit(msg.pair_id, {'t': now, 'ev': 'msg_accepted', 'msg': message_to_json(msg)}, msg)
        self.messages[msg.id] = msg
        if msg.req_id:
            self._req_msgs.setdefault(msg.req_id, msg.id)
        return msg

    def set_state(self, msg_id, state: MsgState, detail: str = '', info: dict | None = None) -> Message:
        """Journal a state change. Non-JSON `info` values (e.g. Path) are stored as strings."""
        msg = self.messages[msg_id]
        info = json.loads(json.dumps(info, default=str)) if info else {}
        self._commit(msg.pair_id, self._event('msg_state', id=msg_id, state=MsgState(state).value,
                                              detail=detail or '', info=info))
        return msg

    def ag_announced(self, msg):
        """A queued reminder retains the original reference, even across a notice recovery."""
        return msg.id in self._folds[msg.pair_id].ag_announced

    def set_target(self, msg_id, info: dict, *, reminder=False) -> Message:
        """Journal (fsync'd) the exact target a transport is about to write to. Only while the
        message is DISPATCHING, or for a requested reread reminder after collection."""
        msg = self.messages[msg_id]
        if reminder:
            if msg.state is not MsgState.DELIVERED or msg.recipient is not Side.ANTIGRAVITY:
                raise ValueError('invalid reminder')
            info = dict(info, reminder=True)
        elif msg.state is not MsgState.DISPATCHING:
            raise ValueError('no write in progress for this message')
        info = json.loads(json.dumps(info, default=str)) if info else {}
        self._commit(msg.pair_id, self._event('msg_target', id=msg_id, info=info))
        return msg

    def target_for(self, msg):
        return self._folds[msg.pair_id].targets.get(msg.id, {})

    def mark_reported(self, msg_id) -> None:
        msg = self.messages[msg_id]
        if not msg.reported:
            self._commit(msg.pair_id, self._event('msg_reported', id=msg_id))

    def end_pair(self, pair_id, by: str, reason: str) -> Pair:
        """End once; a later call returns the pair unchanged (the first ender and reason stand)."""
        pair = self.pairs[pair_id]
        if pair.state != 'ended':
            self._commit(pair_id, self._event('pair_ended', by=_side_value(by), reason=reason))
        return pair

    # queries

    def teams(self):
        return Teams(self.pairs.values())

    def active_pairs_for(self, endpoint_id, side=None) -> list[Pair]:
        return [p for p in self.pairs.values() if p.state == 'active'
                and p.member_side(endpoint_id) is not None
                and (side is None or p.member_side(endpoint_id) is side)]

    def pair_between(self, a, b):
        return next((p for p in self.active_pairs_for(a) if p.member_side(b) is not None), None)

    def pair_by_code(self, side, endpoint_id, code):
        # Include ended pairs. A short code shared with an old link is unsafe.
        hits = [p for p in self.pairs.values() if p.short_id == code and p.member_side(endpoint_id) is side]
        return hits[0] if len(hits) == 1 else None

    def active_pair_for(self, endpoint_id) -> Pair | None:
        """Single-link callers must never silently choose between partners."""
        live = self.active_pairs_for(endpoint_id)
        return live[0] if len(live) == 1 else None

    def latest_pair_for(self, endpoint_id, partner_side=None) -> Pair | None:
        mine = [p for p in self.pairs.values() if p.member_side(endpoint_id) is not None
                and (partner_side is None or p.other(p.member_side(endpoint_id)) is partner_side)]
        return max(mine, key=lambda p: p.created_at, default=None)

    def messages_for(self, pair_id) -> list[Message]:
        f = self._folds.get(pair_id)
        return sorted(f.messages.values(), key=lambda m: m.seq) if f else []

    def outstanding(self, pair):
        """Requests without a linked answer delivered to the requesting app."""
        if pair.state != 'active':
            return []
        messages = self._folds[pair.id].messages.values()
        answered = {m.about_id for m in messages if m.kind == 'message' and m.state is MsgState.DELIVERED}
        return [m for m in messages if m.expects_reply and m.id not in answered
                and m.state not in NOT_DELIVERED_STATES]

    def find_req(self, req_id) -> Message | Pair | None:
        """The message or pair a request id created. A pair op journals both with one
        req_id; its first message wins because it carries the result the CLI reports."""
        if not req_id:
            return None
        if req_id in self._req_msgs:
            return self.messages[self._req_msgs[req_id]]
        if req_id in self._req_pairs:
            return self.pairs[self._req_pairs[req_id]]
        return None

    def find_duplicate(self, pair_id, sender: Side, sha256: str, now: float, *, about_id=None) -> Message | None:
        """The most recent message from `sender` with the same text (sha256) within DUP_WINDOW_S
        that was not ruled undelivered: an accidental repeat."""
        f = self._folds.get(pair_id)
        if f is None:
            return None
        hits = [m for m in f.messages.values()
                if m.kind == 'message' and m.sender == sender and m.sha256 == sha256 and m.about_id == about_id
                and now - m.created_at <= DUP_WINDOW_S and m.state not in NOT_DELIVERED_STATES]
        return max(hits, key=lambda m: m.seq, default=None)

    def write_cache(self) -> None:
        """pairs.json: an informational snapshot of every pair (no message text)."""
        _private_dir(self.paths.state_dir)
        pairs = sorted(self.pairs.values(), key=lambda p: p.created_at)
        atomic_json_write(self.paths.cache_file,
                          {'written_at': self._clock(), 'pairs': [pair_to_json(p) for p in pairs]})
