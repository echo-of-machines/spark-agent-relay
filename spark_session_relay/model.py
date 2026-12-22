"""Spark Session Relay v3 shared data types. Standard library only, no IO."""
from dataclasses import dataclass, field
from enum import Enum
from pathlib import Path
from typing import Optional


class Side(str, Enum):
    CLAUDE = 'claude'
    CODEX = 'codex'
    ANTIGRAVITY = 'antigravity'

    @property
    def label(self):
        return self.value.capitalize()


class MsgState(str, Enum):
    ACCEPTED = 'accepted'        # journaled, seq assigned, not yet attempted
    QUEUED = 'queued'            # waiting for the recipient to be idle or reopened
    DISPATCHING = 'dispatching'  # about to write (journaled + fsync'd before the write)
    DISPATCHED = 'dispatched'    # written, outcome not known yet
    DELIVERED = 'delivered'
    HELD = 'held'                # Claude inbox holding for approval; pending, may still deliver
    REFUSED = 'refused'
    DENIED = 'denied'
    DROPPED = 'dropped'
    EXPIRED = 'expired'
    FAILED = 'failed'            # nothing was sent
    UNCERTAIN = 'uncertain'      # write happened, outcome unknown; never auto-resent
    CANCELLED = 'cancelled'      # pair ended before delivery


FINAL_STATES = frozenset({MsgState.DELIVERED, MsgState.REFUSED, MsgState.DENIED, MsgState.DROPPED,
                          MsgState.EXPIRED, MsgState.FAILED, MsgState.CANCELLED})
# Not delivered and definitely not going to be: the sender is told.
NOT_DELIVERED_STATES = frozenset({MsgState.REFUSED, MsgState.DENIED, MsgState.DROPPED,
                                  MsgState.EXPIRED, MsgState.FAILED, MsgState.CANCELLED})


class Readiness(str, Enum):
    IDLE = 'idle'
    WAITING_INPUT = 'waiting'  # Claude reports waiting, distinct from computing
    BUSY = 'busy'          # Claude busy|waiting, Codex active
    CLOSED = 'closed'      # Claude: no live engine; Codex: not held by the window
    UNKNOWN = 'unknown'    # transport could not tell (Codex slow, IPC error): delivered anyway (fail-open)
    NATIVE_QUEUE = 'native_queue'  # Codex manages the wait for idle through its own queue


CODEX_QUEUE_ACCEPTED = 'accepted by the Codex queue'


@dataclass
class Delivery:
    """Outcome of one transport.deliver() call."""
    state: MsgState
    detail: str = ''
    requeue: bool = False          # nothing was sent and the recipient is busy/closed: put back in queue
    info: dict = field(default_factory=dict)   # transport facts journaled with the state (never message text)


@dataclass
class ClaudeSession:
    host_session_id: str           # Desktop 'local_<uuid>' (stable across engine restarts)
    session_id: str                # engine id (may change on /clear) == CLAUDE_CODE_SESSION_ID
    title: str
    cwd: str
    status: str                    # 'idle' | 'busy' | 'waiting'
    pid: int
    proc_start: str
    socket_path: Path
    engine_version: str
    permission_mode: str
    registry_path: Path
    last_activity_ms: int = 0


@dataclass
class SavedClaudeSession:          # metadata only, no live engine
    host_session_id: str
    session_id: str
    title: str
    cwd: str
    last_activity_ms: int


@dataclass
class CodexTask:
    thread_id: str
    title: str
    cwd: str
    updated_at: int
    held: Optional[bool]           # owner discovery result; None = unknown (timeout)
    status: str                    # 'idle' | 'busy' | 'closed' | 'unknown'
    on_screen: bool
    sandbox: str                   # 'full' | 'restricted' | 'unknown'
    approval: str                  # raw approval_mode string or ''
    queueable: bool = False        # Codex can accept input even without the old Desktop socket


@dataclass
class Caller:
    side: Optional[Side]           # None for admin-only callers
    endpoint_id: Optional[str]     # Claude host ID, Codex thread ID or ag:<conversation UUID>
    title: str
    pid: int
    agent_like: bool = False       # admin only: called from under an agent runtime that is not a known session/task

    @property
    def is_agent(self) -> bool:
        """A recognized session, or (admin only) a caller under some other agent runtime."""
        return self.side is not None or self.agent_like


@dataclass
class Endpoint:
    side: Side
    id: str                        # Claude host ID | Codex thread ID | ag:<conversation UUID>
    title: str
    cwd: str

    def to_json(self):
        return {'side': self.side.value, 'id': self.id, 'title': self.title, 'cwd': self.cwd}

    @classmethod
    def from_json(cls, d):
        return cls(Side(d['side']), d['id'], d.get('title', ''), d.get('cwd', ''))


@dataclass
class Message:
    id: str                        # uuid4 with hyphens (also Claude msg_id)
    uuid: str                      # second uuid4 with hyphens (Claude frame 'uuid')
    pair_id: str
    seq: int                       # per-pair, strictly increasing, never reused
    sender: Optional[Side]         # None for relay notices
    recipient: Side
    kind: str                      # 'message' | 'notice'
    body: str                      # in memory only, never journaled; '' once rebuilt after a restart
    sha256: str
    req_id: Optional[str]
    created_at: float
    state: MsgState = MsgState.ACCEPTED
    detail: str = ''
    notice_kind: Optional[str] = None   # see NOTICE_KINDS
    about_id: Optional[str] = None      # notice: the message it is about (journaled; the text is not)
    reported: bool = False              # CLI already returned a result for this message
    state_at: float = 0.0
    expects_reply: bool = False  # explicit request, distinct from reply linkage


NOTICE_KINDS = ('not_delivered', 'ended', 'restart', 'uncertain')


@dataclass
class Pair:
    id: str                        # uuid4 hex[:8]-style short ids are display only; id is full uuid4
    created_at: float
    initiator: Side
    claude: Endpoint | None = None
    codex: Endpoint | None = None
    state: str = 'active'          # 'active' | 'ended'
    seq: int = 0                   # highest seq assigned
    ended_at: Optional[float] = None
    ended_by: Optional[str] = None # app name | 'user' | 'relay'
    end_reason: str = ''
    requires_seq: bool = False  # old journal headers had only a pair code

    antigravity: Endpoint | None = None

    def __post_init__(self):
        members = self.sides
        if (len(members) != 2 or self.initiator not in members
                or any(self.endpoint(side).side is not side for side in members)
                or self.endpoint(members[0]).id == self.endpoint(members[1]).id):
            raise ValueError('Expected two distinct endpoints in different apps')

    @property
    def sides(self):
        return tuple(side for side in Side if getattr(self, side.value) is not None)

    @property
    def short_id(self):
        return self.id.replace('-', '')[:4]

    def endpoint(self, side):
        endpoint = getattr(self, Side(side).value)
        if endpoint is None:
            raise ValueError('Not a member of this pair')
        return endpoint

    def other(self, side):
        self.endpoint(side)
        return next(s for s in self.sides if s != side)

    def member_side(self, endpoint_id):
        return next((s for s in self.sides if self.endpoint(s).id == endpoint_id), None)
