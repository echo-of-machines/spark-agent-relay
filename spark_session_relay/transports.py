"""The single interface both transports implement (no isinstance branches anywhere), and the
pre-write journal hook a transport calls right before it writes."""
from contextlib import contextmanager
from contextvars import ContextVar
from typing import Callable, Optional, Protocol

from spark_session_relay.model import Delivery, Message, MsgState, Readiness, Side


class Transport(Protocol):
    side: Side
    on_receipt: Optional[Callable[[str, MsgState], None]]
    """Set by the dispatcher. A transport that learns a message's state after deliver() returned
    (Claude: a late held/refused/dropped/expired receipt) calls it with (msg_id, state)."""

    async def start(self) -> None:
        """Open long-lived resources (Codex IPC connection, Claude reply socket)."""

    async def stop(self) -> None:
        """Close everything start() opened. Must be idempotent."""

    async def readiness(self, endpoint_id: str) -> Readiness:
        """Fresh idle check, used by the queue loop right before deliver()."""

    async def deliver(self, endpoint_id: str, msg: Message, text: str) -> Delivery:
        """Write `text` (title line + message) to the endpoint. Called when readiness() was IDLE, or
        UNKNOWN (fail-open), or NATIVE_QUEUE (Codex manages the wait). Calls journal_target() right before the first byte and does not write
        if it raises. Never journals anything else and never retries a write. Returns one of:
          DELIVERED                   written, and no refusal came back (Claude: within RECEIPT_WAIT_S)
          HELD                        (Claude) the inbox is holding it; a late receipt goes to on_receipt
          FAILED (requeue=True)       nothing sent; the recipient became busy/closed: back to the queue
          FAILED / REFUSED / DROPPED / EXPIRED   not delivered
          UNCERTAIN                   written, outcome unknown (never resent)
        """

    def describe(self, endpoint_id: str) -> Optional[dict]:
        """Cached title/cwd for an endpoint. None if never seen."""


_target_hook: ContextVar[Optional[Callable[[dict], None]]] = ContextVar('spark_session_relay_target_hook', default=None)


def journal_target(info: dict) -> None:
    """A transport calls this right before its first byte, with the exact target it is about to write to
    (Claude: the engine's pid and procStart). During a dispatcher write the hook journals it (fsync'd)
    before this returns; if that fails this raises, and the transport must then not write. Outside a
    dispatcher write it does nothing. A context variable carries the hook, so deliver() keeps its signature."""
    hook = _target_hook.get()
    if hook is not None:
        hook(dict(info))


@contextmanager
def target_hook(hook: Callable[[dict], None]):
    """Route journal_target() calls made in this context (one transport.deliver()) to `hook`."""
    token = _target_hook.set(hook)
    try:
        yield
    finally:
        _target_hook.reset(token)
