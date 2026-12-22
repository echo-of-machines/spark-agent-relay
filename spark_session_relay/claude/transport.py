"""Claude Desktop transport: inbox frames, receipts and the reply socket.

The relay writes one JSON line into a verified idle engine's inbox socket. The engine sends
no receipt for a message it accepts, so a completed write counts as delivered unless a
receipt says otherwise within RECEIPT_WAIT_S: 'held' (the inbox waits for approval) or
refused / dropped / expired / denied (not delivered). A receipt that comes later goes to
on_receipt(msg_id, state), which the dispatcher sets. Receipts and native SendMessage replies
arrive on the relay's own reply socket and are trusted only by kernel peer identity plus the
frame's `from` address. The relay never writes back to Claude and never reads transcripts.

Right before the write, deliver() hands the exact engine (pid, procStart, session id) to
spark_session_relay.transports.journal_target(), which journals it fsync'd during a dispatcher write;
if that fails, nothing is written.
"""
import asyncio
import inspect
import json
import logging
import os
import re
import socket
import stat
import struct
import time
from dataclasses import dataclass
from typing import TYPE_CHECKING, Awaitable, Callable, Optional

from spark_session_relay.config import (CLAUDE_FRAME_MAX_BYTES, CLAUDE_SEND_GAP_S, RECEIPT_WAIT_S, REPLY_SOCKET_LINE_MAX,
                            REPLY_SOCKET_MAX_CONN, Paths)
from spark_session_relay.envelope import strip_cross_session
from spark_session_relay.model import ClaudeSession, Delivery, Message, MsgState, Readiness, Side
from spark_session_relay.procfs import Proc
from spark_session_relay.transports import journal_target

if TYPE_CHECKING:
    from spark_session_relay.claude.discovery import ClaudeDiscovery

log = logging.getLogger(__name__)

NativeReplyHandler = Callable[[ClaudeSession, str, str], Awaitable[None]]   # (session, native msg_id, inner text)
PeerIdentity = Callable[[socket.socket], tuple[int, str]]                  # connected socket -> (pid, proc start)

REPLY_READ_TIMEOUT_S = 30.0
REPLY_LINES_PER_CONN = 8
RECEIPT_POLL_S = 0.1
RECEIPT_KEEP_S = 3600.0          # a held message expires after 5 min (F3); keep its record well past that
CONNECT_TIMEOUT_S = 5.0
WRITE_TIMEOUT_S = 10.0

CLOSED = 'Claude session closed'
TOO_LARGE = 'message too large for Claude inbox'
IDENTITY = 'Claude session identity check failed'
NO_CONNECT = 'could not connect to the Claude session'
REGISTRY = 'could not read the Claude session registry'
HELD_TEXT = "Claude's inbox is holding it for approval"
WRITE_LOST = 'the write to the Claude session could not be completed'
NOT_JOURNALED = 'the relay could not record the send; nothing was written'

_RECEIPT_STATES = {'held': MsgState.HELD, 'delivered': MsgState.DELIVERED, 'expired': MsgState.EXPIRED,
                   'denied': MsgState.DENIED, 'refused': MsgState.REFUSED, 'dropped': MsgState.DROPPED}
_RECEIPT_TEXT = {MsgState.REFUSED: 'the Claude session refused it',
                 MsgState.DENIED: 'denied in Claude',
                 MsgState.EXPIRED: 'held for approval and expired',
                 MsgState.DROPPED: 'the Claude session dropped it'}
_CONTROL = re.compile(r'[\x00-\x1f\x7f]+')
_BUSY_STATUSES = ('busy', 'waiting')


class _PeerMismatch(ValueError):
    """The socket's kernel peer is not the engine the registry names."""


def _receipt_state(status, detail) -> Optional[MsgState]:
    if status == 'expired' and detail == 'refused':     # how the engine sends 'refused' (F4)
        return MsgState.REFUSED
    return _RECEIPT_STATES.get(status) if isinstance(status, str) else None


def _receipt_detail(state: MsgState, reason) -> str:
    text = _RECEIPT_TEXT.get(state, '')
    if text and isinstance(reason, str) and reason.strip():
        text += f' ({_CONTROL.sub(" ", reason).strip()[:200]})'
    return text


@dataclass
class _Sent:
    """A frame we wrote; receipts are matched against the engine it went to."""
    msg_id: str
    pid: int
    proc_start: str
    socket: str
    created: float
    state: Optional[MsgState] = None      # the last receipt state, then the state deliver() returned
    detail: str = ''
    returned: bool = False                # deliver() has returned: later receipts go to on_receipt


class ClaudeTransport:
    """Transport for Claude Desktop Code sessions (implements spark_session_relay.transports.Transport)."""

    side = Side.CLAUDE

    def __init__(self, paths: Paths, discovery: 'ClaudeDiscovery', on_native_reply: NativeReplyHandler | None = None,
                 clock=time.time, sleep=asyncio.sleep, *, peer_identity: PeerIdentity | None = None):
        self.paths = paths
        self.discovery = discovery
        self.on_native_reply = on_native_reply      # settable later (daemon wiring)
        self.on_receipt: Callable[[str, MsgState], object] | None = None   # set by the dispatcher
        self.receipt_wait = RECEIPT_WAIT_S
        self.read_timeout = REPLY_READ_TIMEOUT_S
        self._clock = clock
        self._sleep = sleep
        self._peer_identity = peer_identity or self._kernel_peer
        self._proc = getattr(discovery, 'proc', None) or Proc(paths.proc_root)
        self._server = None
        self._inode = None
        self._closing = False
        self._conns = set()
        self._tasks = set()
        self._locks: dict[str, asyncio.Lock] = {}
        self._last_write: dict[str, float] = {}
        self._sent: dict[str, _Sent] = {}
        self._described: dict[str, dict] = {}

    # ---- lifecycle -------------------------------------------------------------------------------
    async def start(self) -> None:
        """Bind the reply socket. The caller holds the daemon lock, so a leftover file is stale."""
        if self._server is not None:
            return
        path = self.paths.reply_socket
        path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        info = path.parent.lstat()
        if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o077:
            raise PermissionError(f'unsafe reply socket directory: {path.parent}')
        try:
            path.unlink()
        except FileNotFoundError:
            pass
        self._closing = False
        self._server = await asyncio.start_unix_server(self._accept, path=str(path), limit=REPLY_SOCKET_LINE_MAX)
        os.chmod(path, 0o600)
        self._inode = path.lstat().st_ino

    async def stop(self) -> None:
        server, self._server = self._server, None
        if server is None:
            return
        self._closing = True
        server.close()
        for writer in list(self._conns):
            writer.close()
        tasks = list(self._tasks)
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        try:
            await asyncio.wait_for(server.wait_closed(), 5)
        except TimeoutError:
            log.warning('reply socket: server did not close in time')
        try:
            info = self.paths.reply_socket.lstat()
            if info.st_ino == self._inode and stat.S_ISSOCK(info.st_mode):
                self.paths.reply_socket.unlink()
        except FileNotFoundError:
            pass

    # ---- Transport interface ---------------------------------------------------------------------
    async def readiness(self, host_id) -> Readiness:
        """IDLE, BUSY, WAITING_INPUT, CLOSED (no live session), or UNKNOWN when the registry or the status
        in it cannot be read; the dispatcher delivers on UNKNOWN (fail-open)."""
        try:
            session = self.discovery.session(host_id)
        except (OSError, ValueError):
            return Readiness.UNKNOWN
        if session is None:
            return Readiness.CLOSED
        self._remember(session)
        if session.status == 'idle':
            return Readiness.IDLE
        return {'busy': Readiness.BUSY, 'waiting': Readiness.WAITING_INPUT}.get(session.status, Readiness.UNKNOWN)

    async def deliver(self, host_id, msg: Message, text: str) -> Delivery:
        async with self._locks.setdefault(host_id, asyncio.Lock()):
            await self._send_gap(host_id)
            try:
                session = self.discovery.session(host_id)
            except (OSError, ValueError):
                return Delivery(MsgState.FAILED, REGISTRY, requeue=True)
            if session is None:
                return Delivery(MsgState.FAILED, CLOSED, requeue=True)
            self._remember(session)
            if session.status in _BUSY_STATUSES:          # an unreadable status goes ahead (fail-open)
                return Delivery(MsgState.FAILED, session.status, requeue=True)
            frame = {'type': 'user', 'message': {'role': 'user', 'content': text}, 'msg_id': msg.id,
                     'uuid': msg.uuid, 'session_id': session.session_id,
                     'from': f'uds:{self.paths.reply_socket}', 'priority': 'next'}
            raw = (json.dumps(frame, ensure_ascii=False) + '\n').encode()
            if len(raw) > CLAUDE_FRAME_MAX_BYTES:
                return Delivery(MsgState.FAILED, TOO_LARGE)
            info = {'pid': session.pid, 'proc_start': session.proc_start, 'session_id': session.session_id}
            try:
                writer = await self._connect(session)
            except (OSError, ValueError, TimeoutError) as error:
                return self._not_written(host_id, session, error)
            try:
                journal_target(info)                 # the verified engine is on disk before the first byte
            except Exception as error:
                await self._close(writer)
                log.error('claude delivery %s: could not journal its target (%s); nothing written',
                          msg.id, type(error).__name__)
                return Delivery(MsgState.FAILED, NOT_JOURNALED, requeue=True)
            rec = self._register(msg, session)
            try:
                writer.write(raw)
                await asyncio.wait_for(writer.drain(), WRITE_TIMEOUT_S)
            except (OSError, TimeoutError):
                await self._close(writer)
                return self._returned(rec, Delivery(MsgState.UNCERTAIN, WRITE_LOST, info=info))
            self._last_write[host_id] = self._clock()
        try:
            # The connection stays open through the receipt wait, as in the spikes.
            deadline = self._clock() + self.receipt_wait
            while rec.state is None and self._clock() < deadline:
                await self._sleep(RECEIPT_POLL_S)
        finally:
            await self._close(writer)
        if rec.state is None or rec.state is MsgState.DELIVERED:
            return self._returned(rec, Delivery(MsgState.DELIVERED, '', info=info))
        if rec.state is MsgState.HELD:
            return self._returned(rec, Delivery(MsgState.HELD, HELD_TEXT, info=info))
        self._sent.pop(rec.msg_id, None)              # final: nothing more to hear about it
        return Delivery(rec.state, rec.detail, info=info)

    def describe(self, host_id) -> dict | None:
        if host_id not in self._described:
            try:
                session = self.discovery.session(host_id)
            except (OSError, ValueError):
                session = None
            if session is None:
                return None
            self._remember(session)
        return dict(self._described[host_id])

    # ---- delivery helpers ------------------------------------------------------------------------
    async def _send_gap(self, host_id):
        last = self._last_write.get(host_id)
        if last is not None:
            wait = last + CLAUDE_SEND_GAP_S - self._clock()
            if wait > 0:
                await self._sleep(wait)

    async def _connect(self, session: ClaudeSession):
        _reader, writer = await asyncio.wait_for(asyncio.open_unix_connection(str(session.socket_path)),
                                                 CONNECT_TIMEOUT_S)
        try:
            peer = self._peer_identity(writer.get_extra_info('socket'))
        except (OSError, ValueError) as error:
            await self._close(writer)
            raise _PeerMismatch(type(error).__name__) from error
        if tuple(peer) != (session.pid, session.proc_start):
            await self._close(writer)
            raise _PeerMismatch('kernel peer differs from the session record')
        return writer

    def _not_written(self, host_id, session: ClaudeSession, error) -> Delivery:
        """Nothing was sent: requeue only when the engine we looked at is gone."""
        try:
            now = self.discovery.session(host_id)
        except (OSError, ValueError):
            now = None
        if now is None or (now.pid, now.proc_start) != (session.pid, session.proc_start):
            return Delivery(MsgState.FAILED, CLOSED, requeue=True)
        log.warning('claude delivery to %s refused before writing: %s', host_id, error)
        return Delivery(MsgState.FAILED, IDENTITY if isinstance(error, _PeerMismatch) else NO_CONNECT)

    def restore_receipt(self, host_id, msg, target):
        """Resume receipt tracking only for the exact engine that received the frame."""
        session = self.discovery.session(host_id)
        if session and (session.pid, session.proc_start, session.session_id) == (
                target.get('pid'), target.get('proc_start'), target.get('session_id')):
            rec = self._register(msg, session)
            rec.state, rec.returned = msg.state, True
            return True
        return False

    def _register(self, msg: Message, session: ClaudeSession) -> _Sent:
        now = self._clock()
        for key in [k for k, r in self._sent.items() if now - r.created > RECEIPT_KEEP_S]:
            del self._sent[key]
        rec = _Sent(msg_id=msg.id, pid=session.pid, proc_start=session.proc_start,
                    socket=str(session.socket_path), created=now)
        self._sent[msg.id] = rec
        return rec

    @staticmethod
    def _returned(rec: _Sent, delivery: Delivery) -> Delivery:
        """deliver() is about to return this: later receipts are news only if they differ from it."""
        rec.state, rec.returned = delivery.state, True
        return delivery

    def _kernel_peer(self, sock) -> tuple[int, str]:
        pid, uid, _gid = struct.unpack('3i', sock.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED,
                                                            struct.calcsize('3i')))
        if uid != os.getuid():
            raise ValueError('socket peer belongs to another user')
        return pid, self._proc.start_time(pid)

    def _remember(self, session: ClaudeSession):
        self._described[session.host_session_id] = {'title': session.title, 'cwd': session.cwd}

    @staticmethod
    async def _close(writer):
        writer.close()
        try:
            await writer.wait_closed()
        except OSError:
            pass

    # ---- reply socket ----------------------------------------------------------------------------
    def _accept(self, reader, writer):
        if self._closing or len(self._conns) >= REPLY_SOCKET_MAX_CONN:
            log.warning('reply socket: connection refused (closing or at the connection limit)')
            writer.close()
            return
        self._conns.add(writer)
        task = asyncio.create_task(self._serve(reader, writer))
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    async def _serve(self, reader, writer):
        try:
            try:
                peer = tuple(self._peer_identity(writer.get_extra_info('socket')))
            except (OSError, ValueError):
                log.info('reply socket: dropped a connection with no verifiable peer')
                return
            for _ in range(REPLY_LINES_PER_CONN):
                try:
                    raw = await asyncio.wait_for(reader.readline(), self.read_timeout)
                except ValueError:
                    log.warning('reply socket: dropped an oversized line from pid %s', peer[0])
                    return
                except TimeoutError:
                    log.info('reply socket: read timeout from pid %s', peer[0])
                    return
                if not raw.endswith(b'\n'):
                    return                                   # EOF (possibly mid-line)
                await self._on_line(peer, raw)
        except OSError as error:
            log.info('reply socket: connection error (%s)', type(error).__name__)
        finally:
            self._conns.discard(writer)
            await self._close(writer)

    async def _on_line(self, peer: tuple, raw: bytes):
        try:
            frame = json.loads(raw)
        except ValueError:
            log.info('reply socket: dropped a non-JSON line from pid %s', peer[0])
            return
        if not isinstance(frame, dict):
            log.info('reply socket: dropped a non-object frame from pid %s', peer[0])
        elif frame.get('type') == 'control' and frame.get('action') == 'peer_message_status':
            await self._on_receipt(peer, frame)
        elif frame.get('type') == 'user':
            await self._on_user(peer, frame)
        else:
            log.info('reply socket: dropped an unsupported frame from pid %s', peer[0])

    async def _on_receipt(self, peer: tuple, frame: dict):
        orig = frame.get('orig_msg_id')
        rec = self._sent.get(orig) if isinstance(orig, str) else None
        if rec is None:
            log.info('reply socket: dropped a receipt for an unknown message')
            return
        if peer != (rec.pid, rec.proc_start) or frame.get('from') != f'uds:{rec.socket}':
            log.warning('reply socket: dropped a receipt for %s not from the engine it was written to', rec.msg_id)
            return
        state = _receipt_state(frame.get('status'), frame.get('status_detail'))
        if state is None:
            log.info('reply socket: ignored a receipt status for %s', rec.msg_id)
            return
        if state is rec.state:
            return                                           # nothing new
        rec.state, rec.detail = state, _receipt_detail(state, frame.get('reason'))
        if not rec.returned:
            return                                           # deliver() is still waiting and reports it
        if state not in (MsgState.HELD, MsgState.DELIVERED):
            self._sent.pop(rec.msg_id, None)                 # final: nothing more to hear about it
        await self._report(rec.msg_id, state)

    async def _report(self, msg_id: str, state: MsgState):
        """A receipt that came after deliver() returned goes to the dispatcher's callback."""
        if self.on_receipt is None:
            log.info('reply socket: no handler for a late receipt for %s', msg_id)
            return
        try:
            result = self.on_receipt(msg_id, state)
            if inspect.isawaitable(result):
                await result
        except Exception as error:
            log.warning('late receipt callback failed for %s: %s', msg_id, type(error).__name__)

    async def _on_user(self, peer: tuple, frame: dict):
        try:
            session = self.discovery.by_engine_pid(peer[0])
        except (OSError, ValueError):
            session = None
        if session is None or session.proc_start != peer[1]:
            log.warning('reply socket: dropped a message not from a live Claude Desktop session (pid %s)', peer[0])
            return
        if frame.get('from') != f'uds:{session.socket_path}':
            log.warning('reply socket: dropped a message whose from address is not pid %s own socket', peer[0])
            return
        message, msg_id = frame.get('message'), frame.get('msg_id')
        content = message.get('content') if isinstance(message, dict) else None
        if not isinstance(msg_id, str) or not msg_id or not isinstance(content, str):
            log.info('reply socket: dropped a malformed message from pid %s', peer[0])
            return
        if self.on_native_reply is None:
            log.info('reply socket: no handler for a native reply from pid %s', peer[0])
            return
        self._remember(session)
        try:
            await self.on_native_reply(session, msg_id, strip_cross_session(content)[1])
        except Exception as error:
            log.error('native reply handler failed: %s', type(error).__name__)
