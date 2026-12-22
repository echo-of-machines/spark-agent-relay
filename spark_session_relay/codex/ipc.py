"""Client for the Codex Desktop's local IPC socket (~/.codex/ipc/ipc.sock).

Moved from relay_native_codex.DesktopIPC: same frame codec (4-byte little-endian
length + JSON), same method versions. It is an internal, exact-version-gated
interface of the ChatGPT app (spike S4 on 26.930.61225), not a public API.

v3 keeps ONE long-lived connection. A reader task demuxes responses by requestId,
answers the Desktop's client-discovery requests with canHandle:false, routes
snapshot broadcasts to waiters and records which tasks the window shows.
"""
import asyncio
import json
import logging
import os
import stat
import struct
import uuid
from pathlib import Path

from spark_session_relay.config import CODEX_IPC_CONCURRENCY, CODEX_REQUEST_TIMEOUT_S, CODEX_START_TURN_TIMEOUT_S

log = logging.getLogger(__name__)

MAX_FRAME = 32 * 1024 * 1024
VERSIONS = {'thread-owner-discovery': 1, 'thread-follower-start-turn': 2,
            'thread-follower-steer-turn': 1, 'thread-stream-following-changed': 1}
SNAPSHOT_VERSION = 11          # 'thread-stream-state-changed' broadcasts (spike S4)
NO_CLIENT_FOUND = 'no-client-found'
CONNECT_TIMEOUT_S = 3.0

# Words that mark a start-turn error reply as "the task is busy" (nothing was done,
# so the message is re-queued). Gate G1(c), ChatGPT 26.930.61225 (2026-10-14): Codex sends NO
# busy error; it accepts a start-turn while a turn runs and steers it into that turn. These
# words are a guard in case a later Codex refuses instead; the idle check before every write is
# the real protection (the user accepted the small gap between that check and the write).
BUSY_ERROR_HINTS = ('busy', 'not idle', 'in progress', 'already running', 'active turn')


def is_busy_error(error) -> bool:
    """True when an IPC error reply says the task is mid-turn (see BUSY_ERROR_HINTS)."""
    text = str(error or '').lower().replace('-', ' ').replace('_', ' ')
    return any(hint in text for hint in BUSY_ERROR_HINTS)


class IPCError(ConnectionError):
    """Transport problem: timeout, disconnect, bad frame or unexpected reply."""


class IPCErrorReply(IPCError):
    """The Desktop answered resultType != success: nothing was done."""

    def __init__(self, error: str, method: str = ''):
        super().__init__(f'{method}: {error}' if method else error)
        self.error = error


class IPCNotSent(IPCError):
    """The request never reached the socket. offline=True: the Desktop is not listening."""

    def __init__(self, text: str, offline: bool = False):
        super().__init__(text)
        self.offline = offline


class _Connection:
    """One socket and its reader task; it fails its own waiters when it dies."""

    def __init__(self, reader, writer):
        self.reader, self.writer = reader, writer
        self.client_id = None
        self.pending = {}            # requestId -> Future(response frame)
        self.snapshots = []          # (thread_id, owner, Future(conversationState))
        self.on_screen = set()
        self.closed = False
        self.task = None
        self.write_lock = asyncio.Lock()


class CodexIPCClient:
    """One long-lived IPC connection, opened lazily and re-opened after a failure."""

    def __init__(self, socket_path: Path, concurrency: int = CODEX_IPC_CONCURRENCY, on_screen_cb=None):
        self.socket_path = Path(socket_path)
        self.on_screen_cb = on_screen_cb      # called (thread_id, on_screen: bool) on a change
        self.on_connect = None                # called () after every successful (re)connect
        self.request_timeout = CODEX_REQUEST_TIMEOUT_S
        self.reply_grace = 1.0                # wait this much past the Desktop's own timeoutMs
        self.protocol_warning = None          # set when a snapshot broadcast has an unexpected version
        self._sem = asyncio.Semaphore(concurrency)
        self._connect_lock = asyncio.Lock()
        self._thread_locks = {}
        self._conn = None
        self._stopped = False

    @property
    def connected(self) -> bool:
        return self._conn is not None and not self._conn.closed

    @property
    def client_id(self):
        return self._conn.client_id if self.connected else None

    def on_screen(self) -> set[str]:
        return set(self._conn.on_screen) if self.connected else set()

    async def start(self) -> None:
        """Best effort connect; a Desktop that is not running is retried on the next request."""
        self._stopped = False
        try:
            await self._connected()
        except IPCError as error:
            log.info('Codex IPC not connected at start: %s', error)

    async def stop(self) -> None:
        self._stopped = True
        conn, self._conn = self._conn, None
        if conn is not None:
            self._fail(conn, IPCError('Codex IPC client stopped'))
            if conn.task is not None:
                conn.task.cancel()
                await asyncio.gather(conn.task, return_exceptions=True)

    # -- public calls -------------------------------------------------------
    async def owner(self, thread_id: str) -> str | None:
        """The window client that holds the task, or None when nobody holds it."""
        try:
            response = await self._request('thread-owner-discovery',
                                           {'hostId': 'local', 'conversationId': thread_id})
        except IPCErrorReply as error:
            if error.error == NO_CLIENT_FOUND:
                return None
            raise
        owner = response.get('handledByClientId')
        if not isinstance(owner, str) or not owner:
            raise IPCError('owner discovery reply names no owner')
        return owner

    async def snapshot(self, thread_id: str, owner: str) -> dict:
        """Follow the task, take the first snapshot it sends, then unfollow (always)."""
        lock = self._thread_locks.setdefault(thread_id, asyncio.Lock())
        async with lock, self._sem:
            conn = await self._connected()
            future = asyncio.get_running_loop().create_future()
            waiter = (thread_id, owner, future)
            conn.snapshots.append(waiter)
            try:
                await self._write(conn, self._following(conn, thread_id, owner, True))
                try:
                    return await asyncio.wait_for(future, self.request_timeout)
                except TimeoutError:
                    raise IPCError(f'no snapshot within {self.request_timeout:g}s') from None
            finally:
                conn.snapshots.remove(waiter)
                if not conn.closed:
                    try:
                        await self._write(conn, self._following(conn, thread_id, owner, False))
                    except IPCError:
                        pass

    async def start_turn(self, thread_id: str, owner: str, text: str,
                         timeout: float = CODEX_START_TURN_TIMEOUT_S) -> dict:
        """Start a turn with the task's own settings. Returns {'turn_id': str | None}."""
        params = {'conversationId': thread_id, 'turnStart': {
            'request': {'threadId': thread_id, 'input': [{'type': 'text', 'text': text, 'text_elements': []}]},
            'context': {'inheritThreadSettings': True}}}
        response = await self._request('thread-follower-start-turn', params, target=owner, timeout=timeout)
        # The Desktop unwraps the renderer's {method, result}: result is {result: TurnStartResponse}.
        envelope = response.get('result')
        result = envelope.get('result') if isinstance(envelope, dict) else None
        result = result if isinstance(result, dict) else {}
        turn = result.get('turn')
        turn_id = turn.get('id') if isinstance(turn, dict) else result.get('turnId')
        return {'turn_id': turn_id if isinstance(turn_id, str) else None}

    # -- requests -------------------------------------------------------------
    async def _request(self, method, params, target=None, timeout=None):
        async with self._sem:
            conn = await self._connected()
            return await self._exchange(conn, method, params, target, timeout or self.request_timeout)

    async def _exchange(self, conn, method, params, target, timeout):
        rid = uuid.uuid4().hex
        future = asyncio.get_running_loop().create_future()
        conn.pending[rid] = future
        message = {'type': 'request', 'requestId': rid, 'sourceClientId': conn.client_id or 'spark-session-relay',
                   'version': VERSIONS.get(method, 0), 'method': method, 'params': params,
                   'timeoutMs': int(timeout * 1000)}
        if target:
            message['targetClientId'] = target
        try:
            await self._write(conn, message)
            try:
                response = await asyncio.wait_for(future, timeout + self.reply_grace)
            except TimeoutError:
                raise IPCError(f'{method}: no reply within {timeout:g}s') from None
        finally:
            conn.pending.pop(rid, None)
            if future.done() and not future.cancelled():
                future.exception()       # mark retrieved: a failed write may leave it unawaited
        if response.get('resultType') != 'success':
            raise IPCErrorReply(str(response.get('error') or 'error'), method)
        if response.get('method') != method:
            raise IPCError(f'{method}: reply names another method')
        if target and response.get('handledByClientId') != target:
            raise IPCError(f'{method}: reply came from a different task owner')
        return response

    def _following(self, conn, thread_id, owner, following):
        return {'type': 'broadcast', 'sourceClientId': conn.client_id or 'spark-session-relay',
                'method': 'thread-stream-following-changed',
                'version': VERSIONS['thread-stream-following-changed'], 'targetClientIds': [owner],
                'params': {'hostId': 'local', 'conversationId': thread_id, 'following': following}}

    async def _write(self, conn, message):
        if conn.closed:
            raise IPCNotSent('Codex IPC connection is closed')
        payload = json.dumps(message).encode()
        if len(payload) > MAX_FRAME:
            raise IPCNotSent('IPC request too large')
        async with conn.write_lock:
            if conn.closed:                  # the writer before us may have failed it
                raise IPCNotSent('Codex IPC connection is closed')
            try:
                conn.writer.write(struct.pack('<I', len(payload)) + payload)
                # A Desktop that is alive but not reading must not hold the lock (and every caller) forever.
                await asyncio.wait_for(conn.writer.drain(), self.request_timeout)
            except TimeoutError:
                # Part of the frame may be out: an IPCError (uncertain), never IPCNotSent.
                self._fail(conn, IPCError('Codex IPC write stalled'))
                raise IPCError('Codex IPC write stalled (the Desktop is not reading)') from None
            except OSError as error:
                self._fail(conn, IPCError('Codex IPC write failed'))
                raise IPCError(f'Codex IPC write failed: {error.strerror or error}') from None

    # -- connection -------------------------------------------------------------
    async def _connected(self):
        if self._stopped:
            raise IPCNotSent('Codex IPC client stopped')
        if self.connected:
            return self._conn
        async with self._connect_lock:
            if not self.connected:
                self._conn = await self._open()
                if self.on_connect is not None:
                    try:
                        self.on_connect()
                    except Exception:
                        log.exception('on_connect callback failed')
            return self._conn

    async def _open(self):
        self._check_socket()
        try:
            reader, writer = await asyncio.wait_for(
                asyncio.open_unix_connection(str(self.socket_path)), CONNECT_TIMEOUT_S)
        except (ConnectionRefusedError, FileNotFoundError):
            raise IPCNotSent('Codex Desktop is not running', offline=True) from None
        except (OSError, TimeoutError) as error:
            raise IPCNotSent(f'cannot connect to Codex IPC: {error}') from None
        conn = _Connection(reader, writer)
        conn.task = asyncio.create_task(self._read_loop(conn))
        try:
            response = await self._exchange(conn, 'initialize', {'clientType': 'spark-session-relay'}, None, CONNECT_TIMEOUT_S)
            client_id = (response.get('result') or {}).get('clientId')
            if not isinstance(client_id, str) or not client_id:
                raise IPCError('initialize reply has no clientId')
        except IPCError as error:
            self._fail(conn, error)
            raise IPCNotSent(f'Codex IPC handshake failed: {error}') from None
        except BaseException:
            # Cancelled mid-handshake: nobody holds this connection, so close it (its reader then ends).
            self._fail(conn, IPCError('Codex IPC handshake aborted'))
            raise
        conn.client_id = client_id
        log.info('Codex IPC connected')
        return conn

    def _check_socket(self):
        try:
            info = self.socket_path.stat()
        except FileNotFoundError:
            raise IPCNotSent('Codex Desktop is not running (no IPC socket)', offline=True) from None
        except OSError as error:
            raise IPCNotSent(f'cannot inspect Codex IPC socket: {error.strerror}') from None
        if not stat.S_ISSOCK(info.st_mode):
            raise IPCNotSent('Codex IPC path is not a socket', offline=True)
        if info.st_uid != os.getuid():
            raise IPCNotSent('Codex IPC socket is owned by another user')
        if info.st_mode & 0o077:
            raise IPCNotSent('Codex IPC socket is accessible to other users')

    def _fail(self, conn, error):
        if conn.closed:
            return
        conn.closed = True
        for future in conn.pending.values():
            if not future.done():
                future.set_exception(error)
        for _, _, future in conn.snapshots:
            if not future.done():
                future.set_exception(error)
        transport = conn.writer.transport
        if transport.get_write_buffer_size():
            # close() would keep the socket open until a backlog the Desktop is not reading is
            # flushed, and could hand it a request (a start-turn) already reported as failed.
            transport.abort()
        else:
            conn.writer.close()

    # -- reader -----------------------------------------------------------------
    async def _read_loop(self, conn):
        error = IPCError('Codex Desktop disconnected')
        try:
            while True:
                await self._handle(conn, await self._read_frame(conn.reader))
        except IPCError as failure:
            error = failure
        except OSError:
            pass
        finally:
            if not conn.closed:
                log.info('Codex IPC connection lost: %s', error)
            self._fail(conn, error)

    @staticmethod
    async def _read_frame(reader):
        try:
            size = struct.unpack('<I', await reader.readexactly(4))[0]
            if not 0 < size <= MAX_FRAME:
                raise IPCError('invalid IPC frame size')
            value = json.loads(await reader.readexactly(size))
        except asyncio.IncompleteReadError:
            raise IPCError('Codex Desktop disconnected') from None
        except ValueError:
            raise IPCError('invalid IPC frame') from None
        if not isinstance(value, dict):
            raise IPCError('invalid IPC message')
        return value

    async def _handle(self, conn, message):
        kind = message.get('type')
        if kind == 'response':
            future = conn.pending.get(message.get('requestId'))
            if future is not None and not future.done():
                future.set_result(message)
        elif kind == 'client-discovery-request' and isinstance(message.get('requestId'), str):
            # The Desktop asks every client whether it can serve a request (e.g. ide-context).
            await self._write(conn, {'type': 'client-discovery-response', 'requestId': message['requestId'],
                                     'response': {'canHandle': False}})
        elif kind == 'broadcast':
            params = message.get('params') if isinstance(message.get('params'), dict) else {}
            if message.get('method') == 'thread-stream-following-changed':
                self._on_following(conn, message, params)
            elif message.get('method') == 'thread-stream-state-changed':
                self._on_state(conn, message, params)

    def _on_following(self, conn, message, params):
        thread_id, following = params.get('conversationId'), params.get('following')
        if not isinstance(thread_id, str) or not isinstance(following, bool):
            return
        if params.get('hostId', 'local') != 'local':
            return
        targets = message.get('targetClientIds')
        # client_id is unset only while initialize is in flight; the router only sends us our own broadcasts.
        if conn.client_id and isinstance(targets, list) and conn.client_id not in targets:
            return
        before = thread_id in conn.on_screen
        if following:
            conn.on_screen.add(thread_id)
        else:
            conn.on_screen.discard(thread_id)
        if before != following and self.on_screen_cb is not None:
            try:
                self.on_screen_cb(thread_id, following)
            except Exception:
                log.exception('on_screen callback failed')

    def _on_state(self, conn, message, params):
        change = params.get('change') if isinstance(params.get('change'), dict) else {}
        if change.get('type') != 'snapshot' or params.get('hostId') != 'local':
            return
        for thread_id, owner, future in conn.snapshots:
            if future.done() or params.get('conversationId') != thread_id \
                    or message.get('sourceClientId') != owner:
                continue
            version = message.get('version')
            state = change.get('conversationState')
            if version != SNAPSHOT_VERSION:
                self.protocol_warning = (f'Codex snapshot broadcast version {version}, expected '
                                         f'{SNAPSHOT_VERSION}: protocol mismatch suspected')
                log.warning(self.protocol_warning)
                future.set_exception(IPCError(self.protocol_warning))
            elif not isinstance(state, dict) or state.get('id') != thread_id:
                future.set_exception(IPCError('snapshot is for another task'))
            else:
                self.protocol_warning = None
                future.set_result(state)
