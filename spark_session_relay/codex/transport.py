"""Codex side of Spark Session Relay: discovery, readiness and delivery.

Task rows come from ~/.codex/state_5.sqlite opened read-only; only Desktop tasks
(source='vscode', not archived) are partners. Use CodexIPCClient when the legacy
Desktop socket is listening. If it is offline, use the bundled Codex queue. A start-turn whose reply was lost is never re-sent: it is
'uncertain', and the sender is told to ask its partner.

Listing tasks (find, the board) uses owner discovery only. Only readiness() and deliver()
follow a task to take a snapshot: every follow and unfollow restarts the Codex window's 3 h
unload timer for that task, so the relay does it only for a task that has a message waiting.
"""
import asyncio
import difflib
import json
import logging
import os
import re
import sqlite3
import tempfile
from contextlib import closing
from pathlib import Path

from spark_session_relay.codex.ipc import NO_CLIENT_FOUND, CodexIPCClient, IPCError, IPCErrorReply, IPCNotSent, is_busy_error
from spark_session_relay.codex.queue import NativeQueue
from spark_session_relay.config import CODEX_REQUEST_TIMEOUT_S, CODEX_START_TURN_TIMEOUT_S, Paths
from spark_session_relay.model import CodexTask, Delivery, Message, MsgState, Readiness, Side

log = logging.getLogger(__name__)

TASKS_SCAN_MAX = 200
FULL_ACCESS = ('disabled', 'danger-full-access')
MISMATCH = 'protocol mismatch suspected'
UPDATED_WARNING = 'Codex updated — next delivery re-verifies'
# The title is the sidebar name (`name`: the user's rename or Codex's own generated name); `title` holds the
# first message, so never use it as a label, including on older databases without a name column.
_COLUMNS = ("id, coalesce(nullif(name, ''), 'Untitled task'), cwd, updated_at, source, sandbox_policy, approval_mode, "
            "rollout_path, archived")
_NO_NAME_COLUMNS = "id, 'Untitled task', cwd, updated_at, source, sandbox_policy, approval_mode, rollout_path, archived"
_READINESS = {'idle': Readiness.IDLE, 'active': Readiness.BUSY}
_NOT_SENT = {Readiness.BUSY: 'the task is busy; nothing was sent',
             Readiness.CLOSED: 'the task is not open in Codex; nothing was sent',
             Readiness.UNKNOWN: 'Codex did not answer; nothing was sent'}


def sandbox_class(policy) -> str:
    """'full' for an unsandboxed task, 'restricted' for any sandbox, 'unknown' if unreadable."""
    try:
        value = json.loads(policy)
    except (TypeError, ValueError):
        return 'unknown'
    kind = value.get('type') if isinstance(value, dict) else None
    if not isinstance(kind, str):
        return 'unknown'
    return 'full' if kind in FULL_ACCESS else 'restricted'


def matches(query: str, thread_id: str, *fields: str) -> bool:
    """An id prefix (8+ chars), or every query word in the fields, allowing small typos."""
    wanted = query.strip().lower()
    if len(wanted) >= 8 and thread_id.lower().startswith(wanted):
        return True
    haystack = ' '.join(f for f in fields if f).lower()
    words = re.findall(r'[^\W_]+', haystack)
    tokens = re.findall(r'[^\W_]+', wanted)
    if not tokens:
        return wanted in haystack
    for token in tokens:
        if token in haystack:
            continue
        if len(token) >= 4 and difflib.get_close_matches(token, words, n=1, cutoff=0.75):
            continue
        return False
    return True


class CodexTransport:
    """spark_session_relay.transports.Transport for Codex Desktop tasks."""
    side = Side.CODEX
    on_receipt = None                    # Codex sends no late receipts; never called

    def __init__(self, paths: Paths, client: CodexIPCClient | None = None):
        self.paths = paths
        self.client = client or CodexIPCClient(paths.codex_ipc_socket)
        self.client.on_connect = self._on_connect
        self.queue = NativeQueue(paths)
        self.discovery_timeout = CODEX_REQUEST_TIMEOUT_S
        self.start_turn_timeout = CODEX_START_TURN_TIMEOUT_S
        self._installed = None
        self._queue_stamp = None
        self._probe_lock = asyncio.Lock()
        self._mismatch = None
        self._seen = {}                  # thread id -> {'title', 'cwd'}

    async def start(self) -> None:
        await self.client.start()
        await self._refresh_queue()

    @property
    def queue_only(self):
        return not self.client.connected and self.queue.supported

    async def _refresh_queue(self):
        async with self._probe_lock:
            try:
                stat = self.paths.codex_exe.stat()
                stamp = (stat.st_ino, stat.st_mtime_ns, stat.st_size)
            except OSError:
                stamp = ()
            if stamp != self._queue_stamp:
                self.queue.supported = False
                await self.queue.start()
                self._queue_stamp = stamp

    async def stop(self) -> None:
        await self.client.stop()

    # -- task rows (read-only sqlite) ------------------------------------------
    def task_row(self, thread_id: str) -> dict | None:
        """The task's row, or None when it is missing or the task list cannot be read."""
        rows = self._query(f'SELECT {_COLUMNS} FROM threads WHERE id = ?', (thread_id,))
        return rows[0] if rows else None

    def gone_for_good(self, thread_id: str) -> bool:
        """True only when the task list was read and the task is archived or no longer in it.
        A list that cannot be read (missing, locked, changed) proves nothing: no pair ends on a guess."""
        try:
            rows = self._read(f'SELECT {_COLUMNS} FROM threads WHERE id = ?', (thread_id,))
        except (OSError, sqlite3.Error):
            return False
        return not rows or rows[0]['archived']

    def _query(self, sql, args):
        try:
            return self._read(sql, args)
        except FileNotFoundError:
            return []
        except (OSError, sqlite3.Error) as error:
            log.warning('cannot read the Codex task list: %s', error)
            return []

    def _read(self, sql, args):
        db = self.paths.codex_state_db
        if not db.is_file():
            raise FileNotFoundError('no Codex task list')
        with closing(sqlite3.connect(db.as_uri() + '?mode=ro', uri=True, timeout=2)) as conn:
            try:
                return [self._row(r) for r in conn.execute(sql, args)]
            except sqlite3.OperationalError as error:
                if 'no such column: name' not in str(error):
                    raise
                return [self._row(r) for r in conn.execute(sql.replace(_COLUMNS, _NO_NAME_COLUMNS), args)]

    @staticmethod
    def _row(r):
        thread_id, title, cwd, updated_at, source, policy, approval, rollout, archived = r
        return {'id': thread_id, 'title': title or '', 'cwd': cwd or '', 'updated_at': updated_at or 0,
                'source': source or '', 'sandbox': sandbox_class(policy), 'approval': approval or '',
                'rollout_path': rollout or '', 'archived': bool(archived)}

    # -- discovery ---------------------------------------------------------------
    async def tasks(self, query: str | None = None, include_closed: bool = False) -> list[CodexTask]:
        """Desktop tasks, newest first. `held` comes from owner discovery, so nothing is followed; the
        status is 'closed' for a task the window does not hold and 'unknown' otherwise.
        The native queue can accept messages for saved tasks when owner discovery is offline."""
        await self._refresh_queue()
        rows = await asyncio.to_thread(
            self._query, f'SELECT {_COLUMNS} FROM threads WHERE source = ? AND archived = 0 '
                         'ORDER BY updated_at DESC', ('vscode',))
        if query:
            rows = [r for r in rows if matches(query, r['id'], r['title'], r['cwd'])]
        rows = rows[:TASKS_SCAN_MAX]
        held = await self._held_all(rows)
        tasks = [self._task(row, held.get(row['id'])) for row in rows]
        return [task for task in tasks if include_closed or task.held is not False or task.queueable]

    async def task(self, thread_id: str) -> CodexTask | None:
        row = await asyncio.to_thread(self.task_row, thread_id)
        if row is None or row['source'] != 'vscode' or row['archived']:
            return None
        return self._task(row, (await self._held_all([row])).get(thread_id))

    async def _held_all(self, rows) -> dict:
        """Owner discovery for every row, all within discovery_timeout (a row that took longer is absent)."""
        if not rows:
            return {}
        jobs = {asyncio.create_task(self._held(row['id'])): row['id'] for row in rows}
        done, pending = await asyncio.wait(jobs, timeout=self.discovery_timeout)
        for job in pending:
            job.cancel()
        await asyncio.gather(*pending, return_exceptions=True)
        return {jobs[job]: job.result() for job in done}

    async def _held(self, thread_id: str) -> bool | Readiness | None:
        """Whether the window holds the task. If discovery is offline, report native queue availability."""
        try:
            owner = await self.client.owner(thread_id)
        except IPCNotSent as error:
            if not error.offline:
                return None
            return Readiness.NATIVE_QUEUE if self.queue.supported else False
        except IPCError:
            return None
        return owner is not None

    def _task(self, row, held):
        self._seen.setdefault(row['id'], {'title': row['title'], 'cwd': row['cwd']})
        queueable = held is Readiness.NATIVE_QUEUE and row['sandbox'] == 'full'
        if held is Readiness.NATIVE_QUEUE:
            held = False
        return CodexTask(thread_id=row['id'], title=row['title'], cwd=row['cwd'], updated_at=row['updated_at'],
                         held=held, status='closed' if held is False else 'unknown',
                         on_screen=row['id'] in self.client.on_screen(), sandbox=row['sandbox'],
                         approval=row['approval'], queueable=queueable)

    def describe(self, thread_id: str) -> dict | None:
        if thread_id not in self._seen:
            row = self.task_row(thread_id)
            if row is None:
                return None
            self._seen[thread_id] = {'title': row['title'], 'cwd': row['cwd']}
        return dict(self._seen[thread_id])

    def _remember(self, thread_id, state):
        seen = self._seen.setdefault(thread_id, {'title': '', 'cwd': ''})
        for key in ('title', 'cwd'):
            if isinstance(state.get(key), str) and state[key]:
                seen[key] = state[key]

    # -- readiness and delivery ------------------------------------------------
    async def _check(self, thread_id):
        """(readiness, owner) from a fresh owner discovery and snapshot."""
        try:
            owner = await self.client.owner(thread_id)
        except IPCNotSent as error:
            if not error.offline:
                return Readiness.UNKNOWN, None
            await self._refresh_queue()
            return (Readiness.NATIVE_QUEUE if self.queue.supported else Readiness.CLOSED), None
        except IPCError:
            return Readiness.UNKNOWN, None
        if owner is None:
            return Readiness.CLOSED, None
        try:
            state = await self.client.snapshot(thread_id, owner)
        except IPCError:
            return Readiness.UNKNOWN, owner
        self._remember(thread_id, state)
        runtime = state.get('threadRuntimeStatus')
        status = runtime.get('type') if isinstance(runtime, dict) else None
        return _READINESS.get(status, Readiness.UNKNOWN), owner

    async def readiness(self, thread_id: str) -> Readiness:
        return (await self._check(thread_id))[0]

    async def deliver(self, thread_id: str, msg: Message, text: str) -> Delivery:
        row = await asyncio.to_thread(self.task_row, thread_id)
        if not row or row['source'] != 'vscode' or row['archived'] or row['sandbox'] != 'full':
            return Delivery(MsgState.FAILED, 'the task is no longer an eligible Codex Desktop task')
        readiness, owner = await self._check(thread_id)          # fresh idle check, same connection
        if readiness is Readiness.NATIVE_QUEUE:
            delivery = await self.queue.deliver(thread_id, msg, text)
            if delivery.state is MsgState.DELIVERED:
                self.record_verified()
            return delivery
        # Busy or closed waits. An unreadable status does not (fail-open), but a start-turn
        # needs the task's owner, so a Codex that did not even answer owner discovery waits too.
        if readiness in (Readiness.BUSY, Readiness.CLOSED) or owner is None:
            return Delivery(MsgState.FAILED, _NOT_SENT[readiness], requeue=True)
        try:
            result = await self.client.start_turn(thread_id, owner, text, timeout=self.start_turn_timeout)
        except IPCErrorReply as error:
            return self._refused(thread_id, error)
        except IPCNotSent:
            return Delivery(MsgState.FAILED, 'Codex is not reachable; nothing was sent', requeue=True)
        except (IPCError, TimeoutError):
            log.warning('Codex task %s: no start-turn reply after the write; outcome uncertain', thread_id)
            return Delivery(MsgState.UNCERTAIN, 'Codex did not acknowledge the turn')
        self._mismatch = None
        self.record_verified()
        return Delivery(MsgState.DELIVERED, '', info={'turn_id': result.get('turn_id')})

    def _refused(self, thread_id, error):
        """An error reply: the Desktop did nothing."""
        if is_busy_error(error.error):
            return Delivery(MsgState.FAILED, 'the task became busy; nothing was sent', requeue=True)
        if error.error == NO_CLIENT_FOUND:
            # The owner answered discovery a moment ago, so this is a version or protocol drift.
            self._mismatch = (f'Codex protocol mismatch suspected (Codex {self._installed or "version unknown"}): '
                              'deliveries to Codex fail until Spark Session Relay is re-verified')
            log.warning('Codex task %s: start-turn found no client right after owner discovery: %s',
                        thread_id, MISMATCH)
            return Delivery(MsgState.FAILED, MISMATCH)
        return Delivery(MsgState.FAILED, f'Codex refused the turn: {_short(error.error)}')

    # -- version guard -------------------------------------------------------------
    def _on_connect(self):
        self._installed = self._read_installed()

    def _current_installed(self):
        self._installed = self._read_installed()
        return self._installed

    def _read_installed(self):
        try:
            value = json.loads(self.paths.chatgpt_metadata.read_text())
        except (OSError, ValueError):
            return None
        version = value.get('version') if isinstance(value, dict) else None
        return version if isinstance(version, str) and version else None

    def _read_meta(self):
        try:
            value = json.loads(self.paths.meta_file.read_text())
        except (OSError, ValueError):
            return {}
        return value if isinstance(value, dict) else {}

    def version_status(self) -> dict:
        installed = self._current_installed()
        last = self._read_meta().get('codex_verified_version')
        last = last if isinstance(last, str) else None
        warning = self._mismatch or self.client.protocol_warning
        if warning is None and installed and last and installed != last:
            warning = UPDATED_WARNING
        return {'installed': installed, 'last_verified': last, 'warning': warning,
                'reachable': self.client.connected or self.queue.supported}

    def record_verified(self) -> None:
        installed = self._current_installed()
        if not installed:
            return
        meta = self._read_meta()
        if meta.get('codex_verified_version') == installed:
            return
        meta['codex_verified_version'] = installed
        try:
            _atomic_json_write(self.paths.meta_file, meta)
        except OSError as error:
            log.warning('cannot record the verified Codex version: %s', error)


def _short(text, limit=120):
    clean = ' '.join(''.join(ch if ch.isprintable() else ' ' for ch in str(text)).split())
    return clean if len(clean) <= limit else clean[:limit - 1] + '…'


def _atomic_json_write(path, value):
    """tmp file (0600) + fsync + os.replace + directory fsync."""
    path = Path(path)
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=path.parent, prefix=f'.{path.name}.')
    try:
        with os.fdopen(fd, 'w') as f:
            json.dump(value, f)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, path)
    except BaseException:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise
    dir_fd = os.open(path.parent, os.O_DIRECTORY)
    try:
        os.fsync(dir_fd)
    finally:
        os.close(dir_fd)
