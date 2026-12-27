"""Shared hermetic test builders for Spark Agent Relay v3 (fake /proc, Claude, Codex trees).

Everything is created under a Paths.for_test(tmp) tree. Later tasks may APPEND
helpers; never change the signatures below.
"""
from contextlib import closing
import json
import os
import socket
import sqlite3
import uuid
from pathlib import Path

from spark_agent_relay.config import Paths


def test_paths(tmp):
    """Paths.for_test plus the directories every test expects to exist."""
    paths = Paths.for_test(tmp)
    for d in (paths.home, paths.runtime_dir, paths.state_dir, paths.proc_root):
        d.mkdir(parents=True, exist_ok=True)
    paths.cc_socks_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
    os.chmod(paths.cc_socks_dir, 0o700)
    return paths


def make_file(path, content=''):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content)
    return path


def write_proc(paths, pid, *, ppid, start='1000', exe=None, cmdline=(), environ=None, comm='x'):
    """Fake /proc/<pid>/{stat,exe,cmdline,environ}. stat field 22 (starttime) = start."""
    d = paths.proc_root / str(pid)
    d.mkdir(parents=True, exist_ok=True)
    fields = ['S', str(ppid)] + ['0'] * 17 + [str(start)] + ['0'] * 10
    (d / 'stat').write_text(f'{pid} ({comm}) ' + ' '.join(fields) + '\n')
    link = d / 'exe'
    if link.is_symlink() or link.exists():
        link.unlink()
    if exe is not None:
        os.symlink(str(exe), link)
    (d / 'cmdline').write_bytes(b'\0'.join(a.encode() for a in cmdline) + (b'\0' if cmdline else b''))
    env = environ or {}
    (d / 'environ').write_bytes(b''.join(f'{k}={v}'.encode() + b'\0' for k, v in env.items()))
    return d


def remove_proc(paths, pid):
    d = paths.proc_root / str(pid)
    if d.exists():
        for f in d.iterdir():
            f.unlink()
        d.rmdir()


def make_engine_exe(paths, version='2.1.288', hash_='65cc3a14ea00'):
    return make_file(paths.claude_engine_root / version / hash_ / 'claude')


def bind_socket(path):
    """A real listening AF_UNIX socket at path (mode 0600, parent 0700). Caller closes it."""
    path = Path(path)
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    os.chmod(path.parent, 0o700)
    if path.exists():
        path.unlink()
    s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    s.bind(str(path))
    os.chmod(path, 0o600)
    s.listen(8)
    return s


def add_claude_session(paths, *, pid, host_id=None, session_id=None, title='Claude task',
                       cwd='/work/app', status='idle', start='5000', desktop_pid=100,
                       version='2.1.288', listen=True, entrypoint='claude-desktop',
                       permission_mode='bypassPermissions', cmdline_extra=()):
    """A complete live Claude Desktop session: proc entries, registry, metadata, socket.

    Returns dict(record=..., host_id=..., session_id=..., socket=<socket or None>, engine_exe=...).
    """
    host_id = host_id or f'local_{uuid.uuid4()}'
    session_id = session_id or str(uuid.uuid4())
    make_file(paths.claude_desktop_exe)
    write_proc(paths, desktop_pid, ppid=1, start='10', exe=paths.claude_desktop_exe,
               cmdline=[str(paths.claude_desktop_exe)], comm='claude-desktop')
    engine = make_engine_exe(paths, version)
    write_proc(paths, pid, ppid=desktop_pid, start=start, exe=engine,
               cmdline=[str(engine), '--setting-sources=user,project,local', *cmdline_extra], comm='claude')
    sock_path = paths.cc_socks_dir / f'{pid}.sock'
    sock = bind_socket(sock_path) if listen else None
    record = {'pid': pid, 'sessionId': session_id, 'hostSessionId': host_id, 'cwd': cwd,
              'entrypoint': entrypoint, 'procStart': str(start), 'messagingSocketPath': str(sock_path),
              'status': status, 'version': version, 'peerProtocol': 1, 'kind': 'interactive', 'name': title}
    make_file(paths.claude_sessions_dir / f'{pid}.json', json.dumps(record))
    meta = {'sessionId': host_id, 'cliSessionId': session_id, 'title': title, 'cwd': cwd,
            'lastActivityAt': 1760000000000, 'isArchived': False, 'permissionMode': permission_mode}
    make_file(paths.claude_metadata_dir / 'acct' / 'org' / f'{host_id}.json', json.dumps(meta))
    return {'record': record, 'host_id': host_id, 'session_id': session_id, 'socket': sock,
            'engine_exe': engine, 'socket_path': sock_path}


def set_claude_status(paths, pid, status):
    p = paths.claude_sessions_dir / f'{pid}.json'
    record = json.loads(p.read_text())
    record['status'] = status
    p.write_text(json.dumps(record))


def add_saved_claude_session(paths, *, host_id=None, session_id=None, title='Old', cwd='/work/old',
                             archived=False):
    host_id = host_id or f'local_{uuid.uuid4()}'
    session_id = session_id or str(uuid.uuid4())
    meta = {'sessionId': host_id, 'cliSessionId': session_id, 'title': title, 'cwd': cwd,
            'lastActivityAt': 1750000000000, 'isArchived': archived, 'permissionMode': 'bypassPermissions'}
    make_file(paths.claude_metadata_dir / 'acct' / 'org' / f'{host_id}.json', json.dumps(meta))
    return {'host_id': host_id, 'session_id': session_id}


def transcript_file(paths, session_id, slug='-work-app'):
    path = paths.claude_projects_dir / slug / f'{session_id}.jsonl'
    path.parent.mkdir(parents=True, exist_ok=True)
    path.touch()
    return path


def append_transcript_row(paths, session_id, row, slug='-work-app'):
    path = transcript_file(paths, session_id, slug)
    with open(path, 'a') as f:
        f.write(json.dumps(row) + '\n')
    return path


def codex_row(thread_id=None, *, title='Codex task', cwd='/work/app', source='vscode',
              sandbox='disabled', approval='never', archived=0, updated_at=1760000000, rollout_path='',
              name=...):
    # Codex Desktop keeps the sidebar name (the user's rename, or its own generated name) in `name`;
    # `title` holds the first message. Seen live 2026-10-14 (ChatGPT 26.930.61225).
    policy = {'type': sandbox} if sandbox in ('disabled', 'danger-full-access') else \
        {'type': 'managed', 'network': 'restricted'}
    return {'id': thread_id or str(uuid.uuid4()), 'title': title, 'cwd': cwd, 'source': source,
            'sandbox_policy': json.dumps(policy), 'approval_mode': approval, 'archived': archived,
            'updated_at': updated_at, 'rollout_path': rollout_path, 'name': title if name is ... else name}


def make_codex_db(paths, rows):
    paths.codex_state_db.parent.mkdir(parents=True, exist_ok=True)
    with closing(sqlite3.connect(paths.codex_state_db)) as db, db:
        db.execute('CREATE TABLE IF NOT EXISTS threads (id TEXT PRIMARY KEY, rollout_path TEXT, '
                   'created_at INTEGER, updated_at INTEGER, source TEXT, cwd TEXT, title TEXT, '
                   'sandbox_policy TEXT, approval_mode TEXT, archived INTEGER, name TEXT)')
        for r in rows:
            db.execute('INSERT OR REPLACE INTO threads (id, rollout_path, created_at, updated_at, source, cwd, '
                       'title, sandbox_policy, approval_mode, archived, name) VALUES (?,?,?,?,?,?,?,?,?,?,?)',
                       (r['id'], r['rollout_path'], r['updated_at'], r['updated_at'], r['source'], r['cwd'],
                        r['title'], r['sandbox_policy'], r['approval_mode'], r['archived'], r.get('name')))
    return paths.codex_state_db


def add_codex_process_tree(paths, *, chatgpt_pid=4500, app_server_pid=4600, shell_pid=4700,
                           thread_id=None, extra_env=None):
    """ChatGPT -> codex app-server -> bash (with CODEX_THREAD_ID). Returns the shell pid."""
    make_file(paths.chatgpt_exe)
    make_file(paths.codex_exe)
    write_proc(paths, chatgpt_pid, ppid=1, start='20', exe=paths.chatgpt_exe, cmdline=[str(paths.chatgpt_exe)])
    write_proc(paths, app_server_pid, ppid=chatgpt_pid, start='30', exe=paths.codex_exe,
               cmdline=[str(paths.codex_exe), '-c', 'features.code_mode_host=true', 'app-server'])
    env = {'HOME': str(paths.home)}
    if thread_id:
        env['CODEX_THREAD_ID'] = thread_id
    env.update(extra_env or {})
    write_proc(paths, shell_pid, ppid=app_server_pid, start='40', exe='/usr/bin/bash',
               cmdline=['/bin/bash', '-lc', 'spark-agent-relay send'], environ=env)
    return shell_pid


# ---- Claude discovery helpers (appended by Task 6) ---------------------------
def set_proc_cmdline(paths, pid, cmdline):
    """Rewrite only /proc/<pid>/cmdline of an existing fake process."""
    p = paths.proc_root / str(pid) / 'cmdline'
    p.write_bytes(b'\0'.join(a.encode() for a in cmdline) + (b'\0' if cmdline else b''))
    return p


def edit_json(path, **changes):
    """Update keys of a JSON object file in place (a value of None deletes the key)."""
    path = Path(path)
    data = json.loads(path.read_text())
    for k, v in changes.items():
        if v is None:
            data.pop(k, None)
        else:
            data[k] = v
    path.write_text(json.dumps(data))
    return data


def claude_metadata_path(paths, host_id):
    """Where add_claude_session/add_saved_claude_session put a session's Desktop metadata."""
    return paths.claude_metadata_dir / 'acct' / 'org' / f'{host_id}.json'


# ---- Codex Desktop IPC fake (appended by Task 7) ----------------------------
import asyncio
import struct

CODEX_OWNER_ID = '0000aa05-0000-4000-8000-000000000005'
# conversationState keys of a v11 'thread-stream-state-changed' snapshot (spike S4, ChatGPT 26.930.61225).
CODEX_SNAPSHOT_KEYS = (
    'agentNickname', 'boundedCloudHistory', 'canonicalVoiceHistory', 'codexAppEnabledToolNames', 'createdAt',
    'currentPermissions', 'cwd', 'daybreakEnabled', 'environmentSelectionEvidence', 'environments',
    'forkedFromId', 'gitInfo', 'hasUnreadTurn', 'historyMode', 'hostId', 'id', 'latestCollaborationMode',
    'latestModel', 'latestReasoningEffort', 'latestThreadSettings', 'latestTokenUsageInfo',
    'latestTurnStartMessageId', 'mode', 'modelProvider', 'originator', 'paginatedHistory', 'parentThreadId',
    'previousTurnModel', 'projectlessOutputDirectory', 'recencyAt', 'requests', 'resumeState', 'rolloutPath',
    'sessionId', 'shellEnvironmentPolicy', 'source', 'threadGoal', 'threadGoalResumeConfirmation',
    'threadRuntimeStatus', 'threadSource', 'threadStartKind', 'title', 'turnHistory', 'turns',
    'turnsPagination', 'unreadMessageCount', 'updatedAt', 'workspaceBrowserRoot', 'workspaceKind')


def codex_conversation_state(thread_id, *, status='idle', title='Codex task', cwd='/work/app', rollout_path=''):
    """A conversationState with every v11 key; only the fields the relay reads carry values."""
    state = {key: None for key in CODEX_SNAPSHOT_KEYS}
    state.update(id=thread_id, title=title, cwd=cwd, hostId='local', source='vscode', turns=[], requests=[],
                 rolloutPath=rollout_path, threadRuntimeStatus={'type': status})
    return state


def write_chatgpt_metadata(paths, version):
    return make_file(paths.chatgpt_metadata, json.dumps({'version': version}))


def codex_rollout(paths, thread_id, lines=()):
    """A rollout JSONL file under ~/.codex/sessions; `lines` are JSON values appended to it."""
    path = paths.codex_home / 'sessions' / '2026' / '10' / '10' / f'rollout-2026-10-10T00-00-00-{thread_id}.jsonl'
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, 'a') as f:
        for line in lines:
            f.write(json.dumps(line) + '\n')
    return path


class FakeCodexDesktop:
    """Fake Codex Desktop IPC router + window: asyncio unix server, 4-byte LE length + JSON.

    Replies copy the shapes seen live in spike S4 (initialize, owner discovery owned /
    'no-client-found', v11 snapshot broadcast) and, for start-turn, the shape read from
    app code: {method, result: {result: {turn: {id}}}}. Re-pin start-turn after gate G1.

    Knobs (set before or during a test):
      owner_mode    'ok' | 'hang' | 'disconnect' | 'error' | 'garbage' (zero-length frame)
      snapshot_mode 'ok' | 'none' (never answers) | 'version' (v12) | 'mismatch' (wrong state id)
      start_turn    'ok' | 'busy' | 'no-client-found' | 'error' | 'hang' | 'disconnect' |
                    'wrong-owner' | 'empty'.  'hang' and 'disconnect' model a LOST ACK: the
                    turn starts (recorded, rollout appended) but no reply arrives.
    """
    OWNER = CODEX_OWNER_ID

    def __init__(self, path, *, owned=(), status=None, titles=None, on_screen=(), rollouts=None):
        self.path = Path(path)
        self.owned = set(owned)
        self.status = dict(status or {})          # thread id -> threadRuntimeStatus.type (default 'idle')
        self.titles = dict(titles or {})
        self.on_screen = list(on_screen)          # announced following:true to every new client
        self.rollouts = dict(rollouts or {})      # thread id -> rollout Path (snapshot rolloutPath; turns append)
        self.owner_mode = 'ok'
        self.owner_delay = {}                     # thread id -> seconds before answering owner discovery
        self.snapshot_mode = 'ok'
        self.start_turn = 'ok'
        self.busy_error = 'thread-busy'           # guard only: real Codex accepted while busy (gate G1(c))
        self.discovery_requests = 1               # ide-context client-discovery requests after initialize
        self.received = []                        # every frame any client sent
        self.turns = []                           # (thread id, text) of started turns
        self.connections = 0
        self.inflight = 0
        self.max_inflight = 0
        self._server = None
        self._clients = {}                        # writer -> client id
        self._locks = {}                          # writer -> write lock
        self._tasks = set()

    async def start(self):
        self.path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        self._server = await asyncio.start_unix_server(self._serve, path=str(self.path))
        os.chmod(self.path, 0o600)

    async def stop(self):
        await self.drop_clients()
        for task in list(self._tasks):
            task.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()
            self._server = None

    async def drop_clients(self):
        """Close every client connection (Desktop restart / crash)."""
        for writer in list(self._clients):
            writer.close()
        await asyncio.sleep(0.01)

    async def announce(self, thread_id, following, target=None):
        """Broadcast thread-stream-following-changed to every client (what the window shows)."""
        for writer, client_id in list(self._clients.items()):
            await self._send(writer, self._following(thread_id, following, target or client_id))

    def sent(self, method):
        return [m for m in self.received if m.get('method') == method]

    def following_flags(self, thread_id):
        return [m['params']['following'] for m in self.sent('thread-stream-following-changed')
                if m['params'].get('conversationId') == thread_id]

    # -- wire -------------------------------------------------------------
    async def _send(self, writer, message):
        payload = json.dumps(message).encode()
        header = struct.pack('<I', len(payload))
        async with self._locks.setdefault(writer, asyncio.Lock()):   # replies come from several tasks
            writer.write(header[:2])              # the header may arrive split from the payload
            await writer.drain()
            await asyncio.sleep(0)
            writer.write(header[2:] + payload)
            await writer.drain()

    async def _serve(self, reader, writer):
        self.connections += 1
        client_id = f'client-{self.connections}'
        self._clients[writer] = client_id
        try:
            while True:
                size = struct.unpack('<I', await reader.readexactly(4))[0]
                message = json.loads(await reader.readexactly(size))
                self.received.append(message)
                kind = message.get('type')
                if kind == 'request':
                    task = asyncio.create_task(self._request(message, writer, client_id))
                    self._tasks.add(task)
                    task.add_done_callback(self._tasks.discard)
                elif kind == 'broadcast':
                    await self._broadcast(message, writer, client_id)
        except (asyncio.IncompleteReadError, ConnectionError):
            pass
        finally:
            self._clients.pop(writer, None)
            self._locks.pop(writer, None)
            writer.close()

    def _following(self, thread_id, following, target):
        return {'type': 'broadcast', 'method': 'thread-stream-following-changed', 'version': 1,
                'sourceClientId': self.OWNER, 'targetClientIds': [target],
                'params': {'conversationId': thread_id, 'hostId': 'local', 'following': following}}

    def _state_changed(self, thread_id, change, target, version=11):
        return {'type': 'broadcast', 'method': 'thread-stream-state-changed', 'version': version,
                'sourceClientId': self.OWNER, 'targetClientIds': [target],
                'params': {'conversationId': thread_id, 'hostId': 'local', 'change': change}}

    async def _request(self, message, writer, client_id):
        method = message.get('method')
        reply = {'type': 'response', 'requestId': message.get('requestId')}
        try:
            if method == 'initialize':
                await self._send(writer, {**reply, 'resultType': 'success', 'method': method,
                                          'handledByClientId': client_id, 'result': {'clientId': client_id}})
                for thread_id in self.on_screen:
                    await self._send(writer, self._following(thread_id, True, client_id))
                for _ in range(self.discovery_requests):
                    rid = str(uuid.uuid4())
                    await self._send(writer, {'type': 'client-discovery-request', 'requestId': rid, 'request': {
                        'type': 'request', 'requestId': rid, 'sourceClientId': self.OWNER, 'version': 0,
                        'method': 'ide-context', 'timeoutMs': 5000}})
            elif method == 'thread-owner-discovery':
                await self._owner(message, writer, reply)
            elif method == 'thread-follower-start-turn':
                await self._start_turn(message, writer, reply)
            else:
                await self._send(writer, {**reply, 'resultType': 'error', 'error': 'no-handler-for-method'})
        except ConnectionError:
            pass

    async def _owner(self, message, writer, reply):
        thread_id = (message.get('params') or {}).get('conversationId')
        self.inflight += 1
        self.max_inflight = max(self.max_inflight, self.inflight)
        try:
            await asyncio.sleep(self.owner_delay.get(thread_id, 0))
        finally:
            self.inflight -= 1
        mode = self.owner_mode
        if mode == 'hang':
            return
        if mode == 'disconnect':
            writer.close()
        elif mode == 'garbage':
            writer.write(struct.pack('<I', 0))
            await writer.drain()
        elif mode == 'error':
            await self._send(writer, {**reply, 'resultType': 'error', 'error': 'internal-error'})
        elif message.get('version') != 1 or thread_id not in self.owned:
            await self._send(writer, {**reply, 'resultType': 'error', 'error': 'no-client-found'})
        else:
            await self._send(writer, {**reply, 'resultType': 'success', 'method': 'thread-owner-discovery',
                                      'handledByClientId': self.OWNER,
                                      'result': {'supportsUntrustedAppInput': True}})

    async def _start_turn(self, message, writer, reply):
        params = message.get('params') or {}
        thread_id = params.get('conversationId')
        mode = self.start_turn
        if message.get('targetClientId') != self.OWNER or message.get('version') != 2 \
                or thread_id not in self.owned:
            mode = 'no-client-found'
        errors = {'busy': self.busy_error, 'no-client-found': 'no-client-found', 'error': 'invalid-request'}
        if mode in errors:
            await self._send(writer, {**reply, 'resultType': 'error', 'error': errors[mode]})
            return
        text = params['turnStart']['request']['input'][0]['text']
        self.turns.append((thread_id, text))
        self.status[thread_id] = 'active'
        if thread_id in self.rollouts:
            with open(self.rollouts[thread_id], 'a') as f:
                f.write(json.dumps({'type': 'response_item', 'payload': {
                    'type': 'message', 'role': 'user', 'content': [{'type': 'input_text', 'text': text}]}}) + '\n')
        if mode == 'hang':
            return
        if mode == 'disconnect':
            writer.close()
            return
        result = {'result': None} if mode == 'empty' else {'result': {'turn': {'id': f'turn-{len(self.turns)}'}}}
        await self._send(writer, {**reply, 'resultType': 'success', 'method': 'thread-follower-start-turn',
                                  'handledByClientId': 'someone-else' if mode == 'wrong-owner' else self.OWNER,
                                  'result': result})

    async def _broadcast(self, message, writer, client_id):
        params = message.get('params') or {}
        thread_id = params.get('conversationId')
        if message.get('method') != 'thread-stream-following-changed' or params.get('following') is not True:
            return
        if message.get('targetClientIds') != [self.OWNER] or thread_id not in self.owned:
            return
        mode = self.snapshot_mode
        if mode == 'none':
            return
        # Noise the client must ignore: a patch for this thread, a snapshot for another one.
        await self._send(writer, self._state_changed(thread_id, {'type': 'patches', 'revision': 2,
                                                                  'patches': []}, client_id))
        await self._send(writer, self._state_changed('other-thread', {
            'type': 'snapshot', 'revision': 1,
            'conversationState': codex_conversation_state('other-thread')}, client_id))
        state = codex_conversation_state('not-' + thread_id if mode == 'mismatch' else thread_id,
                                         status=self.status.get(thread_id, 'idle'),
                                         title=self.titles.get(thread_id, 'Codex task'),
                                         rollout_path=str(self.rollouts.get(thread_id, '')))
        await self._send(writer, self._state_changed(thread_id, {
            'type': 'snapshot', 'revision': 1, 'conversationState': state}, client_id,
            version=12 if mode == 'version' else 11))


# ---- dispatcher test doubles (appended by Task 13) ---------------------------
import asyncio
import hashlib

from spark_agent_relay.model import Delivery, Endpoint, Message, MsgState, Pair, Readiness, Side
from spark_agent_relay.transports import journal_target


class FakeClock:
    """Virtual time for one test: call it for the time; sleep(s) moves time on by s and yields once."""

    def __init__(self, t=1000.0):
        self.t = t
        self.slept = []

    def __call__(self):
        return self.t

    async def sleep(self, seconds):
        self.slept.append(seconds)
        self.t += max(0.0, seconds)
        await asyncio.sleep(0)


def new_pair(pair_id=None, *, initiator=Side.CLAUDE, claude_id='local_c1', codex_id='thread-1', created_at=1000.0):
    """An unsaved Pair (pass it to Store.create_pair)."""
    return Pair(id=pair_id or str(uuid.uuid4()), created_at=created_at, initiator=initiator,
                claude=Endpoint(Side.CLAUDE, claude_id, 'Claude task', '/home/demo/work/app'),
                codex=Endpoint(Side.CODEX, codex_id, 'Codex task', '/home/demo/work/app'))


def new_message(pair, sender, body='A reasonably long message body for the partner to read.', *, req_id=None):
    """An unsaved agent message from `sender` to its partner (pass it to Store.accept)."""
    return Message(id=str(uuid.uuid4()), uuid=str(uuid.uuid4()), pair_id=pair.id, seq=0, sender=sender,
                   recipient=pair.other(sender), kind='message', body=body,
                   sha256=hashlib.sha256(body.encode()).hexdigest(), req_id=req_id, created_at=0.0)


class FakeTransport:
    """A scripted spark_agent_relay.transports.Transport: no IO and no real waiting.

    status[endpoint]   Readiness returned by readiness() (default IDLE); an Exception instance is raised.
    readiness_gate     an unset asyncio.Event makes readiness() wait for it.
    script             Deliveries returned by deliver() in order (default DELIVERED); an item may be a
                       callable(endpoint, msg) -> Delivery or an Exception instance (raised).
    deliver_gate       an unset asyncio.Event makes deliver() wait for it after recording the write.
    turn_on_delivery   a DELIVERED result flips the endpoint to BUSY (the recipient's turn started).
    deliver() calls journal_target() first, like the real transports; if that raises, nothing is written
    and the result is FAILED(requeue=True). receipt() plays a late receipt through on_receipt.
    """

    def __init__(self, side):
        self.side = side
        self.on_receipt = None
        self.status = {}
        self.readiness_gate = None
        self.readiness_calls = []
        self.script = []
        self.deliver_gate = None
        self.sent = []                       # (endpoint, msg_id, text) per write
        self.turn_on_delivery = False
        self.started = self.stopped = False

    async def start(self):
        self.started = True

    async def stop(self):
        self.stopped = True

    async def readiness(self, endpoint):
        self.readiness_calls.append(endpoint)
        if self.readiness_gate is not None:
            await self.readiness_gate.wait()
        value = self.status.get(endpoint, Readiness.IDLE)
        if isinstance(value, BaseException):
            raise value
        return value

    async def deliver(self, endpoint, msg, text):
        try:
            journal_target({'endpoint': endpoint})
        except Exception:
            return Delivery(MsgState.FAILED, 'the relay could not record the send', requeue=True)
        self.sent.append((endpoint, msg.id, text))
        if self.deliver_gate is not None:
            await self.deliver_gate.wait()
        item = self.script.pop(0) if self.script else Delivery(MsgState.DELIVERED)
        if callable(item):
            item = item(endpoint, msg)
        if isinstance(item, BaseException):
            raise item
        if self.turn_on_delivery and item.state is MsgState.DELIVERED:
            self.status[endpoint] = Readiness.BUSY
        return item

    def receipt(self, msg_id, state):
        """A receipt that arrives after deliver() returned (Claude's late held/refused/expired)."""
        self.on_receipt(msg_id, state)

    def describe(self, endpoint):
        return {'title': 'Fake task', 'cwd': '/home/demo/work/app'}

    def sent_ids(self):
        return [msg_id for _endpoint, msg_id, _text in self.sent]

    def text_of(self, msg_id):
        [text] = [text for _endpoint, sent_id, text in self.sent if sent_id == msg_id]
        return text


# ---- service test doubles (appended by Task 14) ------------------------------
from spark_agent_relay.codex.transport import matches as codex_matches
from spark_agent_relay.model import ClaudeSession, CodexTask, SavedClaudeSession

ACCEPT_POLICY = {'value': 'accept', 'source': 'user', 'reason': 'user settings set crossSessionInbound to accept',
                 'user_settings': True, 'mode': 'bypassPermissions'}


def inbox_policy(value='hold', source='default', *, user_settings=True, mode='bypassPermissions'):
    """A policy dict as ClaudeDiscovery.inbox_policy() returns it."""
    return {'value': value, 'source': source, 'reason': 'test', 'user_settings': user_settings, 'mode': mode}


def claude_session(host_id=None, *, title='Claude task', cwd='/home/demo/work/app', status='idle', pid=4242,
                   proc_start='5000', session_id=None):
    """A live ClaudeSession value (no files behind it; for FakeClaudeDiscovery)."""
    return ClaudeSession(host_session_id=host_id or f'local_{uuid.uuid4()}', session_id=session_id or str(uuid.uuid4()),
                         title=title, cwd=cwd, status=status, pid=pid, proc_start=proc_start,
                         socket_path=Path(f'/run/user/1000/cc-socks/{pid}.sock'), engine_version='2.1.288',
                         permission_mode='bypassPermissions', registry_path=Path(f'/home/demo/.claude/sessions/{pid}.json'))


def saved_claude_session(host_id=None, *, title='Old session', cwd='/home/demo/work/old'):
    return SavedClaudeSession(host_session_id=host_id or f'local_{uuid.uuid4()}', session_id=str(uuid.uuid4()),
                              title=title, cwd=cwd, last_activity_ms=1750000000000)


def codex_task(thread_id=None, *, title='Codex task', cwd='/home/demo/work/app', held=True, status='unknown',
               on_screen=False, sandbox='full', updated_at=1000):
    """A CodexTask value as CodexTransport.tasks() returns it."""
    return CodexTask(thread_id=thread_id or str(uuid.uuid4()), title=title, cwd=cwd, updated_at=updated_at,
                     held=held, status=status, on_screen=on_screen, sandbox=sandbox, approval='never')


class FakeClaudeDiscovery:
    """The ClaudeDiscovery calls the service makes, over plain lists (no /proc, no sockets)."""

    def __init__(self):
        self.sessions = []                  # live ClaudeSession values
        self.saved = []                     # SavedClaudeSession values (closed sessions)
        self.gone = set()                   # host ids Desktop archived or deleted (gone_for_good)
        self.policy = dict(ACCEPT_POLICY)   # inbox_policy() of any session without its own entry (and of None)
        self.policies = {}                  # host_session_id -> policy dict

    def live_sessions(self):
        return list(self.sessions)

    def session(self, host_session_id):
        return next((s for s in self.sessions if s.host_session_id == host_session_id), None)

    def by_engine_pid(self, pid):
        return next((s for s in self.sessions if s.pid == pid), None)

    def saved_sessions(self, query, limit=10):
        words = (query or '').lower().split()
        if not words:
            return []
        return [s for s in self.saved if all(w in f'{s.title} {s.cwd}'.lower() for w in words)][:limit]

    def gone_for_good(self, host_session_id):
        return host_session_id in self.gone

    def inbox_policy(self, session):
        key = session.host_session_id if session is not None else None
        return dict(self.policies.get(key, self.policy))


class FakeClaudeTransport(FakeTransport):
    def __init__(self):
        super().__init__(Side.CLAUDE)


class FakeCodexTransport(FakeTransport):
    """FakeTransport for the Codex side plus CodexTransport's discovery calls."""

    def __init__(self):
        super().__init__(Side.CODEX)
        self.task_list = []                 # CodexTask values; held False = not open in the Codex window
        self.tasks_calls = []               # (query, include_closed) per tasks() call
        self.tasks_error = None             # an Exception instance raised by tasks()
        self.tasks_gate = None              # an unset asyncio.Event makes tasks() wait for it
        self.gone = set()                   # thread ids archived or deleted (gone_for_good)
        self.version = {'installed': '26.930.61225', 'last_verified': '26.930.61225', 'warning': None,
                        'reachable': True}

    async def tasks(self, query=None, include_closed=False):
        self.tasks_calls.append((query, include_closed))
        if self.tasks_gate is not None:
            await self.tasks_gate.wait()
        if self.tasks_error is not None:
            raise self.tasks_error
        rows = [t for t in self.task_list if include_closed or t.held is not False]
        if query:
            rows = [t for t in rows if codex_matches(query, t.thread_id, t.title, t.cwd)]
        return list(rows)

    def task_row(self, thread_id):
        task = next((t for t in self.task_list if t.thread_id == thread_id), None)
        if task is None:
            return None
        return {'id': task.thread_id, 'title': task.title, 'cwd': task.cwd, 'updated_at': task.updated_at,
                'source': 'vscode', 'sandbox': task.sandbox, 'approval': task.approval, 'rollout_path': '',
                'archived': False}

    def gone_for_good(self, thread_id):
        return thread_id in self.gone

    def describe(self, endpoint):
        row = self.task_row(endpoint)
        return {'title': row['title'], 'cwd': row['cwd']} if row else None

    def version_status(self):
        return dict(self.version)


# ---- relayd test doubles (appended by Task 15) -------------------------------
import dataclasses
import importlib.machinery
import importlib.util
import sys

from spark_agent_relay.identity import IdentityError
from spark_agent_relay.model import Caller


def proc_self_status(paths, *, seccomp=0, no_new_privs=0):
    """Fake /proc/self/status with the sandbox fields relayd checks (Seccomp, NoNewPrivs)."""
    return make_file(paths.proc_root / 'self' / 'status',
                     f'Name:\tpython3\nUmask:\t0022\nState:\tR (running)\nNoNewPrivs:\t{no_new_privs}\n'
                     f'Seccomp:\t{seccomp}\nSeccomp_filters:\t{1 if seccomp else 0}\n')


def relayd_process(paths, pid=7000, *, parent_pid=6900, parent_exe='/usr/lib/systemd/systemd',
                   seccomp=0, no_new_privs=0):
    """relayd's own process in fake /proc: python3 under `parent_exe` (default: the user's systemd)."""
    write_proc(paths, parent_pid, ppid=1, start='5', exe=parent_exe, cmdline=[str(parent_exe), '--user'])
    write_proc(paths, pid, ppid=parent_pid, start='9000', exe='/usr/bin/python3.14',
               cmdline=['/usr/bin/python3', '-m', 'spark_agent_relay.daemon'], comm='python3')
    proc_self_status(paths, seccomp=seccomp, no_new_privs=no_new_privs)
    return pid


class StubIdentity:
    """IdentityResolver stand-in. Every agent call is `caller` (its pid set to the real peer pid);
    'admin' is anyone. `error` is raised instead; `expect_pid` refuses any other peer pid."""

    def __init__(self, caller=None, expect_pid=None):
        self.caller = caller
        self.expect_pid = expect_pid
        self.error = None
        self.calls = []                     # (pid, op) per resolve()

    def resolve(self, pid, op):
        self.calls.append((pid, op))
        if self.error is not None:
            raise self.error
        if self.expect_pid is not None and pid != self.expect_pid:
            raise IdentityError(f'unexpected caller pid {pid}. NEXT: fix the test.')
        if op == 'admin':
            return Caller(None, None, 'admin', pid)
        return dataclasses.replace(self.caller, pid=pid)


async def api_request(path, method, url, payload=None, *, raw=None):
    """One HTTP request to a relay API unix socket; returns (status, decoded JSON or text)."""
    import aiohttp
    data = raw if raw is not None else (None if payload is None else json.dumps(payload).encode())
    async with aiohttp.ClientSession(connector=aiohttp.UnixConnector(path=str(path))) as session:
        async with session.request(method, f'http://localhost{url}', data=data) as response:
            body = await response.read()
            try:
                return response.status, json.loads(body)
            except ValueError:
                return response.status, body.decode('utf-8', 'replace')


def load_cli_module(name='spark_agent_relay_cli_e2e'):
    """The suffix-less spark-agent-relay script as a module (no stray .pyc in the repo root)."""
    path = Path(__file__).resolve().parent.parent / 'spark-agent-relay'
    loader = importlib.machinery.SourceFileLoader(name, str(path))
    module = importlib.util.module_from_spec(importlib.util.spec_from_loader(name, loader))
    saved, sys.dont_write_bytecode = sys.dont_write_bytecode, True
    try:
        loader.exec_module(module)
    finally:
        sys.dont_write_bytecode = saved
    return module
