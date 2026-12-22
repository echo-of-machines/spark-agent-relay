"""Disposable real Claude engines for the opt-in integration test (SPARK_SESSION_RELAY_ENGINE_TESTS=1).

A disposable engine is the bundled Claude Desktop engine run headless (-p, stream-json) in an
empty temporary folder as a child of the test process. It registers in ~/.claude/sessions and
binds an inbox socket in /run/user/<uid>/cc-socks exactly like a Desktop session, but its
entrypoint is 'sdk-cli' and its parent is this test, so production discovery rightly ignores it.
EngineDiscovery counts these engines, and nothing else, as Desktop sessions: every other registry
record (the user's own sessions included) fails verify_engine before anything else about it is read.
EngineIdentity lets the test process itself act as the fake Codex task.

The relay never reads transcripts; DisposableEngine does, as the test's evidence of what
the engine did. DisposableEngine.close() removes only what its engine left behind: files named by
its own pid, session id or folder.
"""
import dataclasses
import json
import os
import re
import shutil
import subprocess
import tempfile
import threading
import time
import uuid
from pathlib import Path

from spark_session_relay.claude.discovery import STATUSES, ClaudeDiscovery
from spark_session_relay.config import Paths
from spark_session_relay.identity import IdentityResolver
from spark_session_relay.model import Caller, ClaudeSession

ENABLED = os.environ.get('SPARK_SESSION_RELAY_ENGINE_TESTS') == '1'
ACCEPT = '{"crossSessionInbound":"accept"}'
REGISTRY_FIELDS = ('pid', 'sessionId', 'entrypoint', 'messagingSocketPath', 'status', 'procStart', 'cwd')
SCRUB_PREFIXES = ('CLAUDE', 'CODEX', 'ELECTRON', 'MCP_')      # as the spikes did, plus every CODEX_*
SCRUB_NAMES = ('ANTHROPIC_BASE_URL',)
STOP_S = 10


def bundled_engine(home: Path | None = None) -> Path | None:
    """`ls -d ~/.config/Claude/claude-code/*/*/claude | sort -V | tail -1`, or None."""
    root = (home or Path.home()) / '.config' / 'Claude' / 'claude-code'
    found = [p for p in root.glob('*/*/claude') if os.access(p, os.X_OK)]

    def version(path):
        return tuple(int(n) for n in re.findall(r'\d+', path.parent.parent.name)), str(path)
    return max(found, key=version, default=None)


def short_tmp() -> str:
    """A temp base short enough for unix socket paths (108 bytes)."""
    base = tempfile.gettempdir()
    return base if len(base) <= 40 else '/tmp'


def slug(path) -> str:
    """How Claude Code names a folder's transcript directory (and its temp directory)."""
    return re.sub(r'[^A-Za-z0-9]', '-', str(path))


def engine_env(extra: dict | None = None, path_first: Path | None = None) -> dict:
    """This process's environment without agent variables, plus `extra`."""
    env = {k: v for k, v in os.environ.items() if not k.startswith(SCRUB_PREFIXES) and k not in SCRUB_NAMES}
    if path_first is not None:
        env['PATH'] = f'{path_first}:{env.get("PATH", "/usr/bin:/bin")}'
    env.update(extra or {})
    return env


def write_cli_wrapper(bin_dir: Path, cli: Path, runtime_dir: Path) -> Path:
    """`spark-session-relay` for the engines' Bash tool: the real CLI, aimed at this test's relay. The CODEX_SANDBOX_*
    variable stops the CLI from ever auto-starting a real relay once the test relay is gone."""
    bin_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
    wrapper = bin_dir / 'spark-session-relay'
    wrapper.write_text('#!/bin/sh\n'
                       f"XDG_RUNTIME_DIR='{runtime_dir}' CODEX_SANDBOX_SPARK_SESSION_RELAY_ENGINE_TEST=1 "
                       f"exec /usr/bin/python3 '{cli}' \"$@\"\n")
    wrapper.chmod(0o700)
    return wrapper


def content_text(row: dict | None) -> str:
    """The text of a transcript row's message content (a string or a list of text blocks)."""
    content = ((row or {}).get('message') or {}).get('content')
    if isinstance(content, list):
        return '\n'.join(b.get('text', '') for b in content if isinstance(b, dict))
    return content if isinstance(content, str) else ''


def _blocks(row: dict) -> list[dict]:
    content = (row.get('message') or {}).get('content') if isinstance(row.get('message'), dict) else None
    return [b for b in content if isinstance(b, dict)] if isinstance(content, list) else []


@dataclasses.dataclass(frozen=True)
class EnginePaths(Paths):
    """The real ~/.claude and cc-socks folder (the engines live there); everything the relay owns is the test's."""
    relay_dir: Path = Path('/nonexistent')
    reply_name: str = 'spark-session-relay.sock'

    @property
    def relay_runtime(self):
        return self.relay_dir

    @property
    def reply_socket(self):
        return self.cc_socks_dir / self.reply_name

    @classmethod
    def for_engines(cls, root: Path) -> 'EnginePaths':
        runtime = Path(os.environ.get('XDG_RUNTIME_DIR') or f'/run/user/{os.getuid()}')
        return cls(home=Path.home(), runtime_dir=runtime, state_dir=root / 'state', shared_tmp_root=root / 'shared',
                   relay_dir=root / 'run' / 'spark-session-relay', reply_name=f'spark-session-relay-test-{uuid.uuid4().hex[:12]}.sock')


class DisposableEngine:
    """One headless bundled engine in an empty folder, started by (and a child of) this process."""

    def __init__(self, exe: Path, workspace: Path, *, title: str, tools: str = '', accept: bool = True,
                 env: dict | None = None):
        self.workspace, self.title = Path(workspace), title
        # Only the named tools; no skills (the installed relay skill would steer the model at the real
        # relay); no user settings, hooks or MCP servers (the user's settings must not decide the inbox here).
        self.argv = [str(exe), '-p', '--input-format', 'stream-json', '--output-format', 'stream-json', '--verbose',
                     '--model', 'haiku', '--permission-mode', 'bypassPermissions', '--tools', tools,
                     '--disable-slash-commands', '--setting-sources', 'project',
                     '--strict-mcp-config', '--mcp-config', '{"mcpServers":{}}']
        if accept:
            self.argv += ['--settings', ACCEPT]
        self.env = engine_env() if env is None else env
        self.events = []                  # (time received, stdout stream-json event)
        self.record = {}                  # REGISTRY_FIELDS of its registry file, once registered
        self.process = None
        self._claude = Path.home() / '.claude'

    @property
    def pid(self) -> int:
        return self.process.pid

    @property
    def session_id(self) -> str | None:
        return self.record.get('sessionId')

    @property
    def host_id(self) -> str:
        return f'local_{self.session_id}'     # Desktop ids look like local_<uuid>; EngineDiscovery uses this one

    def start(self) -> 'DisposableEngine':
        self.workspace.mkdir(mode=0o700, parents=True)
        self.process = subprocess.Popen(self.argv, cwd=self.workspace, env=self.env, stdin=subprocess.PIPE,
                                        stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, start_new_session=True)
        threading.Thread(target=self._read, daemon=True).start()
        return self

    def _read(self):
        for line in self.process.stdout:
            try:
                event = json.loads(line)
            except ValueError:
                continue
            if isinstance(event, dict):
                self.events.append((time.time(), event))

    def registry(self) -> dict:
        try:
            data = json.loads((self._claude / 'sessions' / f'{self.pid}.json').read_text())
        except (OSError, ValueError):
            return {}
        return {k: data.get(k) for k in REGISTRY_FIELDS} if isinstance(data, dict) else {}

    def ready(self) -> bool:
        """Registered, inbox socket bound, and idle: what a Desktop session looks like between turns."""
        record = self.registry()
        if record.get('pid') == self.pid and isinstance(record.get('sessionId'), str):
            self.record = record
        sock = record.get('messagingSocketPath')
        return bool(sock) and os.path.exists(sock) and record.get('status') == 'idle'

    def exited(self) -> bool:
        return self.process.poll() is not None

    def status(self) -> str | None:
        return self.registry().get('status')

    def prompt(self, text: str) -> None:
        """A user turn typed into the engine (stream-json on stdin), as the user would type it in Desktop."""
        self.process.stdin.write((json.dumps({'type': 'user', 'message': {'role': 'user', 'content': text}})
                                  + '\n').encode())
        self.process.stdin.flush()

    def results(self) -> list:
        """Finished turns (stream-json 'result' events) as (time received, event)."""
        return [(t, e) for t, e in self.events if e.get('type') == 'result']

    def transcript(self) -> Path | None:
        if not self.session_id:
            return None
        found = list((self._claude / 'projects').glob(f'*/{self.session_id}.jsonl'))
        return found[0] if len(found) == 1 else None

    def rows(self) -> list[dict]:
        """The transcript's JSON rows, in file order (a torn last line is skipped)."""
        path = self.transcript()
        if path is None:
            return []
        rows = []
        for line in path.read_bytes().splitlines():
            try:
                row = json.loads(line)
            except ValueError:
                continue
            if isinstance(row, dict):
                rows.append(row)
        return rows

    def peer_row(self, msg_id: str) -> tuple[int, dict] | None:
        """(index, row) of the idle-delivery row: a top-level origin naming our msg_id (spike S3)."""
        for index, row in enumerate(self.rows()):
            origin = row.get('origin')
            if isinstance(origin, dict) and origin.get('msg_id') == msg_id:
                return index, row
        return None

    def absorbed(self, msg_id: str) -> bool:
        """True if the message was absorbed mid-turn (the S8 queued_command shape) instead."""
        for row in self.rows():
            attachment = row.get('attachment')
            if isinstance(attachment, dict) and (attachment.get('origin') or {}).get('msg_id') == msg_id:
                return True
        return False

    def tool_uses(self, name: str) -> list[tuple[int, dict]]:
        """(row index, input) of every call the model made to tool `name`."""
        return [(i, block.get('input') or {}) for i, row in enumerate(self.rows()) if row.get('type') == 'assistant'
                for block in _blocks(row) if block.get('type') == 'tool_use' and block.get('name') == name]

    def tool_results(self) -> list[tuple[int, str]]:
        """(row index, text) of every tool result the model got back."""
        found = []
        for i, row in enumerate(self.rows()):
            for block in _blocks(row):
                if block.get('type') == 'tool_result':
                    content = block.get('content')
                    found.append((i, content if isinstance(content, str) else
                                  '\n'.join(b.get('text', '') for b in content or () if isinstance(b, dict))))
        return found

    def leftovers(self) -> list[str]:
        """What close() removes that still exists (an empty list after a clean close)."""
        paths = [self._claude / 'sessions' / f'{self.pid}.json', *self._claude.glob(f'sessions/{self.pid}.*.key'),
                 self._claude / 'projects' / slug(self.workspace), self.workspace,
                 Path(tempfile.gettempdir()) / f'claude-{os.getuid()}' / slug(self.workspace)]
        if self.record.get('messagingSocketPath'):
            paths.append(Path(self.record['messagingSocketPath']))
        if self.session_id:
            paths += [self._claude / name / self.session_id for name in ('session-env', 'file-history')]
        return [str(p) for p in paths if os.path.lexists(p)]

    def close(self) -> list[str]:
        """Stop the engine, then remove what it left behind. Returns what was removed (names, no content)."""
        if self.process is None:
            return []
        if self.process.poll() is None:
            try:
                self.process.stdin.close()
            except OSError:
                pass
            self.process.terminate()
            try:
                self.process.wait(STOP_S)
            except subprocess.TimeoutExpired:
                self.process.kill()
                self.process.wait(STOP_S)
        removed = []
        sessions = self._claude / 'sessions'
        record = sessions / f'{self.pid}.json'
        left = self.registry()
        if left.get('pid') == self.pid and left.get('cwd') == str(self.workspace):
            record.unlink(missing_ok=True)
            removed.append(record.name)
        for key in sessions.glob(f'{self.pid}.*.key'):        # named by our pid; never opened
            key.unlink(missing_ok=True)
            removed.append(f'{self.pid}.<key>')
        sock = Path(self.record.get('messagingSocketPath') or '/nonexistent')
        if sock.name == f'{self.pid}.sock' and sock.is_socket():
            sock.unlink()
            removed.append(sock.name)
        folders = [self._claude / 'projects' / slug(self.workspace),
                   Path(tempfile.gettempdir()) / f'claude-{os.getuid()}' / slug(self.workspace), self.workspace]
        if self.session_id:
            folders += [self._claude / name / self.session_id for name in ('session-env', 'file-history')]
        for folder in folders:
            if folder.is_dir() and not folder.is_symlink():
                shutil.rmtree(folder)
                removed.append(str(folder))
        return removed


class EngineDiscovery(ClaudeDiscovery):
    """Production discovery, except that this test's disposable engines (and only they) count as Claude
    Desktop sessions: entrypoint sdk-cli, parent this test process, no Desktop metadata. `predicted`
    can force inbox_policy() for one engine (a stale prediction, as after a settings change)."""

    def __init__(self, paths: Paths, proc):
        super().__init__(paths, proc)
        self.engines: dict[int, DisposableEngine] = {}
        self.predicted: dict[int, dict] = {}

    def verify_engine(self, record: dict) -> tuple[bool, str]:
        engine = self.engines.get(record.get('pid'))
        if engine is None:
            return False, "not one of this test's engines"
        if record.get('entrypoint') != 'sdk-cli':
            return False, 'not a headless engine'
        pid, sock = record['pid'], record.get('messagingSocketPath')
        try:
            start, ppid = self.proc.start_time(pid), self.proc.ppid(pid)
        except ProcessLookupError:
            return False, 'pid not alive'
        if start != str(record.get('procStart')):
            return False, 'pid reused (start time differs)'
        if self._engine_version(self.proc.exe(pid)) is None:
            return False, 'exe is not a bundled engine'
        if ppid != os.getpid():
            return False, 'parent is not this test'
        if not isinstance(sock, str) or not sock:
            return False, 'malformed registry record'
        return self._check_socket(Path(sock))

    def _metadata(self) -> list[dict]:
        return []           # no Desktop metadata names a disposable engine; the user's is never read, and
                            # gone_for_good() never ends a test pair

    def _join(self, record: dict, path: Path, meta: list[dict]) -> ClaudeSession | None:
        """The session as production builds it, from the registry record alone (host id local_<sessionId>).
        As in production, a status it cannot read is 'unknown', which the relay delivers to anyway."""
        engine, sid, status = self.engines[record['pid']], record.get('sessionId'), record.get('status')
        if not isinstance(sid, str) or not sid:
            return None
        return ClaudeSession(host_session_id=f'local_{sid}', session_id=sid, title=engine.title,
                             cwd=record.get('cwd') or str(engine.workspace),
                             status=status if status in STATUSES else 'unknown', pid=record['pid'],
                             proc_start=str(record['procStart']), socket_path=Path(record['messagingSocketPath']),
                             engine_version=self._engine_version(self.proc.exe(record['pid'])) or '',
                             permission_mode='bypassPermissions', registry_path=path)

    def inbox_policy(self, session: ClaudeSession | None) -> dict:
        forced = self.predicted.get(session.pid) if session is not None else None
        return dict(forced) if forced else super().inbox_policy(session)


class EngineIdentity(IdentityResolver):
    """Production identity, except that calls from this test process act as the fake Codex task (Codex has
    no disposable path). Calls from an engine's own tools take the real nearest-runtime /proc walk."""

    def __init__(self, paths: Paths, proc, claude: ClaudeDiscovery, codex_row, codex: Caller):
        super().__init__(paths, proc, claude, codex_row)
        self.codex = codex

    def resolve(self, pid: int, op: str) -> Caller:
        if pid == os.getpid() and op != 'admin':
            return dataclasses.replace(self.codex, pid=pid)
        return super().resolve(pid, op)
