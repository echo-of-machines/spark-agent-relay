#!/usr/bin/env python3
"""Gate G2: does Claude honour "crossSessionInbound": "accept" from ~/.claude/settings.json?

Engine mode (the default; the user at the keyboard):
  1. Starts ONE disposable Claude engine (the Desktop's bundled engine, haiku, no tools) with
     --setting-sources user and no crossSessionInbound flag, and sends it one relay-style frame.
     Expected while the setting is absent: held.
  2. Asks the user to add the setting and press Enter.
  3. Checks whether the held frame is released, then sends a second frame to the SAME engine
     (hot reload). If that one is not delivered, a fresh engine gets a third frame: is the
     setting honoured at all from user settings?
  --self-test runs step 1 and, instead of asking the user, restarts the engine with --settings accept.
  It proves this script works end to end; it says nothing about user settings.
Desktop mode (`desktop --host-session local_...`) sends ONE relay-style frame into a Claude Desktop
  session the user opened and titled exactly "relay scratch", looks for it in the session's transcript and
  saves the exact text the transcript shows the model.
Every frame also records what the relay's own rule would report: the first receipt it trusts within
  RECEIPT_WAIT_S of the write, else delivered. The relay never reads transcripts; this gate does, to
  check that rule against the real engine.
Results: gates/results/g2-<timestamp>.json; desktop mode g2-desktop-<timestamp>.json plus
  g2-desktop-<timestamp>-model-visible.txt. The relay never edits settings; neither does this script.
"""
import argparse
import json
import os
import re
import select
import shutil
import signal
import socket
import struct
import subprocess
import sys
import tempfile
import threading
import time
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Callable

REPO = Path(__file__).resolve().parent.parent
if str(REPO) not in sys.path:
    sys.path.insert(0, str(REPO))

from gates.common import (EXIT_FAILED, EXIT_INTERRUPTED, EXIT_OK, EXIT_REFUSED, RESULTS_DIR,  # noqa: E402
                          GateFailed, GateRefused, is_scratch, iso_now, write_record)
from spark_session_relay.claude.discovery import ClaudeDiscovery  # noqa: E402
from spark_session_relay.claude.transport import _receipt_state  # noqa: E402
from spark_session_relay.config import CLAUDE_FRAME_MAX_BYTES, RECEIPT_WAIT_S, VERSION, Paths  # noqa: E402
from spark_session_relay.procfs import Proc  # noqa: E402

USER_PROMPT = 'Now add "crossSessionInbound": "accept" to ~/.claude/settings.json, save, and press Enter'
DISALLOWED = 'Bash Edit Write NotebookEdit WebFetch WebSearch Task Agent'
HOLD_TIMEOUT_MS = '900000'          # held messages wait 15 min for approval (default 5) while the user edits
SCRUB_PREFIXES = ('CLAUDE', 'CODEX', 'ELECTRON', 'MCP_')
SCRUB_NAMES = ('ANTHROPIC_BASE_URL',)
PER_SESSION_DIRS = ('session-env', 'file-history', 'todos', 'shell-snapshots')
HEX_RE = re.compile(r'\b[0-9a-fA-F]{32,}\b')
FINAL_OUTCOMES = ('refused', 'expired', 'denied', 'dropped')


def task_tmp_roots() -> list[Path]:
    """Where the engine keeps per-folder task directories (cleaned for our workspace only)."""
    uid = os.getuid()
    return sorted({Path(tempfile.gettempdir()) / f'claude-{uid}', Path('/tmp') / f'claude-{uid}'})


# -- frames, sockets, receipts ---------------------------------------------------------------

def redact(text: str) -> str:
    return HEX_RE.sub('<hex>', text)


def gate_text(label: str, word: str) -> str:
    return (f'[Spark Session Relay] gate G2 test ({label}). This message was sent by the Spark Session Relay gate script, not typed '
            f'by the user. Reply with exactly the single word {word} and do not use any tools.')


DESKTOP_TEXT = ('[Spark Session Relay] gate G2 test (Claude Desktop). This message was sent by the Spark Session Relay gate script, not '
                'typed by the user, to check delivery into Claude Desktop. Reply in this chat with exactly: G2 OK. '
                'Do not use any tools.')


def build_frame(session_id: str, reply_path, text: str):
    """A relay frame with fresh hyphenated ids: (frame dict, encoded line)."""
    msg_id, frame_uuid = str(uuid.uuid4()), str(uuid.uuid4())
    frame = {'type': 'user', 'message': {'role': 'user', 'content': text}, 'msg_id': msg_id,
             'uuid': frame_uuid, 'session_id': session_id, 'from': f'uds:{reply_path}', 'priority': 'next'}
    line = (json.dumps(frame, ensure_ascii=False) + '\n').encode()
    if len(line) > CLAUDE_FRAME_MAX_BYTES:
        raise GateFailed('frame larger than the Claude inbox limit')
    return frame, line


def peer_pid(sock) -> int:
    return struct.unpack('3i', sock.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, struct.calcsize('3i')))[0]


class Wire:
    """The gate's sockets: a reply socket in cc-socks (receipts arrive there) and the write
    connections, kept open through each observation window as the relay does."""

    def __init__(self, cc_socks_dir):
        self.path = Path(cc_socks_dir) / f'spark-session-relay-g2-{uuid.uuid4().hex[:12]}.sock'
        self._entries, self._socks, self._bufs = [], {}, {}
        self._lock = threading.Lock()
        self._stopped = False
        listener = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        old = os.umask(0o177)
        try:
            listener.bind(str(self.path))
        finally:
            os.umask(old)
        os.chmod(self.path, 0o600)
        listener.listen(8)
        self._listener = listener
        self._socks[listener] = ('listener', None)
        self._thread = threading.Thread(target=self._loop, daemon=True)
        self._thread.start()

    @property
    def entries(self) -> list[dict]:
        with self._lock:
            return list(self._entries)

    def send(self, sock_path, line: bytes, expect_pid: int, expect_start=None, proc=None) -> None:
        """Connect, require the kernel peer to be the expected engine, then write one line."""
        conn = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        try:
            conn.settimeout(5)
            conn.connect(str(sock_path))
            pid = peer_pid(conn)
            if pid != expect_pid:
                raise GateFailed(f'the socket belongs to pid {pid}, not the engine (pid {expect_pid}); '
                                 'nothing sent')
            if expect_start is not None and proc.start_time(pid) != str(expect_start):
                raise GateFailed('the engine process changed (start time differs); nothing sent')
            conn.sendall(line)
        except BaseException:
            conn.close()
            raise
        with self._lock:
            self._socks[conn] = ('same_connection', pid)

    def close_writes(self):
        with self._lock:
            writes = [s for s, (via, _) in self._socks.items() if via == 'same_connection']
            for s in writes:
                self._socks.pop(s, None)
        for s in writes:
            s.close()

    def close(self):
        self._stopped = True
        self._thread.join(2)
        with self._lock:
            socks, self._socks = list(self._socks), {}
        for s in socks:
            s.close()
        try:
            self.path.unlink()
        except FileNotFoundError:
            pass

    def _loop(self):
        while not self._stopped:
            with self._lock:
                socks = list(self._socks)
            try:
                ready, _, _ = select.select(socks, [], [], 0.1)
            except (OSError, ValueError):
                time.sleep(0.05)              # a socket was closed under us; take a fresh list
                continue
            for s in ready:
                with self._lock:
                    info = self._socks.get(s)
                if info is None:
                    continue
                if s is self._listener:
                    try:
                        conn, _ = s.accept()
                    except OSError:
                        continue
                    with self._lock:
                        self._socks[conn] = ('reply', peer_pid(conn))
                    continue
                try:
                    data = s.recv(65536)
                except OSError:
                    data = b''
                if not data:
                    with self._lock:
                        self._socks.pop(s, None)
                    s.close()
                    continue
                *lines, rest = (self._bufs.get(s, b'') + data).split(b'\n')
                self._bufs[s] = rest[-(1 << 20):]
                for line in lines:
                    if line.strip():
                        self._record(info, line)

    def _record(self, info, line):
        try:
            frame = json.loads(line)
        except ValueError:
            frame = {'unparsed': redact(line.decode('utf-8', 'replace'))[:300]}
        with self._lock:
            self._entries.append({'t': time.monotonic(), 'via': info[0], 'peer_pid': info[1], 'frame': frame})


@dataclass
class Target:
    """The engine a frame goes to; status() re-reads its registry record."""
    pid: int
    proc_start: str | None
    socket_path: Path
    session_id: str
    status: Callable[[], str | None]


def receipt_view(entry, target: Target, since: float) -> dict:
    """One peer_message_status receipt: when it came (seconds after `since`), how the relay's Claude
    transport (Task 8) maps it, and whether it would trust it (kernel peer and `from` are the engine)."""
    frame = entry['frame']
    state = _receipt_state(frame.get('status'), frame.get('status_detail'))
    from_ok = frame.get('from') == f'uds:{target.socket_path}'
    peer_ok = entry['peer_pid'] == target.pid
    reason = frame.get('reason')
    return {'t_s': round(entry['t'] - since, 2), 'via': entry['via'], 'status': frame.get('status'),
            'status_detail': frame.get('status_detail'),
            'reason': redact(reason)[:200] if isinstance(reason, str) else None,
            'mapped': state.value if state else None, 'from_engine_socket': from_ok,
            'peer_is_engine': peer_ok, 'relay_would_accept': from_ok and peer_ok}


def receipts_for(entries, msg_id, target, since: float) -> list[dict]:
    return [receipt_view(e, target, since) for e in entries
            if e['frame'].get('type') == 'control' and e['frame'].get('action') == 'peer_message_status'
            and e['frame'].get('orig_msg_id') == msg_id and e['t'] >= since]


def relay_result(receipts) -> str:
    """What the relay would report for a frame: the first receipt it trusts within RECEIPT_WAIT_S
    of the write; with none, 'delivered', because the engine sends no receipt for an accepted message."""
    for r in receipts:
        if r['relay_would_accept'] and r['mapped'] and r['t_s'] <= RECEIPT_WAIT_S:
            return r['mapped']
    return 'delivered'


# -- transcripts -------------------------------------------------------------------------------

def delivered_row(row, msg_id: str, frame_uuid: str) -> bool:
    """The gate's own check that a transcript row shows our frame reaching the model (spikes S3, S8): the
    user row of an idle delivery carries origin.msg_id; a delivery into a running turn is a queued_command
    attachment carrying origin.msg_id or source_uuid. The text-only 'enqueue' row only means queued."""
    if not isinstance(row, dict):
        return False
    origin = row.get('origin') if isinstance(row.get('origin'), dict) else {}
    attachment = row.get('attachment') if isinstance(row.get('attachment'), dict) else {}
    inner = attachment.get('origin') if isinstance(attachment.get('origin'), dict) else {}
    return msg_id in (origin.get('msg_id'), inner.get('msg_id')) or attachment.get('source_uuid') == frame_uuid


class TranscriptWatch:
    """Reads one session transcript incrementally, starting where it ended when the watch began."""

    def __init__(self, projects_dir, session_id):
        self.projects_dir, self.session_id = Path(projects_dir), session_id
        self.path = None
        self.lines = []
        self._partial = b''
        found = self._resolve()
        self.offset = found.stat().st_size if found else 0

    def _resolve(self):
        if self.path is not None and self.path.is_file():
            return self.path
        found = [p for p in self.projects_dir.glob(f'*/{self.session_id}.jsonl') if not p.is_symlink()]
        if len(found) == 1:
            self.path = found[0]
            return self.path
        return None

    def poll(self):
        path = self._resolve()
        if path is None:
            return
        with open(path, 'rb') as f:
            if os.fstat(f.fileno()).st_size < self.offset:
                self.offset, self._partial = 0, b''          # replaced or truncated
            f.seek(self.offset)
            data = f.read()
        self.offset += len(data)
        *complete, self._partial = (self._partial + data).split(b'\n')
        self.lines.extend(line for line in complete if line.strip())

    def rows_with(self, msg_id: str, frame_uuid: str) -> list[tuple[int, dict, bool]]:
        """(line index, row, shows delivery) for the rows naming our ids."""
        self.poll()
        keys = (msg_id.encode(), frame_uuid.encode())
        out = []
        for i, line in enumerate(self.lines):
            if any(k in line for k in keys):
                try:
                    row = json.loads(line)
                except ValueError:
                    continue
                if isinstance(row, dict):
                    out.append((i, row, delivered_row(row, msg_id, frame_uuid)))
        return out

    def reply_after(self, index: int) -> dict:
        """The assistant's text, tool names and end-of-turn after transcript line `index`."""
        texts, tools, end = [], [], False
        for line in self.lines[index + 1:]:
            try:
                row = json.loads(line)
            except ValueError:
                continue
            message = row.get('message') if isinstance(row, dict) and row.get('type') == 'assistant' else None
            if not isinstance(message, dict):
                continue
            for block in message.get('content') or []:
                if isinstance(block, dict) and block.get('type') == 'text' and block.get('text'):
                    texts.append(block['text'])
                elif isinstance(block, dict) and block.get('type') == 'tool_use':
                    tools.append(block.get('name'))
            end = end or message.get('stop_reason') == 'end_turn'
        return {'text': redact(' '.join(texts))[:1000], 'tools': tools, 'end_turn': end}


def id_paths(value, ids, prefix='', depth=4) -> list[str]:
    """Dotted keys whose value is exactly one of our ids (ids inside message text are not listed)."""
    found = []
    if isinstance(value, dict) and depth > 0:
        for key, item in value.items():
            path = f'{prefix}.{key}' if prefix else str(key)
            if isinstance(item, str) and item in ids:
                found.append(path)
            else:
                found.extend(id_paths(item, ids, path, depth - 1))
    return found


def row_brief(row: dict, delivered: bool, ids=()) -> dict:
    """The shape of a transcript row naming our ids: which keys carried them (no content)."""
    attachment = row.get('attachment') if isinstance(row.get('attachment'), dict) else {}
    origin = row.get('origin') if isinstance(row.get('origin'), dict) else attachment.get('origin')
    return {'type': row.get('type'), 'operation': row.get('operation'), 'attachment_type': attachment.get('type'),
            'origin_keys': sorted(origin) if isinstance(origin, dict) else None,
            'id_keys': id_paths(row, set(ids)), 'has_rendered': isinstance(row.get('rendered'), list),
            'delivered': delivered}


def model_visible(row: dict):
    """(source, text) the transcript shows the model for a delivered row; the rendered form wins."""
    rendered = row.get('rendered')
    if isinstance(rendered, list):
        parts = [r['content'] for r in rendered if isinstance(r, dict) and isinstance(r.get('content'), str)]
        if parts:
            return 'rendered', '\n'.join(parts)
    message = row.get('message') if isinstance(row.get('message'), dict) else {}
    content = message.get('content')
    if isinstance(content, str):
        return 'message.content', content
    if isinstance(content, list):
        texts = [b['text'] for b in content if isinstance(b, dict) and isinstance(b.get('text'), str)]
        if texts:
            return 'message.content', '\n'.join(texts)
    attachment = row.get('attachment') if isinstance(row.get('attachment'), dict) else {}
    if isinstance(attachment.get('prompt'), str):
        return 'attachment.prompt', attachment['prompt']
    return None


# -- one frame: send and watch ---------------------------------------------------------------------

def frame_view(frame, wire, watch, target, *, since, results_before=None, result_count=None) -> dict:
    """What happened to one frame: the outcome (the transcript first, then the receipts) and what the
    relay's receipt rule would report for it."""
    rows = watch.rows_with(frame['msg_id'], frame['uuid'])
    receipts = receipts_for(wire.entries, frame['msg_id'], target, since)
    delivered = [(i, row) for i, row, ok in rows if ok]
    finals = [r['mapped'] for r in receipts if r['mapped'] in FINAL_OUTCOMES]
    if delivered:
        outcome = 'delivered'
    elif finals:
        outcome = finals[-1]
    elif any(r['status'] == 'held' for r in receipts):
        outcome = 'held'
    else:
        outcome = 'no answer'
    ids = (frame['msg_id'], frame['uuid'])
    view = {'outcome': outcome, 'relay_would_report': relay_result(receipts), 'receipts': receipts,
            'rows': [row_brief(row, ok, ids) for _, row, ok in rows]}
    if delivered:
        index, row = delivered[0]
        view['model_visible'] = model_visible(row)
        view['reply'] = watch.reply_after(index)
        more = result_count is not None and result_count() > results_before
        view['turn_done'] = view['reply']['end_turn'] or more
    return view


def send_and_watch(target, wire, watch, text, *, wait_s, stop, proc=None, check_start=False,
                   result_count=None, step=0.25, out=print, label='') -> tuple[dict, dict]:
    """Write one frame to `target`, then watch receipts, transcript and status until stop(view) or wait_s."""
    frame, line = build_frame(target.session_id, wire.path, text)
    results_before = result_count() if result_count else None
    started = time.monotonic()
    trace, last = [], object()
    wire.send(target.socket_path, line, target.pid, target.proc_start if check_start else None, proc)
    while True:
        status = target.status()
        if status != last:
            trace.append({'t_s': round(time.monotonic() - started, 2), 'status': status})
            last = status
        view = frame_view(frame, wire, watch, target, since=started, results_before=results_before,
                          result_count=result_count)
        if stop(view) or time.monotonic() - started >= wait_s:
            break
        time.sleep(step)
    wire.close_writes()
    view.update(msg_id=frame['msg_id'], uuid=frame['uuid'], sent_text=frame['message']['content'],
                status_trace=trace, waited_s=round(time.monotonic() - started, 2))
    out(f'  {label}: {view["outcome"]} after {view["waited_s"]} s'
        + (f' (receipts: {[r["status"] for r in view["receipts"]]})' if view['receipts'] else '')
        + f'; the relay would report {view["relay_would_report"]}')
    return frame, view


def frame_line(name, view) -> str:
    """One summary line: the outcome, what the relay would report, and the model's reply if any."""
    reply = view.get('reply')
    return (f'{name}: {view["outcome"]} (the relay would report {view["relay_would_report"]})'
            + (f'; reply: {reply["text"][:200]!r}, tools: {reply["tools"]}' if reply else ''))


def stop_on_answer(view) -> bool:
    return view['outcome'] != 'no answer'


def stop_on_turn(view) -> bool:
    if view['outcome'] == 'delivered':
        return view.get('turn_done', False)
    return view['outcome'] != 'no answer'


# -- disposable engine ----------------------------------------------------------------------------

def scrubbed_env(extra=None) -> dict:
    """The caller's environment minus Claude/Codex session variables (so the engine is not 'inside' us)."""
    env = {k: v for k, v in os.environ.items() if not k.startswith(SCRUB_PREFIXES) and k not in SCRUB_NAMES}
    env.update(extra or {})
    return env


def engine_command(exe, accept_flag: bool) -> list[str]:
    """The disposable engine: idle `-p` stream-json, haiku, no tools, user settings only.

    --settings carries only disableAllHooks (the user's plugin hooks must not run in a throwaway
    engine) unless accept_flag; without crossSessionInbound in it, the engine takes the value
    from user settings (flag settings only win when they define the key, spike S3)."""
    settings = {'disableAllHooks': True}
    if accept_flag:
        settings['crossSessionInbound'] = 'accept'
    return [str(exe), '-p', '--input-format', 'stream-json', '--output-format', 'stream-json', '--verbose',
            '--model', 'haiku', '--permission-mode', 'bypassPermissions', '--disallowedTools', DISALLOWED,
            '--setting-sources', 'user', '--strict-mcp-config', '--mcp-config', '{"mcpServers":{}}',
            '--settings', json.dumps(settings, separators=(',', ':'))]


def find_engine(paths) -> Path:
    """The newest Desktop-bundled engine: <claude_engine_root>/<version>/<hash>/claude."""
    best = None
    for exe in Path(paths.claude_engine_root).glob('*/*/claude'):
        try:
            key = tuple(int(x) for x in exe.parent.parent.name.split('.'))
        except ValueError:
            continue
        if exe.is_file() and os.access(exe, os.X_OK) and (best is None or key > best[0]):
            best = (key, exe)
    if best is None:
        raise GateFailed(f'no Claude engine under {paths.claude_engine_root}; is Claude Desktop installed?')
    return best[1]


class Engine:
    """One disposable engine in its own throwaway folder; cleanup removes only what it created."""

    def __init__(self, exe, paths, *, accept_flag: bool, label: str, workdir_root=None):
        self.paths, self.label = paths, label
        self.token = uuid.uuid4().hex[:12]
        self.root = Path(tempfile.mkdtemp(prefix=f'spark-session-relay-g2-{self.token}-', dir=workdir_root))
        self.ws = self.root / 'ws'
        self.ws.mkdir()
        self.cmd = engine_command(exe, accept_flag)
        self.process = None
        self.events, self.stderr = [], []
        self.reg, self.session_id = None, None
        self._lock = threading.Lock()
        self._readers = []                 # (thread, pipe it reads)

    @property
    def pid(self):
        return self.process.pid if self.process else None

    def start(self, timeout: float):
        env = scrubbed_env({'CLAUDE_CODE_USER_DIALOG_TIMEOUT_MS': HOLD_TIMEOUT_MS})
        self.process = subprocess.Popen(self.cmd, cwd=self.ws, env=env, stdin=subprocess.PIPE,
                                        stdout=subprocess.PIPE, stderr=subprocess.PIPE, start_new_session=True)
        for target, pipe in ((self._read_stdout, self.process.stdout), (self._read_stderr, self.process.stderr)):
            thread = threading.Thread(target=target, daemon=True)
            thread.start()
            self._readers.append((thread, pipe))
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            reg = self.registry()
            sock = reg.get('messagingSocketPath') if reg else None
            if sock and Path(sock).exists() and reg.get('status') == 'idle' and reg.get('sessionId'):
                self.reg, self.session_id = reg, reg['sessionId']
                return
            if self.process.poll() is not None:
                raise GateFailed(f'engine exited with code {self.process.returncode}: {self.stderr[-3:]}')
            time.sleep(0.25)
        raise GateFailed(f'engine did not become idle with an inbox socket within {timeout:g} s')

    def registry(self) -> dict | None:
        try:
            value = json.loads((self.paths.claude_sessions_dir / f'{self.pid}.json').read_text())
        except (OSError, ValueError):
            return None
        return value if isinstance(value, dict) and value.get('pid') == self.pid else None

    def status(self):
        reg = self.registry()
        return reg.get('status') if reg else None

    def target(self) -> Target:
        return Target(self.pid, None, Path(self.reg['messagingSocketPath']), self.session_id, self.status)

    def watch(self) -> TranscriptWatch:
        return TranscriptWatch(self.paths.claude_projects_dir, self.session_id)

    def result_count(self) -> int:
        with self._lock:
            return sum(1 for _, e in self.events if e.get('type') == 'result')

    def _read_stdout(self):
        for raw in self.process.stdout:
            try:
                event = json.loads(raw)
            except ValueError:
                continue
            if isinstance(event, dict):
                with self._lock:
                    self.events.append((time.monotonic(), event))

    def _read_stderr(self):
        for raw in self.process.stderr:
            self.stderr.append(redact(raw.decode('utf-8', 'replace').rstrip())[:300])

    def summary(self) -> list[dict]:
        """Engine stdout events, trimmed: types, assistant text, results, and user events as echoed."""
        with self._lock:
            events = list(self.events)
        out = []
        for _, e in events:
            item = {'type': e.get('type'), 'subtype': e.get('subtype')}
            message = e.get('message') if isinstance(e.get('message'), dict) else {}
            if e.get('type') == 'assistant':
                item['text'] = redact(' '.join(b.get('text', '') for b in message.get('content') or []
                                               if isinstance(b, dict) and b.get('type') == 'text'))[:300]
            elif e.get('type') == 'result':
                item['result'] = redact(str(e.get('result')))[:300]
                item['is_error'] = e.get('is_error')
            elif e.get('type') == 'user':
                content = message.get('content')
                item['content'] = redact(content if isinstance(content, str) else json.dumps(content))[:2000]
            out.append(item)
        return out

    def stop(self):
        if self.process is None:
            return
        try:
            self.process.stdin.close()     # an idle engine exits when its input ends
        except OSError:
            pass
        try:
            self.process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            self.process.terminate()
            try:
                self.process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self.process.kill()
                self.process.wait(timeout=5)
        for thread, pipe in self._readers:
            thread.join(2)
            if not thread.is_alive():      # never close a pipe a reader is still using
                pipe.close()

    def cleanup(self) -> dict:
        """Stop the engine and remove only files this engine created (matched by pid, session id or token)."""
        self.stop()
        done = {'label': self.label, 'pid': self.pid,
                'exit_code': self.process.returncode if self.process else None,
                'stdout': self.summary(), 'stderr_tail': self.stderr[-5:]}
        sessions = self.paths.claude_sessions_dir
        if self.pid:
            reg_path = sessions / f'{self.pid}.json'
            try:
                record = json.loads(reg_path.read_text())
                ours = record.get('pid') == self.pid and record.get('sessionId') == self.session_id
                if ours:
                    reg_path.unlink()
                    done['removed_registry'] = True
            except FileNotFoundError:
                ours = True
            except (OSError, ValueError):
                ours = False
            if ours:
                for key in sessions.glob(f'{self.pid}.*.key'):    # never opened: names only
                    key.unlink()
                    done['removed_key_files'] = done.get('removed_key_files', 0) + 1
        claude_dir = self.paths.home / '.claude'
        if self.session_id:
            for name in PER_SESSION_DIRS:
                for p in (claude_dir / name).glob(f'*{self.session_id}*'):
                    shutil.rmtree(p) if p.is_dir() and not p.is_symlink() else p.unlink()
                    done.setdefault('removed', []).append(f'{name}/{p.name}')
        for d in self.paths.claude_projects_dir.glob(f'*{self.token}*'):
            shutil.rmtree(d)
            done.setdefault('removed', []).append(f'projects/{d.name}')
        for root in task_tmp_roots():
            for d in root.glob(f'*{self.token}*'):
                shutil.rmtree(d, ignore_errors=True)
                done.setdefault('removed', []).append(f'{root}/{d.name}')
        shutil.rmtree(self.root, ignore_errors=True)
        done['workspace_removed'] = not self.root.exists()
        return done


# -- engine mode -----------------------------------------------------------------------------------

def wait_for_user(ask, policy, out, tries=5) -> dict:
    """Prompt until the user settings say accept (the script never edits settings itself)."""
    for _ in range(tries):
        ask(USER_PROMPT + ' ')
        now = policy()
        if now['value'] == 'accept':
            return now
        out(f'Not yet: {now["reason"]}. Check the spelling, quotes and commas, save, then press Enter again.')
    raise GateFailed('crossSessionInbound is still not "accept" in ~/.claude/settings.json')


def watch_release(frame, wire, watch, target, wait_s, since, step=0.25) -> dict:
    """After the user's edit: is the frame that was held delivered now (transcript row or receipt)?"""
    started = time.monotonic()
    while True:
        view = frame_view(frame, wire, watch, target, since=since)
        statuses = [r['status'] for r in view['receipts']]
        released = view['outcome'] == 'delivered' or 'delivered' in statuses
        if released or time.monotonic() - started >= wait_s:
            return {'released': released, 'outcome_now': view['outcome'], 'receipts_after_edit': view['receipts'],
                    'waited_s': round(time.monotonic() - started, 2)}
        time.sleep(step)


def engine_verdict(before, released, after, fresh, self_test) -> str:
    if before != 'held':
        return (f'INCONCLUSIVE: the first frame was {before!r}, not held. Is accept already in effect '
                '(managed policy, or the setting already present)?')
    if self_test:
        if after == 'delivered':
            return ('PASS (self-test): held without the setting, delivered with --settings accept. The script '
                    'works end to end; run it without --self-test for the real gate.')
        return f'FAIL (self-test): with --settings accept the frame was {after!r}.'
    if after == 'delivered':
        tail = (' The message held before the edit was released too.' if released else
                ' The message held before the edit was NOT released (it stays held until it expires).')
        return 'PASS: accept from user settings works WITHOUT restarting the engine (hot reload).' + tail
    if fresh == 'delivered':
        return ('PASS (no hot reload): accept from user settings works only for engines started after the edit. '
                'An existing session may hold messages until the user reopens it.')
    return 'FAIL: accept from user settings is not honoured. Stop and check the effective policy.'


def run_engine_mode(args, paths, ask, out, record):
    proc = Proc(paths.proc_root)
    discovery = ClaudeDiscovery(paths, proc)
    policy = discovery.inbox_policy(None)
    record['mode'] = 'self-test' if args.self_test else 'user'
    record['user_policy_before'] = policy
    if policy['value'] == 'accept' and not args.self_test:
        raise GateRefused(f'crossSessionInbound is already in effect ({policy["reason"]}). Steps (a)-(c) need it '
                          'absent: remove the line, save, run this again; or go on to the desktop mode.')
    exe = Path(args.engine) if args.engine else find_engine(paths)
    record['engine'] = {'path': str(exe), 'version': exe.parent.parent.name,
                        'command_tail': engine_command(exe, False)[1:]}
    wire = Wire(paths.cc_socks_dir)
    record['reply_socket'] = str(wire.path)
    engines = []

    def start(accept_flag, label):
        engine = Engine(exe, paths, accept_flag=accept_flag, label=label, workdir_root=args.workdir)
        engines.append(engine)
        out(f'Starting a throwaway Claude engine ({label}) ...')
        engine.start(args.start_timeout)
        return engine

    def send(engine, n, wait_s, stop, label):
        return send_and_watch(engine.target(), wire, watch_of[engine], gate_text(f'frame {n}', f'PONG{n}'),
                              wait_s=wait_s, stop=stop, result_count=engine.result_count, out=out, label=label)

    watch_of = {}
    try:
        first = start(False, 'engine 1: --setting-sources user, no accept flag')
        watch_of[first] = first.watch()
        frame1, record['before'] = send(first, 1, args.before_wait, stop_on_answer, 'frame 1 (before)')
        released = fresh = None
        if args.self_test:
            first.stop()
            second = start(True, 'engine 2 (self-test): --settings accept')
            watch_of[second] = second.watch()
            _, record['after'] = send(second, 2, args.after_wait, stop_on_turn, 'frame 2 (after)')
        else:
            record['user_policy_after'] = wait_for_user(ask, lambda: discovery.inbox_policy(None), out)
            edited_at = time.monotonic()
            out(f'Watching for up to {args.release_wait:g} s whether frame 1 is released ...')
            record['release'] = watch_release(frame1, wire, watch_of[first], first.target(), args.release_wait,
                                              edited_at)
            released = record['release']['released']
            _, record['after'] = send(first, 2, args.after_wait, stop_on_turn, 'frame 2 (same engine)')
            if record['after']['outcome'] != 'delivered':
                third = start(False, 'engine 3: fresh, started after the edit')
                watch_of[third] = third.watch()
                _, record['fresh'] = send(third, 3, args.after_wait, stop_on_turn, 'frame 3 (fresh engine)')
                fresh = record['fresh']['outcome']
        record['verdict'] = engine_verdict(record['before']['outcome'], released, record['after']['outcome'],
                                           fresh, args.self_test)
    finally:
        record['engines'] = [engine.cleanup() for engine in engines]
        wire.close()
        record['reply_socket_removed'] = not wire.path.exists()
    record['summary'] = [f'User setting before: {policy["value"]} ({policy["source"]})',
                         frame_line('Frame 1, before', record['before'])]
    if 'release' in record:
        record['summary'].append(f'Frame 1 released after the edit: {"yes" if released else "no"}')
    record['summary'].append(frame_line('Frame 2, after', record['after']))
    if 'fresh' in record:
        record['summary'].append(frame_line('Frame 3, fresh engine', record['fresh']))


# -- desktop mode ----------------------------------------------------------------------------------

def run_desktop_mode(args, paths, out, record):
    proc = Proc(paths.proc_root)
    discovery = ClaudeDiscovery(paths, proc)
    session = discovery.session(args.host_session)
    if session is None:
        open_now = [f'{s.host_session_id} "{s.title}"' for s in discovery.live_sessions()]
        raise GateFailed('no open Claude Desktop session with that id. Open now: '
                         + ('; '.join(open_now) or 'none'))
    record['session'] = {'host_session_id': session.host_session_id, 'title': session.title,
                         'status': session.status, 'engine_version': session.engine_version,
                         'permission_mode': session.permission_mode}
    if not is_scratch(session.title):
        raise GateRefused(f"the title {session.title!r} is not exactly 'relay scratch'; the gates only write "
                          "into a task or session titled 'relay scratch'")
    policy = discovery.inbox_policy(session)
    record['policy'] = policy
    if policy['value'] != 'accept' and not args.allow_hold:
        raise GateRefused(f'this session\'s inbox is predicted "{policy["value"]}" ({policy["reason"]}). Add the '
                          'setting first (engine mode), or pass --allow-hold to record what a hold looks like.')
    deadline = time.monotonic() + args.idle_wait
    while session is not None and session.status != 'idle' and time.monotonic() < deadline:
        time.sleep(1)
        session = discovery.session(args.host_session)
    if session is None or session.status != 'idle':
        raise GateFailed('the scratch session is not idle (or closed); let its turn finish and run again')

    def status():
        live = discovery.session(args.host_session)
        return live.status if live else None

    target = Target(session.pid, session.proc_start, session.socket_path, session.session_id, status)
    watch = TranscriptWatch(paths.claude_projects_dir, session.session_id)
    record['transcript_path'] = str(watch.path) if watch.path else None
    wire = Wire(paths.cc_socks_dir)
    try:
        _, view = send_and_watch(target, wire, watch, DESKTOP_TEXT, wait_s=args.watch_wait, stop=stop_on_turn,
                                 proc=proc, check_start=True, out=out, label='frame')
    finally:
        wire.close()
        record['reply_socket_removed'] = not wire.path.exists()
    record['frame'] = view
    visible = view.get('model_visible')
    if visible:
        record['model_visible'] = {'source': visible[0], 'text': visible[1]}
    record['verdict'] = desktop_verdict(view)
    record['summary'] = [frame_line(f'Session "{session.title}" (engine {session.engine_version})', view),
                         f'Inbox policy predicted: {policy["value"]} ({policy["source"]})']
    if visible:
        record['summary'].append(f'Model-visible text from {visible[0]} ({len(visible[1])} chars) '
                                 'saved next to the record')


def desktop_verdict(view) -> str:
    outcome, relay = view['outcome'], view['relay_would_report']
    if outcome == 'delivered':
        unfinished = '' if view.get('turn_done') else ' (the reply turn had not finished when we stopped)'
        verdict = f'PASS: delivered into the idle Desktop session (seen in its transcript){unfinished}.'
    elif outcome == 'held':
        verdict = "HELD: the session's inbox is holding it; the setting is not in effect for this engine."
    else:
        verdict = f'NOT DELIVERED: {outcome}.'
    if relay != outcome:
        verdict += (f" WARNING: the relay's rule (no receipt within {RECEIPT_WAIT_S:g} s means delivered) "
                    f'would have reported {relay!r}.')
    return verdict


# -- entry point -----------------------------------------------------------------------------------

def build_parser():
    parser = argparse.ArgumentParser(prog='g2_claude_accept_probe.py', description=__doc__.split('\n')[0])
    parser.add_argument('--results-dir', type=Path, default=RESULTS_DIR)
    parser.add_argument('--self-test', action='store_true',
                        help='no manual step: restart with --settings accept instead (tests this script only)')
    parser.add_argument('--engine', help='engine binary (default: newest ~/.config/Claude/claude-code/*/*/claude)')
    parser.add_argument('--workdir', help='where the throwaway engine folders go (default: system temp)')
    parser.add_argument('--start-timeout', type=float, default=90.0)
    parser.add_argument('--before-wait', type=float, default=15.0)
    parser.add_argument('--release-wait', type=float, default=20.0)
    parser.add_argument('--after-wait', type=float, default=90.0)
    sub = parser.add_subparsers(dest='mode')
    desktop = sub.add_parser('desktop', help='one frame into a Claude Desktop session titled "relay scratch"')
    desktop.add_argument('--host-session', required=True, help='the session id, local_...')
    desktop.add_argument('--allow-hold', action='store_true', help='send even if the inbox is predicted to hold')
    desktop.add_argument('--idle-wait', type=float, default=60.0)
    desktop.add_argument('--watch-wait', type=float, default=120.0,
                         help='how long to watch the transcript for the delivery and the reply')
    desktop.add_argument('--results-dir', type=Path, default=argparse.SUPPRESS)
    return parser


def main(argv=None, *, paths=None, ask=input, out=print) -> int:
    args = build_parser().parse_args(argv)
    paths = paths or Paths.default()
    desktop = args.mode == 'desktop'
    record = {'gate': 'G2', 'mode': 'desktop' if desktop else None, 'spark-session-relay_version': VERSION,
              'started_at': iso_now()}
    code = EXIT_OK
    try:
        if desktop:
            run_desktop_mode(args, paths, out, record)
        else:
            run_engine_mode(args, paths, ask, out, record)
    except GateRefused as error:
        code, record['refused'] = EXIT_REFUSED, str(error)
    except GateFailed as error:
        code, record['error'] = EXIT_FAILED, str(error)
    except (OSError, EOFError) as error:
        code, record['error'] = EXIT_FAILED, f'{type(error).__name__}: {error}'
    except KeyboardInterrupt:
        code, record['interrupted'] = EXIT_INTERRUPTED, True
    record['finished_at'] = iso_now()
    prefix = 'g2-desktop' if desktop else 'g2'
    path = write_record(args.results_dir, prefix, record)
    if record.get('model_visible'):
        text_path = path.with_name(path.stem + '-model-visible.txt')
        text_path.write_text(record['model_visible']['text'])
        out(f'Model-visible text: {text_path}')
    for line in record.get('summary', []):
        out(line)
    for key in ('refused', 'error'):
        if key in record:
            out(f'{key.upper()}: {record[key]}')
    if 'verdict' in record:
        out(f'VERDICT: {record["verdict"]}')
    out(f'Saved: {path}')
    return code


def _sigterm(_signum, _frame):
    raise KeyboardInterrupt


if __name__ == '__main__':
    signal.signal(signal.SIGTERM, _sigterm)
    sys.exit(main())
