"""Spark Session Relay v3 paths and constants. Standard library only.

Every path the relay touches is a field of Paths so tests can point the whole
relay at a temporary tree (Paths.for_test). Nothing here performs IO.
"""
from dataclasses import dataclass
import os
from pathlib import Path

VERSION = '3.3.1'

# Delivery
CONFIRM_WINDOW_S = 20          # CLI waits this long for a first outcome
RECEIPT_WAIT_S = 3.0           # after a Claude frame write: a refusal receipt within this means not delivered
DUP_WINDOW_S = 300             # same sender+pair+text (sha256) within this window = accidental repeat
BODY_MAX_BYTES = 200 * 1024    # UTF-8 bytes of the agent's text
CLAUDE_FRAME_MAX_BYTES = 512 * 1024
REPLY_SOCKET_LINE_MAX = 4 * 1024 * 1024
REPLY_SOCKET_MAX_CONN = 32
CLAUDE_POLL_S = 1.0            # registry poll while waiting for idle
CLAUDE_SEND_GAP_S = 1.0        # min gap between frames to one Claude session
CODEX_POLL_MIN_S = 5.0
CODEX_POLL_MAX_S = 30.0
CODEX_IPC_CONCURRENCY = 4
CODEX_REQUEST_TIMEOUT_S = 10.0
CODEX_START_TURN_TIMEOUT_S = 30.0
READINESS_TIMEOUT_S = 60.0     # bound on one whole readiness check (a Codex one is owner discovery + snapshot,
                               # each up to a 10 s write + 11 s reply); past it the answer is 'unknown'

# Board
BOARD_HOST = '127.0.0.1'
BOARD_PORT = 7789
BOARD_ALLOWED_HOSTS = ('127.0.0.1:7789', 'localhost:7789')

# Exit codes
EXIT_OK = 0
EXIT_RULES = 2
EXIT_NOT_DELIVERED = 3
EXIT_UNCERTAIN = 4
EXIT_UNAVAILABLE = 5
EXIT_NOT_ALLOWED = 6

SYSTEMD_UNIT = 'spark-session-relay'


@dataclass(frozen=True)
class Paths:
    home: Path
    runtime_dir: Path                      # /run/user/<uid>
    state_dir: Path                        # ~/.local/state/spark-session-relay
    proc_root: Path = Path('/proc')
    shared_tmp_root: Path = Path('/tmp/spark-session-relay')
    managed_settings: Path = Path('/etc/claude-code/managed-settings.json')
    claude_desktop_exe: Path = Path('/usr/lib/claude-desktop/claude-desktop')
    claude_desktop_launcher: Path = Path('/usr/lib/claude-desktop/resources/disclaimer')   # starts engines (2026-11-05 build)
    chatgpt_exe: Path = Path('/usr/lib/chatgpt/ChatGPT')
    codex_exe: Path = Path('/usr/lib/chatgpt/resources/codex')
    chatgpt_metadata: Path = Path('/usr/lib/chatgpt/resources/linux-package-metadata.json')

    antigravity_exe: Path = Path('/opt/google-antigravity/antigravity')
    antigravity_server: Path = Path('/opt/google-antigravity/resources/bin/language_server')

    @property
    def antigravity_socket(self): return self.runtime_dir / 'spark-session-relay-antigravity.sock'
    @property
    def antigravity_db(self): return self.home / '.gemini/antigravity/conversation_summaries.db'

    # relay-owned
    @property
    def journal_dir(self): return self.state_dir / 'journal'
    @property
    def logs_dir(self): return self.state_dir / 'logs'
    @property
    def cache_file(self): return self.state_dir / 'pairs.json'
    @property
    def meta_file(self): return self.state_dir / 'meta.json'       # last verified codex version etc.
    @property
    def pause_flag(self): return self.state_dir / 'paused'
    @property
    def close_notice(self): return self.state_dir / 'monitor-close-notice.json'
    @property
    def relay_runtime(self): return self.runtime_dir / 'spark-session-relay'
    @property
    def api_socket(self): return self.relay_runtime / 'api.sock'
    @property
    def lock_file(self): return self.relay_runtime / 'lock'
    @property
    def cc_socks_dir(self): return self.runtime_dir / 'cc-socks'
    @property
    def reply_socket(self): return self.cc_socks_dir / 'spark-session-relay.sock'

    # Claude sources (read-only)
    @property
    def claude_sessions_dir(self): return self.home / '.claude' / 'sessions'
    @property
    def claude_projects_dir(self): return self.home / '.claude' / 'projects'
    @property
    def claude_metadata_dir(self): return self.home / '.config' / 'Claude' / 'claude-code-sessions'
    @property
    def claude_engine_root(self): return self.home / '.config' / 'Claude' / 'claude-code'
    @property
    def claude_user_settings(self): return self.home / '.claude' / 'settings.json'

    # Codex sources (read-only)
    @property
    def codex_home(self): return self.home / '.codex'
    @property
    def codex_state_db(self): return self.codex_home / 'state_5.sqlite'
    @property
    def codex_ipc_socket(self): return self.codex_home / 'ipc' / 'ipc.sock'

    @classmethod
    def default(cls):
        home = Path.home()
        runtime = Path(os.environ.get('XDG_RUNTIME_DIR') or f'/run/user/{os.getuid()}')
        state = Path(os.environ.get('XDG_STATE_HOME') or home / '.local' / 'state') / 'spark-session-relay'
        return cls(home=home, runtime_dir=runtime, state_dir=state)

    @classmethod
    def for_test(cls, root):
        """Everything under one temporary directory; system paths too."""
        root = Path(root)
        return cls(home=root / 'home', runtime_dir=root / 'run', state_dir=root / 'state',
                   proc_root=root / 'proc', shared_tmp_root=root / 'tmp-spark-session-relay',
                   managed_settings=root / 'etc' / 'managed-settings.json',
                   claude_desktop_exe=root / 'usr/lib/claude-desktop/claude-desktop',
                   claude_desktop_launcher=root / 'usr/lib/claude-desktop/resources/disclaimer',
                   chatgpt_exe=root / 'usr/lib/chatgpt/ChatGPT',
                   codex_exe=root / 'usr/lib/chatgpt/resources/codex',
                   antigravity_exe=root / 'opt/google-antigravity/antigravity',
                   antigravity_server=root / 'opt/google-antigravity/resources/bin/language_server',
                   chatgpt_metadata=root / 'usr/lib/chatgpt/resources/linux-package-metadata.json')
