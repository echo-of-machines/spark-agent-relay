"""Claude Desktop Code sessions and their inbox policy, read-only.

A registry file (~/.claude/sessions/<pid>.json) proves nothing on its own: stale files stay
behind. A session is live only after the engine liveness check and an exact two-id join to
Desktop's metadata. Never opens *.key files or transcripts, never connects a socket, and keeps
only the fields it needs from registry, metadata, settings and cmdline.
"""
from collections import Counter
import difflib
import json
import logging
import os
from pathlib import Path
import re
import stat

from spark_agent_relay.config import Paths
from spark_agent_relay.model import ClaudeSession, SavedClaudeSession
from spark_agent_relay.procfs import Proc

log = logging.getLogger(__name__)

RECORD_NAME = re.compile(r'[1-9][0-9]{0,9}\.json')
SAFE_ID = re.compile(r'[A-Za-z0-9][A-Za-z0-9_-]{0,127}')
RECORD_MAX = 256 * 1024
METADATA_MAX = 8 * 1024 * 1024
SETTINGS_MAX = 1024 * 1024
MAX_RECORDS = 4096
STATUSES = ('idle', 'busy', 'waiting')
ENGINE_NAMES = frozenset({'claude', 'claude.exe'})   # Desktop-bundled, native and npm installs
UNTITLED = 'Untitled Claude session'
_DELETED = ' (deleted)'   # the kernel's suffix on /proc/<pid>/exe after the binary was replaced

POLICY_KEY = 'crossSessionInbound'
RANK = {'accept': 0, 'hold': 1, 'refuse': 2}
PROMPTING_MODES = frozenset({'default', 'acceptEdits', 'plan'})
_UNSET = object()


def _read_bytes(path, limit, *, follow=False, owner_only=True):
    """Bounded read of a regular file; never follows a final symlink unless asked, never blocks."""
    flags = os.O_RDONLY | os.O_NONBLOCK | os.O_CLOEXEC | (0 if follow else os.O_NOFOLLOW)
    with os.fdopen(os.open(path, flags), 'rb') as f:
        st = os.fstat(f.fileno())
        if not stat.S_ISREG(st.st_mode):
            raise ValueError('not a regular file')
        if owner_only and st.st_uid != os.getuid():
            raise ValueError('not owned by this user')
        raw = f.read(limit + 1)
    if len(raw) > limit:
        raise ValueError('too large')
    return raw


def _loads(raw):
    """json.loads that reports absurd nesting as ValueError, like any other bad JSON."""
    try:
        return json.loads(raw)
    except RecursionError:
        raise ValueError('JSON nested too deeply') from None


def _read_object(path, limit, **kw) -> dict:
    data = _loads(_read_bytes(path, limit, **kw))
    if not isinstance(data, dict):
        raise ValueError('not a JSON object')
    return data


def _read_record(path) -> dict:
    """The engine rewrites its record in place, so one torn read is retried."""
    try:
        return _read_object(path, RECORD_MAX)
    except json.JSONDecodeError:
        return _read_object(path, RECORD_MAX)


def _meta_row(d: dict) -> dict | None:
    """Only the safe metadata fields, type-checked."""
    host, cli = d.get('sessionId'), d.get('cliSessionId')
    if not (isinstance(host, str) and host and isinstance(cli, str) and cli):
        return None
    last = d.get('lastActivityAt')

    def text(key):
        value = d.get(key)
        return value if isinstance(value, str) else ''

    return {'host': host, 'cli': cli, 'title': text('title'), 'cwd': text('cwd'),
            'last': int(last) if isinstance(last, (int, float)) and not isinstance(last, bool) else 0,
            'archived': d.get('isArchived') is True, 'mode': text('permissionMode')}


def _words(text: str) -> list[str]:
    return re.findall(r'[^\W_]+', text.lower())


def _fuzzy_match(tokens: list[str], haystack: str) -> bool:
    """Every query token is a substring of the text or a close spelling of one of its words."""
    words = _words(haystack)
    joined = ' '.join(words)
    return all(t in joined or difflib.get_close_matches(t, words, n=1, cutoff=0.8) for t in tokens)


def _setting(path) -> object:
    """The crossSessionInbound value of one settings file, or _UNSET. Nothing else is kept."""
    try:
        data = _loads(_read_bytes(path, SETTINGS_MAX, follow=True, owner_only=False))
    except FileNotFoundError:
        return _UNSET
    except (OSError, ValueError):
        log.debug('settings file unreadable or not JSON; ignored')
        return _UNSET
    if not isinstance(data, dict) or POLICY_KEY not in data:
        return _UNSET
    return data[POLICY_KEY]


def _engine_flags(argv: list[str]) -> tuple[str | None, frozenset | None]:
    """(--settings value, --setting-sources set) from an engine cmdline; the last of each wins."""
    found, i = {}, 1
    while i < len(argv) and argv[i] != '--':
        name, eq, value = argv[i].partition('=')
        if name in ('--settings', '--setting-sources'):
            if not eq:
                i += 1
                value = argv[i] if i < len(argv) else ''
            found[name] = value
        i += 1
    sources = found.get('--setting-sources')
    if sources is not None:
        sources = frozenset(s.strip() for s in sources.split(',') if s.strip())
    return found.get('--settings'), sources


class ClaudeDiscovery:
    def __init__(self, paths: Paths, proc: Proc):
        self.paths = paths
        self.proc = proc
        self._meta_cache = {}

    # ---- live sessions -------------------------------------------------------------

    def live_sessions(self) -> list[ClaudeSession]:
        meta = self._metadata()
        found = []
        for path in self._record_files():
            try:
                record = _read_record(path)
            except (OSError, ValueError):
                continue
            if record.get('pid') != int(path.stem):
                continue
            ok, reason = self.verify_engine(record)
            if not ok:
                log.debug('registry %s skipped: %s', path.name, reason)
                continue
            session = self._join(record, path, meta)
            if session is not None:
                found.append(session)
        # A resumed session must have exactly one live engine; two means do not send to either.
        counts = Counter(s.host_session_id for s in found)
        return [s for s in found if counts[s.host_session_id] == 1]

    def session(self, host_session_id: str) -> ClaudeSession | None:
        return next((s for s in self.live_sessions() if s.host_session_id == host_session_id), None)

    def by_engine_pid(self, pid: int) -> ClaudeSession | None:
        return next((s for s in self.live_sessions() if s.pid == pid), None)

    def verify_engine(self, record: dict) -> tuple[bool, str]:
        if record.get('entrypoint') != 'claude-desktop' or record.get('spare') is True:
            return False, 'not a Claude Desktop session'
        pid, sock = record.get('pid'), record.get('messagingSocketPath')
        if type(pid) is not int or pid <= 1 or not isinstance(sock, str) or not sock:
            return False, 'malformed registry record'
        try:
            start, ppid = self.proc.start_time(pid), self.proc.ppid(pid)
        except ProcessLookupError:
            return False, 'pid not alive'
        if start != str(record.get('procStart')):
            return False, 'pid reused (start time differs)'
        if self._engine_version(self.proc.exe(pid)) is None:
            return False, 'exe is not a Claude Desktop engine'
        if not self._started_by_desktop(ppid):
            return False, 'parent is not Claude Desktop'
        return self._check_socket(Path(sock))

    def _started_by_desktop(self, ppid: int) -> bool:
        """The engine's parent is Claude Desktop, or Desktop's own launcher (resources/disclaimer, since the
        2026-11-05 build) whose parent is Claude Desktop. An app upgraded while running still counts."""
        exe = self._app_exe(ppid)
        if exe == self.paths.claude_desktop_launcher:
            try:
                exe = self._app_exe(self.proc.ppid(ppid))
            except ProcessLookupError:
                return False
        return exe == self.paths.claude_desktop_exe

    def _app_exe(self, pid: int) -> Path | None:
        """The process's exe, with the kernel's ' (deleted)' suffix dropped (app upgraded while running)."""
        exe = self.proc.exe(pid)
        if exe is not None and str(exe).endswith(_DELETED):
            return Path(str(exe)[:-len(_DELETED)])
        return exe

    def is_engine_exe(self, exe: Path | None) -> bool:
        """Any Claude Code engine binary, live or not (identity stops its walk there)."""
        if exe is None:
            return False
        if exe.name.removesuffix(' (deleted)') in ENGINE_NAMES:
            return True
        return exe.is_relative_to(self.paths.claude_engine_root)

    def _record_files(self) -> list[Path]:
        try:
            files = [p for p in self.paths.claude_sessions_dir.iterdir() if RECORD_NAME.fullmatch(p.name)]
        except OSError:
            return []
        return sorted(files, key=lambda p: int(p.stem))[:MAX_RECORDS]

    def _engine_version(self, exe: Path | None) -> str | None:
        """'<ver>' when exe is exactly <claude_engine_root>/<ver>/<hash>/claude."""
        if exe is None or not exe.is_relative_to(self.paths.claude_engine_root):
            return None
        parts = exe.relative_to(self.paths.claude_engine_root).parts
        if len(parts) != 3 or parts[2] != 'claude' or '..' in parts:
            return None
        return parts[0]

    def _check_socket(self, sock: Path) -> tuple[bool, str]:
        if sock.parent != self.paths.cc_socks_dir or sock.name in ('', '.', '..'):
            return False, 'socket outside cc-socks'
        uid = os.getuid()
        try:
            dst = sock.parent.lstat()
        except OSError:
            return False, 'socket directory missing'
        if not stat.S_ISDIR(dst.st_mode) or dst.st_uid != uid or dst.st_mode & 0o077:
            return False, 'socket directory is not private (0700)'
        try:
            st = sock.lstat()
        except OSError:
            return False, 'socket missing'
        if not stat.S_ISSOCK(st.st_mode):
            return False, 'not a socket'
        if st.st_uid != uid:
            return False, 'socket owned by another user'
        if stat.S_IMODE(st.st_mode) != 0o600:
            return False, 'socket mode is not 0600'
        return True, ''

    def _join(self, record: dict, path: Path, meta: list[dict]) -> ClaudeSession | None:
        """Exact join on BOTH ids: hostSessionId == metadata sessionId, sessionId == cliSessionId."""
        host, cli = record.get('hostSessionId'), record.get('sessionId')
        if not (isinstance(host, str) and isinstance(cli, str)):
            return None
        rows = [m for m in meta if m['host'] == host and m['cli'] == cli]
        if len(rows) != 1:
            return None
        m = rows[0]
        name, cwd, status = record.get('name'), record.get('cwd'), record.get('status')
        return ClaudeSession(
            host_session_id=host, session_id=cli,
            title=m['title'] or (name if isinstance(name, str) else '') or UNTITLED,
            cwd=m['cwd'] or (cwd if isinstance(cwd, str) else ''),
            status=status if status in STATUSES else 'unknown',  # unreadable: delivered anyway
            pid=record['pid'], proc_start=str(record['procStart']),
            socket_path=Path(record['messagingSocketPath']),
            engine_version=self._engine_version(self.proc.exe(record['pid'])) or '',
            permission_mode=m['mode'], registry_path=path, last_activity_ms=m['last'])

    def _metadata(self) -> list[dict]:
        """Safe fields of every Desktop metadata file, cached by (mtime, size, inode)."""
        rows, cache = [], {}
        for path in sorted(self.paths.claude_metadata_dir.glob('*/*/local_*.json')):
            try:
                st = path.lstat()
                stamp = (st.st_mtime_ns, st.st_size, st.st_ino)
                hit = self._meta_cache.get(path)
                row = hit[1] if hit and hit[0] == stamp else _meta_row(_read_object(path, METADATA_MAX))
            except (OSError, ValueError):
                continue
            cache[path] = (stamp, row)
            if row is not None:
                rows.append(row)
        self._meta_cache = cache
        return rows

    # ---- saved sessions, gone sessions ----------------------------------------------

    def saved_sessions(self, query: str, limit: int = 10) -> list[SavedClaudeSession]:
        """Non-archived metadata without a live engine whose title/folder fuzzily match; newest first."""
        tokens = _words(query or '')
        if not tokens or limit <= 0:
            return []
        live = {s.host_session_id for s in self.live_sessions()}
        best = {}
        for m in self._metadata():
            if m['archived'] or m['host'] in live or not _fuzzy_match(tokens, f"{m['title']} {m['cwd']}"):
                continue
            if m['host'] not in best or m['last'] > best[m['host']]['last']:
                best[m['host']] = m
        rows = sorted(best.values(), key=lambda m: m['last'], reverse=True)[:limit]
        return [SavedClaudeSession(m['host'], m['cli'], m['title'] or UNTITLED, m['cwd'], m['last'])
                for m in rows]

    def gone_for_good(self, host_session_id: str) -> bool:
        """True only when Desktop's own records say the session was archived or deleted. A closed
        session is not gone, and nothing unreadable counts as proof: no pair ends on a guess."""
        if not isinstance(host_session_id, str) or not SAFE_ID.fullmatch(host_session_id):
            return False
        rows = self._metadata()
        mine = [m for m in rows if m['host'] == host_session_id]
        if mine:
            return all(m['archived'] for m in mine)
        if not rows:
            return False            # no readable metadata at all: Desktop moved or hid it; that proves nothing
        # Deleted only if its file is gone too (a file that exists but did not parse may be mid-rewrite).
        return not any(self.paths.claude_metadata_dir.glob(f'*/*/{host_session_id}.json'))

    # ---- inbox policy ---------------------------------------------------------------

    def inbox_policy(self, session: ClaudeSession | None) -> dict:
        """Predict the engine's effective crossSessionInbound. user_settings: ~/.claude/settings.json applies to
        this session; mode: its permission mode, or None."""
        settings_arg, sources = self._live_flags(session)

        def enabled(name):
            return sources is None or name in sources

        def policy(value, source, reason):
            return {'value': value, 'source': source, 'reason': reason, 'user_settings': enabled('user'),
                    'mode': (session.permission_mode or None) if session is not None else None}

        tiers = (('policy', self._managed_values()),
                 ('flag', [self._flag_value(session, settings_arg)]),
                 ('user', [_setting(self.paths.claude_user_settings)] if enabled('user') else []))
        value = source = None
        invalid = False
        for name, found in tiers:
            found = [v for v in found if v is not _UNSET]
            good = [v for v in found if isinstance(v, str) and v in RANK]
            invalid |= len(good) != len(found)
            if value is None and good:
                value, source = max(good, key=RANK.get), name    # managed drop-ins: strictest wins

        # Repo settings (the session folder's .claude) may only make it stricter.
        cwd = Path(session.cwd) if session is not None and session.cwd else None
        if cwd is not None and cwd.is_absolute():
            for name, filename in (('local', 'settings.local.json'), ('project', 'settings.json')):
                v = _setting(cwd / '.claude' / filename) if enabled(name) else _UNSET
                if v is _UNSET:
                    continue
                if not (isinstance(v, str) and v in RANK):
                    invalid = True
                elif RANK[v] > RANK[value or 'accept']:
                    value, source = v, 'repo'

        if invalid and value != 'refuse':
            return policy('hold', 'invalid', 'a settings file has an invalid crossSessionInbound value, '
                                              'so Claude holds relay messages')
        if value is None:
            if session is not None and session.permission_mode in PROMPTING_MODES:
                return policy('accept', 'default', 'crossSessionInbound is not set and this session asks '
                                                    'for permissions, so Claude delivers relay messages')
            return policy('hold', 'default', 'crossSessionInbound is not set and this permission mode '
                                              'does not predict automatic delivery')
        where = {'policy': 'managed policy sets', 'flag': "this session's --settings flag sets",
                 'user': 'user settings set', 'repo': "this project's .claude settings tighten"}[source]
        return policy(value, source, f'{where} crossSessionInbound to {value}')

    @property
    def _dropin_dir(self) -> Path:
        return self.paths.managed_settings.parent / 'managed-settings.d'

    def _dropin_files(self) -> list[Path]:
        try:
            return sorted(p for p in self._dropin_dir.iterdir()
                          if p.suffix == '.json' and not p.name.startswith('.'))
        except OSError:
            return []

    def _managed_values(self) -> list:
        return [_setting(p) for p in (self.paths.managed_settings, *self._dropin_files())]

    def _live_flags(self, session: ClaudeSession | None) -> tuple[str | None, frozenset | None]:
        """--settings / --setting-sources of the session's engine, if it is still that engine."""
        if session is None:
            return None, None
        try:
            if self.proc.start_time(session.pid) != session.proc_start:
                return None, None
        except ProcessLookupError:
            return None, None
        return _engine_flags(self.proc.cmdline(session.pid))

    def _flag_value(self, session: ClaudeSession | None, arg: str | None) -> object:
        """--settings is inline JSON or a settings file path (relative to the session folder)."""
        if not arg or not arg.strip():
            return _UNSET
        text = arg.strip()
        if text.startswith('{'):
            try:
                data = _loads(text)
            except ValueError:
                return _UNSET
            return data.get(POLICY_KEY, _UNSET) if isinstance(data, dict) else _UNSET
        path = Path(text)
        if not path.is_absolute():
            if session is None or not Path(session.cwd).is_absolute():
                return _UNSET
            path = Path(session.cwd) / path
        return _setting(path)
