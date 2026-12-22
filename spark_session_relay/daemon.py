"""relayd, the Spark Session Relay daemon: python3 -m spark_session_relay.daemon [--diagnose] [--foreground].

main() scrubs agent variables from the environment, refuses to run inside an agent app or a
sandbox, and takes the single-instance lock. run() then has build() wire every part, and
Relayd.start() brings them up in this order: the transports (with the reply socket),
restart recovery, the API socket, the board, the 30 s upkeep tick. SIGTERM and SIGINT stop it
cleanly. A journal that cannot be trusted gives a degraded relay rather than a crash (and so no
auto-start loop): the API answers every command with exit 5 and the reason, the board shows it.
"""
import argparse
import asyncio
import errno
import fcntl
import logging
import logging.handlers
import os
import platform
import re
import signal
import socket
import stat
import subprocess
import sys
import tempfile
import time
from pathlib import Path

import aiohttp
from aiohttp import web

from spark_session_relay import texts
from spark_session_relay.api import build_api_app, error_site, start_api
from spark_session_relay.board import BoardEvents, build_board_app
from spark_session_relay.antigravity.transport import AntigravityTransport
from spark_session_relay.claude.discovery import ClaudeDiscovery
from spark_session_relay.claude.transport import ClaudeTransport
from spark_session_relay.codex.ipc import CodexIPCClient
from spark_session_relay.codex.transport import CodexTransport
from spark_session_relay.config import BOARD_HOST, BOARD_PORT, BODY_MAX_BYTES, EXIT_OK, EXIT_UNAVAILABLE, VERSION, Paths
from spark_session_relay.dispatch import Dispatcher
from spark_session_relay.identity import IdentityResolver
from spark_session_relay.model import Caller, Side
from spark_session_relay.procfs import Proc
from spark_session_relay.service import RelayService, Result
from spark_session_relay.store import Store, StoreCorrupt

log = logging.getLogger(__name__)

EXIT_REFUSED = 3                 # Started inside an agent app or a sandbox
TICK_S = 30.0
LOG_NAME = 'relayd.log'
LOG_BACKUPS = 14                 # daily files kept
BOARD_SHUTDOWN_S = 1.0
STORE_OPEN_TRIES = 3             # an OSError at start (a full disk, an I/O hiccup) is tried this often
STORE_RETRY_S = 1.0              # apart, before relayd runs degraded
NOTIFY_OFF_FILE = 'notifications-off'      # in the state folder: the user's off switch
RESTART_HINT = ('Once that is fixed, the user restarts Spark Session Relay with `systemctl --user stop spark-session-relay`; '
                'the next spark-session-relay call (or the Spark Session Relay shortcut) starts it again')
SCRUB_PREFIXES = ('CLAUDE_', 'CLAUDECODE', 'CODEX_', 'OPENAI', 'ANTHROPIC')
OVERRIDES = frozenset({'proc', 'discovery', 'claude', 'codex', 'identity', 'notifier', 'clock', 'sleep',
                       'events', 'board_host', 'board_port', 'tick_s', 'pid'})
_DELETED = ' (deleted)'          # the kernel's suffix on /proc/<pid>/exe after the binary was replaced
_JOURNAL_FILE = re.compile(r'journal (\S+?)\.jsonl')


# ---- step 1 and 2: environment and self-check ------------------------------------------------------

def scrub_env(environ) -> list[str]:
    """Drop every CLAUDE_*/CODEX_*/OPENAI*/ANTHROPIC* variable (and CLAUDECODE); returns their names."""
    names = sorted(name for name in environ if name.startswith(SCRUB_PREFIXES))
    for name in names:
        del environ[name]
    return names


def refusal(paths: Paths, proc: Proc, pid: int) -> str | None:
    """Why relayd must not run as `pid`, or None. A relay started inside an agent app or a sandbox
    would live in that app's scope and lose the access it needs."""
    flags = _status_flags(paths.proc_root / 'self' / 'status')
    if flags is None:
        return 'it cannot read its own process status'
    if flags.get('Seccomp', '0') != '0':
        return 'it runs under a seccomp filter (a sandbox)'
    if flags.get('NoNewPrivs', '0') != '0':
        return 'it runs with NoNewPrivs set (a sandbox)'
    chain = proc.ancestors(pid)
    if not chain:
        return 'it cannot read its own process tree'
    claude = ClaudeDiscovery(paths, proc)
    for ancestor in chain:
        runtime = _runtime(paths, proc, claude, ancestor)
        if runtime:
            return f'it was started from inside {runtime}'
    return None


def _status_flags(path: Path) -> dict | None:
    try:
        lines = path.read_text().splitlines()
    except (OSError, UnicodeDecodeError):
        return None
    flags = {}
    for line in lines:
        key, sep, value = line.partition(':')
        if sep and key in ('Seccomp', 'NoNewPrivs'):
            flags[key] = value.strip()
    return flags


def _runtime(paths: Paths, proc: Proc, claude: ClaudeDiscovery, pid: int) -> str | None:
    """Which agent runtime `pid` is (the four kinds identity stops at), or None."""
    exe = proc.exe(pid)
    if exe is None:
        return None
    if str(exe).endswith(_DELETED):
        exe = Path(str(exe)[:-len(_DELETED)])
    if claude.is_engine_exe(exe):
        return 'a Claude Code session'
    if exe.name == 'codex' or exe == paths.codex_exe:
        return 'the Codex app-server' if 'app-server' in proc.cmdline(pid) else 'a codex process'
    if exe.name in ('agy', 'language_server', 'antigravity'):
        return 'Antigravity'
    if exe == paths.chatgpt_exe:
        return 'the ChatGPT app'
    if exe == paths.claude_desktop_exe:
        return 'the Claude Desktop app'
    return None


# ---- step 3: the lock -----------------------------------------------------------------------------

def _private_dir(path: Path) -> None:
    """Create `path` with mode 0700, or check that an existing one is a real folder of this user."""
    path.mkdir(mode=0o700, parents=True, exist_ok=True)
    info = path.lstat()
    if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.getuid():
        raise PermissionError(f'{path.name} is not a private folder of this user')
    if stat.S_IMODE(info.st_mode) != 0o700:
        os.chmod(path, 0o700)


def take_lock(paths: Paths) -> int | None:
    """Hold relayd's single-instance lock (flock on paths.lock_file) and return its fd, or None when
    another relayd holds it. Files in the runtime folder may be replaced only while holding it."""
    _private_dir(paths.relay_runtime)
    fd = os.open(paths.lock_file, os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW | os.O_CLOEXEC, 0o600)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        os.close(fd)
        return None
    except BaseException:
        os.close(fd)
        raise
    os.ftruncate(fd, 0)
    os.write(fd, f'{os.getpid()}\n'.encode())        # for the user; nothing reads it
    return fd


def _remove_stale(path: Path) -> None:
    """Unlink a leftover socket file (anything at that name but a folder). Only under the lock."""
    try:
        if not stat.S_ISDIR(path.lstat().st_mode):
            path.unlink()
    except FileNotFoundError:
        pass


# ---- logging and notifications --------------------------------------------------------------------

def setup_logging(paths: Paths):
    """spark_session_relay.* logs go to logs_dir/relayd.log, rotated daily with 14 kept; to stderr (the systemd
    journal) when that file cannot be used. Returns a function that undoes this."""
    logger = logging.getLogger('spark_session_relay')
    try:
        _private_dir(paths.state_dir)
        _private_dir(paths.logs_dir)
        file = paths.logs_dir / LOG_NAME
        os.close(os.open(file, os.O_WRONLY | os.O_CREAT | os.O_APPEND | os.O_NOFOLLOW | os.O_CLOEXEC, 0o600))
        handler = logging.handlers.TimedRotatingFileHandler(file, when='midnight', backupCount=LOG_BACKUPS,
                                                            encoding='utf-8')
        fallback = None
    except OSError as error:
        handler, fallback = logging.StreamHandler(sys.stderr), type(error).__name__
    handler.setFormatter(logging.Formatter('%(asctime)s %(levelname)s %(name)s: %(message)s'))
    old_level = logger.level
    logger.addHandler(handler)
    logger.setLevel(logging.INFO)
    if fallback:
        log.warning('cannot write %s (%s); logging to stderr', LOG_NAME, fallback)

    def undo() -> None:
        logger.removeHandler(handler)
        logger.setLevel(old_level)
        handler.close()
    return undo


def desktop_notify(title: str, body: str) -> None:
    """the user's desktop notification (titles only, never message text). Never waits for it."""
    subprocess.Popen(['notify-send', '--app-name=Spark Session Relay', title, body], stdin=subprocess.DEVNULL,
                     stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, start_new_session=True)


def notify_off_flag(paths: Paths) -> Path:
    """While this file exists, the user gets no desktop notifications."""
    return paths.state_dir / NOTIFY_OFF_FILE


def gated_notifier(paths: Paths, send=None):
    """desktop_notify unless the off-switch file exists; checked at every notification, so creating or
    removing the file takes effect at once, without a restart."""
    flag = notify_off_flag(paths)

    def notify(title: str, body: str) -> None:
        if not flag.exists():
            (send or desktop_notify)(title, body)
    return notify


# ---- degraded mode --------------------------------------------------------------------------------

def _board_reason(reason: str) -> str:
    """The board and agents name a journal by its pair's 4-character short id, never the full id."""
    return _JOURNAL_FILE.sub(lambda m: f'journal of pair {m[1].replace("-", "")[:4]}', reason)


def _write_check(folder: Path) -> None:
    """Write and remove a small file in `folder` (raises OSError when that is not possible)."""
    fd, probe = tempfile.mkstemp(prefix='.write-check-', dir=folder)
    try:
        os.write(fd, b'ok')
    finally:
        os.close(fd)
        os.unlink(probe)


def _os_problem(error: OSError) -> str:
    """'ENOSPC: No space left on device — the disk is full': the errno name and text, not just a type."""
    name = errno.errorcode.get(error.errno) if isinstance(error.errno, int) else None
    text = error.strerror or str(error) or 'no details'
    where = f' ({error.filename})' if error.filename else ''
    full = ' — the disk is full' if error.errno == errno.ENOSPC else ''
    return f'{name or type(error).__name__}: {text}{where}{full}'


def _open_store(paths: Paths, clock) -> tuple[Store | None, str | None]:
    """The journal-backed Store, or the reason relayd must run degraded.
    A journal that cannot be trusted degrades at once; an OSError (a full disk, a passing I/O error)
    is tried STORE_OPEN_TRIES times first, so a brief glitch at start does not degrade the relay."""
    for attempt in range(1, STORE_OPEN_TRIES + 1):
        store = Store(paths, clock=clock)
        step = f'opening the state folder {paths.state_dir}'
        try:
            store.open()
            step = f'writing a test file in {paths.journal_dir}'
            _write_check(paths.journal_dir)
        except StoreCorrupt as error:
            log.error('the journal cannot be trusted, running degraded: %s', error.reason)
            return None, _board_reason(error.reason)
        except OSError as error:
            problem = f'{step} failed with {_os_problem(error)}'
            if attempt < STORE_OPEN_TRIES:
                log.warning('the state folder is not usable (try %d of %d): %s; trying again',
                            attempt, STORE_OPEN_TRIES, problem)
                time.sleep(STORE_RETRY_S)          # nothing is served yet: blocking here is harmless
                continue
            log.error('the state folder is not usable, running degraded: %s', problem)
            return None, f'the state folder is not usable: {problem}'
        return store, None


class DegradedService:
    """Stands in for RelayService when the journal cannot be trusted or the state folder is not usable:
    every command gets exit 5 with the reason and how the user restarts Spark Session Relay, and the board shows it."""

    def __init__(self, paths: Paths, reason: str, clock=time.time):
        self.paths = paths
        self.degraded = f'{reason}. {RESTART_HINT}'      # it never heals itself: a restart is needed
        self.up_since = clock()
        self.on_change = None

    async def handle(self, caller: Caller, op: str, args: dict, req_id: str | None) -> Result:
        return Result(EXIT_UNAVAILABLE, 'degraded', texts.done(
            f'Spark Session Relay is running in a degraded mode and cannot carry messages: {self.degraded}.',
            next_step='tell the user that Spark Session Relay is degraded and pass on the reason above; do not retry, '
                      'and do not restart Spark Session Relay yourself.'))

    async def tick(self) -> None:
        """Nothing to keep up while degraded."""

    def snapshot(self) -> dict:
        return {'relay': {'version': VERSION, 'up_since': self.up_since, 'paused': self.paths.pause_flag.exists(),
                          'degraded': self.degraded},
                'claude_inbox': {'configured': 'unknown', 'reason': 'not checked while Spark Session Relay is degraded',
                                 'scope_note': ''},
                'codex': {'reachable': False, 'warning': 'not checked while Spark Session Relay is degraded'},
                'pairs': []}


class AnyCaller:
    """The degraded relay's identity step: nothing will be done, so callers need not be told apart."""

    def resolve(self, pid: int, op: str) -> Caller:
        return Caller(None, None, 'unknown', pid)


# ---- the running relay ----------------------------------------------------------------------------

class Relayd:
    """relayd's wired parts. Whoever starts it holds the daemon lock: start() replaces a stale api.sock."""

    def __init__(self, paths: Paths, *, service, resolver, events: BoardEvents, transports: dict | None = None,
                 dispatcher: Dispatcher | None = None, board_host: str = BOARD_HOST, board_port: int = BOARD_PORT,
                 tick_s: float = TICK_S, sleep=asyncio.sleep):
        self.paths = paths
        self.service = service
        self.resolver = resolver
        self.events = events
        self.transports = transports or {}
        self.dispatcher = dispatcher
        self.board_host, self.board_port = board_host, board_port
        self.tick_s = tick_s
        self.sleep = sleep
        self.api_runner = None
        self.board_runner = None
        self.board_address = None              # (host, port) actually bound
        self._board_failing = False            # the bind failure is logged once, not at every retry
        self._tick = None

    async def start(self) -> None:
        """The transports (the reply socket), recovery, the API, the board; then the tick."""
        for side, transport in self.transports.items():
            try:
                await transport.start()
            except Exception as error:
                log.error('the %s transport did not start: %s', side.value, type(error).__name__)
        if self.dispatcher is not None:
            self.dispatcher.recover()
        _remove_stale(self.paths.api_socket)
        app = build_api_app(self.service, self.resolver, on_change=self.events.publish)
        self.api_runner = await start_api(app, self.paths.api_socket)
        await self._start_board()
        self._tick = asyncio.get_running_loop().create_task(self._ticks())

    async def _start_board(self) -> None:
        """A busy board port is logged, not fatal: agents need the API more than the user needs the page.
        Every upkeep tick retries if the port was busy.
        The port is bound before the board app exists, because cleaning
        up a board app runs its shutdown hook, which closes the shared change stream for good."""
        try:
            family = socket.getaddrinfo(self.board_host, self.board_port, type=socket.SOCK_STREAM)[0][0]
            sock = socket.create_server((self.board_host, self.board_port), family=family)
        except OSError as error:
            if not self._board_failing:
                log.error('status board not started on port %s: %s; retrying every %g s', self.board_port,
                          errno.errorcode.get(error.errno or 0, type(error).__name__), self.tick_s)
                self._board_failing = True
            return
        runner = web.AppRunner(build_board_app(self.service.snapshot, self.events), access_log=None,
                               shutdown_timeout=BOARD_SHUTDOWN_S)
        try:
            await runner.setup()
            await web.SockSite(runner, sock).start()
        except BaseException:
            sock.close()
            await runner.cleanup()
            raise
        self.board_runner, self.board_address = runner, runner.addresses[0][:2]
        if self._board_failing:
            log.info('status board up on %s:%s', *self.board_address)
            self._board_failing = False

    async def _ticks(self) -> None:
        while True:
            await self.sleep(self.tick_s)
            if self.board_runner is None:
                try:
                    await self._start_board()
                except Exception as error:
                    log.error('status board retry failed: %s at %s', type(error).__name__, error_site(error))
            try:
                await self.service.tick()
            except Exception as error:
                log.error('upkeep tick failed: %s at %s', type(error).__name__, error_site(error))

    async def stop(self) -> None:
        """Undo start() in reverse order. Safe after a partial start, and twice."""
        if self._tick is not None:
            self._tick.cancel()
            await asyncio.gather(self._tick, return_exceptions=True)
            self._tick = None
        if self.api_runner is not None:
            for site in list(self.api_runner.sites):
                await site.stop()                          # no new requests
        if self.dispatcher is not None:
            await self.dispatcher.stop()                   # requests waiting for a first outcome get it now
        for runner in (self.api_runner, self.board_runner):
            if runner is not None:
                await runner.cleanup()
        self.api_runner = self.board_runner = None
        for side, transport in self.transports.items():
            try:
                await transport.stop()
            except Exception as error:
                log.error('the %s transport did not stop cleanly: %s', side.value, type(error).__name__)
        _remove_stale(self.paths.api_socket)


def build(paths: Paths, *, overrides: dict | None = None) -> Relayd:
    """Wire relayd. `overrides` (for tests) may replace any of OVERRIDES; 'pid' is read by main() only."""
    o = dict(overrides or {})
    unknown = sorted(set(o) - OVERRIDES)
    if unknown:
        raise ValueError(f'unknown overrides: {unknown}')
    clock, sleep = o.get('clock', time.time), o.get('sleep', asyncio.sleep)
    events = o['events'] if 'events' in o else BoardEvents()
    common = dict(events=events, board_host=o.get('board_host', BOARD_HOST), board_port=o.get('board_port', BOARD_PORT),
                  tick_s=o.get('tick_s', TICK_S), sleep=sleep)
    store, reason = _open_store(paths, clock)
    if store is None:
        return Relayd(paths, service=DegradedService(paths, reason, clock), resolver=AnyCaller(), **common)
    proc = o['proc'] if 'proc' in o else Proc(paths.proc_root)
    discovery = o['discovery'] if 'discovery' in o else ClaudeDiscovery(paths, proc)
    claude = o['claude'] if 'claude' in o else ClaudeTransport(paths, discovery, clock=clock, sleep=sleep)
    codex = o['codex'] if 'codex' in o else CodexTransport(paths, CodexIPCClient(paths.codex_ipc_socket))
    transports = {Side.CLAUDE: claude, Side.CODEX: codex,
                  Side.ANTIGRAVITY: AntigravityTransport(paths)}
    # The dispatcher takes each transport's late receipts (on_receipt); the service its first-message hook.
    dispatcher = Dispatcher(store, transports, sleep=sleep, notify=events.publish, paused=paths.pause_flag.exists)
    service = RelayService(paths, store, dispatcher, discovery, codex, clock=clock,
                           notifier=o['notifier'] if 'notifier' in o else gated_notifier(paths))
    service.on_change = events.publish
    service.viewers = lambda: events.stream_count          # a new board tab gets a fresh Codex list next tick
    claude.on_native_reply = service.on_native_reply
    resolver = o['identity'] if 'identity' in o else IdentityResolver(paths, proc, discovery,
                                                                      codex_row=codex.task_row)
    return Relayd(paths, service=service, resolver=resolver, transports=transports, dispatcher=dispatcher, **common)


def _read_reply_copy(path: Path) -> str:
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, 'rb') as stream:
        info = os.fstat(stream.fileno())
        if not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o077:
            raise ValueError('the reply copy must be a private regular file owned by this user')
        raw = stream.read(BODY_MAX_BYTES + 1)
    if len(raw) > BODY_MAX_BYTES:
        raise ValueError('the reply copy exceeds the message size limit')
    return raw.decode('utf-8')


async def run(paths: Paths, *, overrides: dict | None = None, stop: asyncio.Event | None = None,
              signals: bool = True, restore_queued: tuple[str, str] | None = None) -> None:
    """Build relayd and keep it up until `stop` is set (SIGTERM and SIGINT set it). The caller holds
    the daemon lock (take_lock)."""
    stop = asyncio.Event() if stop is None else stop
    relay = build(paths, overrides=overrides)
    if restore_queued is not None:
        if relay.dispatcher is None:
            raise ValueError('the relay could not recover the queue')
        msg_id, file = restore_queued
        relay.dispatcher.restore_queued(msg_id, _read_reply_copy(Path(file)))
    loop = asyncio.get_running_loop()
    caught = (signal.SIGTERM, signal.SIGINT) if signals else ()
    for sig in caught:
        loop.add_signal_handler(sig, stop.set)
    try:
        await relay.start()
        log.info('relayd %s up, pid %d%s', VERSION, os.getpid(), ' (degraded)' if relay.service.degraded else '')
        await stop.wait()
        log.info('relayd stopping')
    finally:
        await relay.stop()
        for sig in caught:
            loop.remove_signal_handler(sig)
        log.info('relayd stopped')


# ---- --diagnose -----------------------------------------------------------------------------------

async def diagnose(paths: Paths, *, overrides: dict | None = None) -> dict:
    """A read-only health report for the user: never takes the lock, binds, or writes anything."""
    o = dict(overrides or {})
    proc = o['proc'] if 'proc' in o else Proc(paths.proc_root)
    discovery = o['discovery'] if 'discovery' in o else ClaudeDiscovery(paths, proc)
    codex = o['codex'] if 'codex' in o else CodexTransport(paths, CodexIPCClient(paths.codex_ipc_socket))
    sessions = discovery.live_sessions()
    policy = discovery.inbox_policy(None)
    await codex.start()
    try:
        try:
            tasks = await codex.tasks()
            held = sum(1 for task in tasks if task.held)
            queueable = sum(1 for task in tasks if task.queueable)
        except Exception as error:
            held = queueable = f'unknown ({type(error).__name__})'
        version = codex.version_status()
    finally:
        await codex.stop()
    ag = AntigravityTransport(paths)
    await ag.refresh()
    journals = paths.journal_dir
    flag = notify_off_flag(paths)
    return {
        'relay_version': VERSION,
        'python': platform.python_version(),
        'aiohttp': aiohttp.__version__,
        'relay': await _relay_state(paths.api_socket),
        'state_dir': str(paths.state_dir),
        'journals': len(list(journals.glob('*.jsonl'))) if journals.is_dir() else 0,
        'paused': paths.pause_flag.exists(),
        'claude_engine_versions': ', '.join(sorted({s.engine_version for s in sessions})) or 'none running',
        'claude_sessions': len(sessions),
        'claude_inbox': ('depends on session permission mode (crossSessionInbound unset)'
                         if policy.get('source') == 'default' else
                         f"{policy.get('value')} (source: {policy.get('source')}): {policy.get('reason', '')}"),
        'codex_reachable': bool(version.get('reachable')),
        'codex_installed': version.get('installed') or 'unknown',
        'codex_last_verified': version.get('last_verified') or 'none yet',
        'codex_warning': version.get('warning') or 'none',
        'codex_held_tasks': held,
        'codex_queueable_tasks': queueable,
        'antigravity_helper': 'online' if ag.online else 'offline',
        'antigravity_sessions': len(ag.cached) if ag.online else 'unknown',
        'desktop_notifications': f'off ({flag} exists)' if flag.exists() else f'on (create {flag} to switch them off)',
    }


async def _relay_state(path: Path) -> str:
    """From GET /v1/ping, which changes nothing: 'running', 'running (degraded: …)' or 'not running'."""
    try:
        async with aiohttp.ClientSession(connector=aiohttp.UnixConnector(path=str(path)),
                                         timeout=aiohttp.ClientTimeout(total=2)) as session:
            async with session.get('http://localhost/v1/ping') as response:
                answer = await response.json()
    except (aiohttp.ClientError, OSError, TimeoutError, ValueError):
        return 'not running'
    if not isinstance(answer, dict) or answer.get('result') != 'pong':
        return 'not answering correctly'
    degraded = (answer.get('data') or {}).get('degraded')
    return f'running (degraded: {degraded})' if degraded else 'running'


# ---- entry point ----------------------------------------------------------------------------------

def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog='python3 -m spark_session_relay.daemon', description='Spark Session Relay daemon (relayd).')
    parser.add_argument('--diagnose', action='store_true', help='print a read-only health report and exit')
    parser.add_argument('--foreground', action='store_true',
                        help='run in the foreground (the default: systemd-run supervises relayd)')
    parser.add_argument('--restore-queued', nargs=2, metavar=('MESSAGE_ID', 'PRIVATE_FILE'),
                        help='restore an exact copy of one untouched reply when restarting')
    return parser


def main(argv=None, *, paths: Paths | None = None, overrides: dict | None = None, environ=None,
         stdout=None, stderr=None) -> int:
    """Run relayd (or --diagnose) and return the exit code."""
    args = build_parser().parse_args(argv)
    out = sys.stdout if stdout is None else stdout
    err = sys.stderr if stderr is None else stderr
    scrub_env(os.environ if environ is None else environ)
    paths = Paths.default() if paths is None else paths
    if args.diagnose:
        for key, value in asyncio.run(diagnose(paths, overrides=overrides)).items():
            print(f'{key}: {value}', file=out)
        return EXIT_OK
    undo = setup_logging(paths)
    try:
        return _serve(paths, dict(overrides or {}), out, err, restore_queued=args.restore_queued)
    finally:
        undo()


def _serve(paths: Paths, overrides: dict, out, err, *, restore_queued=None) -> int:
    proc = overrides['proc'] if 'proc' in overrides else Proc(paths.proc_root)
    why = refusal(paths, proc, overrides.get('pid', os.getpid()))
    if why:
        log.error('relayd refuses to run: %s', why)
        print(f'Spark Session Relay refuses to run here: {why}. Start it with spark-session-relay or the Spark Session Relay shortcut.', file=err)
        return EXIT_REFUSED
    try:
        lock = take_lock(paths)
    except OSError as error:
        log.error('cannot take the relay lock: %s', type(error).__name__)
        print(f'Spark Session Relay cannot take its lock ({type(error).__name__}).', file=err)
        return EXIT_UNAVAILABLE
    if lock is None:
        log.info('another relayd holds the lock; this one exits')
        print('Spark Session Relay is already running.', file=out)
        return EXIT_OK
    try:
        asyncio.run(run(paths, overrides=overrides, restore_queued=restore_queued))
    except Exception as error:
        log.error('relayd stopped on an error: %s at %s', type(error).__name__, error_site(error))
        print(f'Spark Session Relay stopped on an error ({type(error).__name__}); see {LOG_NAME}.', file=err)
        return EXIT_UNAVAILABLE
    finally:
        os.close(lock)
    return EXIT_OK


if __name__ == '__main__':
    sys.exit(main(sys.argv[1:]))
