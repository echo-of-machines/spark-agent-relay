"""Who is calling: a caller pid -> the Claude Desktop session or Codex Desktop task it runs under.

Walk up /proc and stop at the NEAREST agent runtime, so a codex app-server started
inside a Claude session is never taken for that Claude session (and the reverse). This is
attribution for routing and labelling, not a security boundary: the same OS user could write
to the sockets directly anyway.
"""
import logging
import re
from pathlib import Path
from typing import TYPE_CHECKING, Callable

from spark_agent_relay.antigravity.transport import IndexUnavailable, sessions
from spark_agent_relay.config import EXIT_NOT_ALLOWED, EXIT_UNAVAILABLE
from spark_agent_relay.model import Caller, Side

if TYPE_CHECKING:
    from spark_agent_relay.claude.discovery import ClaudeDiscovery
    from spark_agent_relay.config import Paths
    from spark_agent_relay.procfs import Proc

log = logging.getLogger(__name__)

FULL_ACCESS_OPS = frozenset({'pair', 'send', 'receive'})

_NEXT_USE = ('NEXT: use spark-agent-relay only from Claude Desktop, Codex Desktop or Antigravity Desktop; '
             'if you are in one, tell the user.')
NOT_AGENT_TEXT = ('Spark Agent Relay only accepts calls from Claude Desktop, Codex Desktop and Antigravity Desktop. '
                  + _NEXT_USE)
SANDBOX_TEXT = ("This Codex task's sandbox is not full access, so it cannot use Spark Agent Relay. "
                'NEXT: ask the user to switch this task to full access.')
CHANGED_TEXT = ('Spark Agent Relay could not confirm who is calling: the calling process changed or exited '
                'during the check. NEXT: run the same command again.')

LABEL_CLAUDE_UNVERIFIED = 'Claude Code outside a live Claude Desktop session'
LABEL_CLAUDE_DESKTOP = 'Claude Desktop outside a Code session'
LABEL_CHATGPT = 'ChatGPT outside a Codex task'
LABEL_EXEC_SERVER = 'Codex exec-server'
LABEL_CODEX_OTHER = 'a codex process that is not the Codex Desktop app-server'
LABEL_CODEX_HELPER = 'a Codex Desktop helper that is not a task shell, such as an MCP server'
LABEL_CODEX_UNKNOWN = 'an unknown Codex task'
LABEL_CODEX_NOT_DESKTOP = 'a Codex task not started in Codex Desktop'

_DELETED = ' (deleted)'   # the kernel's suffix on /proc/<pid>/exe after the binary was replaced
# The main Antigravity program. Version 2.43 renamed it from antigravity to antigravity-app.
ANTIGRAVITY_APP_NAMES = ('antigravity', 'antigravity-app')


def unsupported_text(label: str) -> str:
    return f'Spark Agent Relay does not support this app ({label}). ' + _NEXT_USE


class IdentityError(Exception):
    """Caller verification failed. Exit 6 unless the failure is temporary (exit 5)."""

    def __init__(self, text: str):
        super().__init__(text)
        self.text = text
        self.exit = EXIT_NOT_ALLOWED


class IdentityUnavailable(IdentityError):
    def __init__(self):
        super().__init__('The Antigravity session index is temporarily unavailable. Nothing was done. '
                         'NEXT: run the same command once more. If it still fails, tell the user.')
        self.exit = EXIT_UNAVAILABLE


class IdentityResolver:
    def __init__(self, paths: 'Paths', proc: 'Proc', claude: 'ClaudeDiscovery',
                 codex_row: Callable[[str], dict | None]):
        self.paths = paths
        self.proc = proc
        self.claude = claude
        self.codex_row = codex_row

    def resolve(self, pid: int, op: str) -> Caller:
        try:
            before = self.proc.start_time(pid)
            caller = self._admin(pid) if op == 'admin' else self._walk(pid, op)
            changed = self.proc.start_time(pid) != before
        except OSError:          # ProcessLookupError included: the caller or an ancestor went away
            changed = True
        if changed:
            raise _refuse(pid, 'caller changed during the walk', CHANGED_TEXT)
        log.debug('identity: pid=%d op=%s side=%s agent_like=%s', pid, op,
                  caller.side.value if caller.side else None, caller.agent_like)
        return caller

    def _admin(self, pid: int) -> Caller:
        """spark-agent-relay admin is the user's (C11). A call from under a Claude session or Codex task is that agent, and one
        from under any other agent runtime (an unverified engine, a codex binary that is not the Desktop
        app-server, a helper of either app) is 'agent-like': the service allows both only 'admin list'. Only a
        process with no agent runtime above it gets the plain admin caller. This is friction for well-meaning
        agents, not a security boundary: the same user can remove the pause flag or detach from its parents."""
        try:
            return self._walk(pid, 'admin')
        except _NoRuntime:
            return Caller(None, None, 'admin', pid)
        except IdentityError:
            return Caller(None, None, 'admin', pid, agent_like=True)

    def _walk(self, pid: int, op: str) -> Caller:
        chain = self.proc.ancestors(pid)
        for i, runtime in enumerate(chain):
            exe = self._exe(runtime)
            if exe is None:
                continue
            if self.claude.is_engine_exe(exe):
                return self._claude(pid, runtime)
            if exe.name == 'codex' or exe == self.paths.codex_exe:
                return self._codex(pid, op, chain, i, exe)
            if exe.name == 'language_server' or exe == self.paths.antigravity_server:
                parent = self._exe(self.proc.ppid(runtime))
                if i and self._antigravity_runtime(exe, parent):
                    ident = self.proc.environ_var(chain[i - 1], 'ANTIGRAVITY_CONVERSATION_ID')
                    try:
                        rows = sessions(self.paths, 'ag:' + ident, strict=True) if ident else []
                    except IndexUnavailable:
                        raise IdentityUnavailable from None
                    if rows:
                        return Caller(Side.ANTIGRAVITY, rows[0].id, rows[0].title, pid)
                raise _refuse(pid, 'unverified Antigravity caller', unsupported_text('unknown Antigravity session'))
            if exe == self.paths.antigravity_exe or exe.name in ('agy', *ANTIGRAVITY_APP_NAMES):
                raise _refuse(pid, 'outside Antigravity Desktop session', unsupported_text('Antigravity helper'))
            if exe == self.paths.chatgpt_exe:
                raise _refuse(pid, LABEL_CHATGPT, unsupported_text(LABEL_CHATGPT))
            if exe == self.paths.claude_desktop_exe:
                raise _refuse(pid, LABEL_CLAUDE_DESKTOP, unsupported_text(LABEL_CLAUDE_DESKTOP))
        raise _refuse(pid, 'no agent runtime', NOT_AGENT_TEXT, _NoRuntime)

    def _antigravity_runtime(self, server, parent):
        """Is `parent`, the process that started this language server, the Antigravity app it ships with?"""
        if parent is None or parent.name not in ANTIGRAVITY_APP_NAMES:
            return False
        if server == self.paths.antigravity_server:
            return parent.parent == self.paths.antigravity_exe.parent
        # /proc reports the numeric mount even when launched via the current symlink.
        # The app and its server must belong to the same revision during a refresh.
        match = re.fullmatch(r'(/snap/antigravity/[0-9]+/opt/antigravity)/resources/bin/language_server',
                             str(server))
        return bool(match and parent.parent == Path(match[1]))

    def _claude(self, pid: int, engine: int) -> Caller:
        session = self.claude.by_engine_pid(engine)
        # Discovery verified the engine; also make sure it verified THIS process, not an
        # earlier one that had the same pid.
        if (session is None or session.pid != engine
                or session.proc_start != self.proc.start_time(engine)):
            raise _refuse(pid, LABEL_CLAUDE_UNVERIFIED, unsupported_text(LABEL_CLAUDE_UNVERIFIED))
        return Caller(Side.CLAUDE, session.host_session_id, session.title, pid)

    def _codex(self, pid: int, op: str, chain: list[int], i: int, exe: Path) -> Caller:
        server = chain[i]
        argv = self.proc.cmdline(server)
        if 'exec-server' in argv:
            raise _refuse(pid, LABEL_EXEC_SERVER, unsupported_text(LABEL_EXEC_SERVER))
        if (exe != self.paths.codex_exe or 'app-server' not in argv
                or self._exe(self.proc.ppid(server)) != self.paths.chatgpt_exe):
            raise _refuse(pid, LABEL_CODEX_OTHER, unsupported_text(LABEL_CODEX_OTHER))
        # The task id lives in the environ Codex gave the app-server's direct child (the task
        # shell). The caller's own environ is ignored: an agent can set anything there.
        shell = chain[i - 1] if i > 0 else None
        thread_id = (self.proc.environ_var(shell, 'CODEX_THREAD_ID') or '').strip() if shell else ''
        if not thread_id:
            raise _refuse(pid, LABEL_CODEX_HELPER, unsupported_text(LABEL_CODEX_HELPER))
        row = self.codex_row(thread_id)
        if row is None:
            raise _refuse(pid, LABEL_CODEX_UNKNOWN, unsupported_text(LABEL_CODEX_UNKNOWN))
        if row.get('source') != 'vscode':
            raise _refuse(pid, LABEL_CODEX_NOT_DESKTOP, unsupported_text(LABEL_CODEX_NOT_DESKTOP))
        if op in FULL_ACCESS_OPS and row.get('sandbox') != 'full':
            raise _refuse(pid, 'sandboxed codex task', SANDBOX_TEXT)
        return Caller(Side.CODEX, thread_id, row.get('title') or '', pid)

    def _exe(self, pid: int) -> Path | None:
        """The process's exe, with the kernel's ' (deleted)' suffix dropped (app upgraded while running)."""
        try:
            exe = self.proc.exe(pid)
        except OSError:
            return None
        if exe is not None and str(exe).endswith(_DELETED):
            return Path(str(exe)[:-len(_DELETED)])
        return exe


class _NoRuntime(IdentityError):
    """No agent runtime above the caller: refused for agent ops, the user's own admin caller for admin."""


def _refuse(pid: int, reason: str, text: str, kind: type = IdentityError) -> IdentityError:
    log.info('identity refused: pid=%d reason=%s', pid, reason)
    return kind(text)
