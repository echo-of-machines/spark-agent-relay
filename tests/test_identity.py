"""Caller identity: fake /proc trees through a real Proc, stubbed discovery."""
import tempfile
import unittest

from spark_session_relay.config import EXIT_NOT_ALLOWED
from spark_session_relay.identity import IdentityError, IdentityResolver
from spark_session_relay.model import Caller, ClaudeSession, Side
from spark_session_relay.procfs import Proc
from tests.fakes import (add_claude_session, add_codex_process_tree, make_file, remove_proc,
                         test_paths, write_proc)

NEXT_USE = ('NEXT: use spark-session-relay only from Claude Desktop, Codex Desktop or Antigravity Desktop; '
            'if you are in one, tell the user.')
NOT_AGENT = ('Spark Session Relay only accepts calls from Claude Desktop, Codex Desktop and Antigravity Desktop. '
             + NEXT_USE)
SANDBOXED = ("This Codex task's sandbox is not full access, so it cannot use Spark Session Relay. "
             'NEXT: ask the user to switch this task to full access.')
CHANGED = ('Spark Session Relay could not confirm who is calling: the calling process changed or exited '
           'during the check. NEXT: run the same command again.')


def unsupported(label):
    return f'Spark Session Relay does not support this app ({label}). ' + NEXT_USE


THREAD = '0000aa04-0000-7000-8000-000000000004'
OTHER_THREAD = '019e8287-0000-7000-8000-000000000001'


class StubClaude:
    """The ClaudeDiscovery methods identity uses (Task 6), backed by a dict."""

    def __init__(self, paths, sessions=()):
        self.paths = paths
        self.by_pid = {s.pid: s for s in sessions}
        self.lookups = []

    def is_engine_exe(self, exe):
        return exe is not None and exe.name == 'claude' and self.paths.claude_engine_root in exe.parents

    def by_engine_pid(self, pid):
        self.lookups.append(pid)
        return self.by_pid.get(pid)


class StubRows:
    """codex_row(thread_id) -> CodexTransport.task_row-shaped dict (Task 7) or None."""

    def __init__(self, *rows):
        self.rows = {r['id']: r for r in rows}
        self.asked = []

    def __call__(self, thread_id):
        self.asked.append(thread_id)
        return self.rows.get(thread_id)


def task_row(thread_id=THREAD, *, sandbox='full', source='vscode', title='Fix login bug'):
    return {'id': thread_id, 'title': title, 'cwd': '/work/app', 'updated_at': 1760000000,
            'source': source, 'sandbox': sandbox, 'approval': 'never', 'rollout_path': '', 'archived': False}


class HookedProc(Proc):
    """A real Proc that runs a callback right after the ancestry walk is read."""

    def __init__(self, root, after_ancestors):
        super().__init__(root)
        self.after_ancestors = after_ancestors

    def ancestors(self, pid, max_depth=64):
        chain = super().ancestors(pid, max_depth)
        self.after_ancestors()
        return chain


class IdentityTestBase(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.paths = test_paths(self._tmp.name)
        self.proc = Proc(self.paths.proc_root)
        self.claude = StubClaude(self.paths)
        self.rows = StubRows(task_row())

    def resolver(self, proc=None):
        return IdentityResolver(self.paths, proc or self.proc, self.claude, self.rows)

    def live_engine(self, pid=200, title='Login fix plan', desktop_pid=100, start='5000'):
        """A verified Desktop engine (proc tree from fakes) that the stub reports as live."""
        info = add_claude_session(self.paths, pid=pid, title=title, desktop_pid=desktop_pid,
                                  start=start, listen=False)
        record = info['record']
        session = ClaudeSession(
            host_session_id=info['host_id'], session_id=info['session_id'], title=title,
            cwd=record['cwd'], status=record['status'], pid=pid, proc_start=record['procStart'],
            socket_path=info['socket_path'], engine_version=record['version'],
            permission_mode='bypassPermissions',
            registry_path=self.paths.claude_sessions_dir / f'{pid}.json')
        self.claude.by_pid[pid] = session
        return session

    def child(self, pid, ppid, exe='/usr/bin/bash', start='7000', environ=None, cmdline=None):
        write_proc(self.paths, pid, ppid=ppid, start=start, exe=exe,
                   cmdline=cmdline or [str(exe)], environ=environ)
        return pid

    def refused(self, pid, op, proc=None):
        with self.assertRaises(IdentityError) as ctx:
            self.resolver(proc).resolve(pid, op)
        return ctx.exception


class ClaudeCallerTests(IdentityTestBase):
    def test_bash_child_of_verified_engine_is_that_session(self):
        session = self.live_engine()
        bash = self.child(300, 200)
        caller = self.resolver().resolve(bash, 'send')
        self.assertEqual(caller, Caller(Side.CLAUDE, session.host_session_id, 'Login fix plan', bash))

    def test_deeper_descendant_is_that_session(self):
        session = self.live_engine()
        self.child(300, 200)
        python = self.child(400, 300, exe='/usr/bin/python3.14', cmdline=['python3', 'spark-session-relay'])
        caller = self.resolver().resolve(python, 'pair')
        self.assertEqual((caller.side, caller.endpoint_id, caller.pid),
                         (Side.CLAUDE, session.host_session_id, python))

    def test_mcp_server_under_engine_counts_as_that_session(self):
        session = self.live_engine()
        node = self.child(310, 200, exe='/usr/bin/node', cmdline=['npm', 'exec', 'some-mcp@latest'])
        self.assertEqual(self.resolver().resolve(node, 'whoami').endpoint_id, session.host_session_id)

    def test_every_agent_op_resolves_the_same_claude_caller(self):
        session = self.live_engine()
        bash = self.child(300, 200)
        for op in ('whoami', 'find', 'pair', 'send', 'end', 'extend', 'status', 'history'):
            with self.subTest(op=op):
                self.assertEqual(self.resolver().resolve(bash, op).endpoint_id, session.host_session_id)

    def test_engine_that_fails_verification_is_refused(self):
        add_claude_session(self.paths, pid=200, listen=False)   # the stub knows no live session
        self.child(300, 200)
        err = self.refused(300, 'send')
        self.assertEqual(err.text, unsupported('Claude Code outside a live Claude Desktop session'))
        self.assertEqual(self.claude.lookups, [200])

    def test_engine_whose_pid_was_reused_is_refused(self):
        session = self.live_engine(start='5000')
        session.proc_start = '4999'     # discovery verified an older process with this pid
        self.child(300, 200)
        err = self.refused(300, 'send')
        self.assertEqual(err.text, unsupported('Claude Code outside a live Claude Desktop session'))

    def test_process_directly_under_claude_desktop_is_refused(self):
        make_file(self.paths.claude_desktop_exe)
        write_proc(self.paths, 100, ppid=1, start='10', exe=self.paths.claude_desktop_exe)
        self.child(150, 100, exe='/usr/bin/node')
        err = self.refused(150, 'whoami')
        self.assertEqual(err.text, unsupported('Claude Desktop outside a Code session'))


class CodexCallerTests(IdentityTestBase):
    def test_task_shell_is_that_codex_task(self):
        shell = add_codex_process_tree(self.paths, thread_id=THREAD)
        caller = self.resolver().resolve(shell, 'send')
        self.assertEqual(caller, Caller(Side.CODEX, THREAD, 'Fix login bug', shell))
        self.assertEqual(self.rows.asked, [THREAD])

    def test_thread_id_comes_from_the_shell_not_the_callers_own_environ(self):
        self.rows = StubRows(task_row(), task_row(OTHER_THREAD, title='Someone else'))
        shell = add_codex_process_tree(self.paths, thread_id=THREAD)
        python = self.child(4800, shell, exe='/usr/bin/python3.14',
                            environ={'CODEX_THREAD_ID': OTHER_THREAD})
        caller = self.resolver().resolve(python, 'send')
        self.assertEqual((caller.side, caller.endpoint_id, caller.pid), (Side.CODEX, THREAD, python))
        self.assertEqual(self.rows.asked, [THREAD])

    def test_mcp_server_under_app_server_is_refused(self):
        add_codex_process_tree(self.paths, thread_id=THREAD)
        mcp = self.child(4650, 4600, exe='/usr/bin/node', cmdline=['npm', 'exec', 'example-mcp@latest'],
                         environ={'HOME': str(self.paths.home)})
        err = self.refused(mcp, 'send')
        self.assertEqual(err.text, unsupported(
            'a Codex Desktop helper that is not a task shell, such as an MCP server'))
        self.assertEqual(self.rows.asked, [])

    def test_child_of_mcp_server_that_sets_its_own_thread_id_is_refused(self):
        add_codex_process_tree(self.paths, thread_id=THREAD)
        self.child(4650, 4600, exe='/usr/bin/node')
        sub = self.child(4660, 4650, environ={'CODEX_THREAD_ID': THREAD})
        err = self.refused(sub, 'end')
        self.assertIn('not a task shell', err.text)

    def test_shell_without_thread_id_is_refused(self):
        shell = add_codex_process_tree(self.paths, thread_id=None)
        err = self.refused(shell, 'whoami')
        self.assertIn('not a task shell', err.text)

    def test_empty_thread_id_is_refused(self):
        shell = add_codex_process_tree(self.paths, extra_env={'CODEX_THREAD_ID': ''})
        self.assertIn('not a task shell', self.refused(shell, 'whoami').text)

    def test_the_app_server_itself_is_refused(self):
        add_codex_process_tree(self.paths, thread_id=THREAD)
        self.assertIn('not a task shell', self.refused(4600, 'whoami').text)

    def test_exec_server_is_refused(self):
        add_codex_process_tree(self.paths, thread_id=THREAD)
        write_proc(self.paths, 4610, ppid=4500, start='31', exe=self.paths.codex_exe,
                   cmdline=[str(self.paths.codex_exe), 'exec-server', '--remote', 'https://example.invalid/api'])
        shell = self.child(4710, 4610, environ={'CODEX_THREAD_ID': THREAD})
        err = self.refused(shell, 'send')
        self.assertEqual(err.text, unsupported('Codex exec-server'))
        self.assertEqual(self.rows.asked, [])

    def test_app_server_nested_under_claude_engine_is_refused(self):
        # codex-companion style: Claude engine -> bash -> npm codex app-server -> task shell.
        self.live_engine()
        self.child(300, 200)
        npm_codex = self.paths.home / '.nvm/versions/node/v24/lib/node_modules/@openai/codex/vendor/codex/codex'
        self.child(400, 300, exe=npm_codex, cmdline=[str(npm_codex), 'app-server'])
        shell = self.child(500, 400, environ={'CODEX_THREAD_ID': THREAD,
                                              'CLAUDE_CODE_SESSION_ID': 'inherited'})
        err = self.refused(shell, 'send')
        self.assertEqual(err.text, unsupported('a codex process that is not the Codex Desktop app-server'))
        self.assertEqual(self.claude.lookups, [])     # nearest runtime wins; engine never consulted

    def test_desktop_codex_binary_not_started_by_chatgpt_is_refused(self):
        self.live_engine()
        self.child(300, 200)
        make_file(self.paths.codex_exe)
        self.child(400, 300, exe=self.paths.codex_exe, cmdline=[str(self.paths.codex_exe), 'app-server'])
        shell = self.child(500, 400, environ={'CODEX_THREAD_ID': THREAD})
        err = self.refused(shell, 'send')
        self.assertEqual(err.text, unsupported('a codex process that is not the Codex Desktop app-server'))

    def test_codex_binary_under_chatgpt_without_app_server_arg_is_refused(self):
        add_codex_process_tree(self.paths, thread_id=THREAD)
        write_proc(self.paths, 4620, ppid=4500, start='32', exe=self.paths.codex_exe,
                   cmdline=[str(self.paths.codex_exe), 'mcp-server'])
        shell = self.child(4720, 4620, environ={'CODEX_THREAD_ID': THREAD})
        self.assertIn('not the Codex Desktop app-server', self.refused(shell, 'send').text)

    def test_codex_cli_is_refused(self):
        cli = self.paths.home / '.local/bin/codex'
        self.child(800, 1, exe=cli, cmdline=['codex'])
        shell = self.child(810, 800, environ={'CODEX_THREAD_ID': THREAD})
        self.assertIn('not the Codex Desktop app-server', self.refused(shell, 'whoami').text)

    def test_chatgpt_launched_from_claude_bash_still_gives_the_codex_task(self):
        self.live_engine()
        self.child(300, 200)
        shell = add_codex_process_tree(self.paths, thread_id=THREAD,
                                       extra_env={'CLAUDE_CODE_SESSION_ID': 'inherited'})
        write_proc(self.paths, 4500, ppid=300, start='20', exe=self.paths.chatgpt_exe)
        caller = self.resolver().resolve(shell, 'send')
        self.assertEqual((caller.side, caller.endpoint_id), (Side.CODEX, THREAD))
        self.assertEqual(self.claude.lookups, [])

    def test_process_directly_under_chatgpt_is_refused(self):
        add_codex_process_tree(self.paths, thread_id=THREAD)
        helper = self.child(4550, 4500, exe='/usr/bin/xdg-open')
        self.assertEqual(self.refused(helper, 'whoami').text, unsupported('ChatGPT outside a Codex task'))

    def test_unknown_thread_is_refused(self):
        self.rows = StubRows()
        shell = add_codex_process_tree(self.paths, thread_id=THREAD)
        for op in ('send', 'whoami', 'end'):
            with self.subTest(op=op):
                self.assertEqual(self.refused(shell, op).text, unsupported('an unknown Codex task'))

    def test_thread_that_is_not_a_desktop_task_is_refused(self):
        self.rows = StubRows(task_row(source='exec'))
        shell = add_codex_process_tree(self.paths, thread_id=THREAD)
        self.assertEqual(self.refused(shell, 'status').text,
                         unsupported('a Codex task not started in Codex Desktop'))

    def test_sandboxed_task_cannot_pair_send_or_collect(self):
        shell = add_codex_process_tree(self.paths, thread_id=THREAD)
        for sandbox in ('restricted', 'unknown'):
            self.rows = StubRows(task_row(sandbox=sandbox))
            for op in ('pair', 'send', 'receive'):
                with self.subTest(sandbox=sandbox, op=op):
                    err = self.refused(shell, op)
                    self.assertEqual(err.text, SANDBOXED)
                    self.assertEqual(err.exit, EXIT_NOT_ALLOWED)

    def test_sandboxed_task_can_still_clean_up_and_look(self):
        self.rows = StubRows(task_row(sandbox='restricted'))
        shell = add_codex_process_tree(self.paths, thread_id=THREAD)
        for op in ('end', 'status', 'history', 'whoami', 'find', 'extend'):
            with self.subTest(op=op):
                caller = self.resolver().resolve(shell, op)
                self.assertEqual((caller.side, caller.endpoint_id), (Side.CODEX, THREAD))

    def test_binaries_replaced_by_an_upgrade_still_count(self):
        # After an apt upgrade the running app's exe links read '<path> (deleted)'.
        shell = add_codex_process_tree(self.paths, thread_id=THREAD)
        write_proc(self.paths, 4500, ppid=1, start='20', exe=f'{self.paths.chatgpt_exe} (deleted)')
        write_proc(self.paths, 4600, ppid=4500, start='30', exe=f'{self.paths.codex_exe} (deleted)',
                   cmdline=[str(self.paths.codex_exe), 'app-server'])
        self.assertEqual(self.resolver().resolve(shell, 'send').endpoint_id, THREAD)


class OtherCallerTests(IdentityTestBase):
    def test_unrelated_process_is_refused_with_the_exact_text(self):
        self.child(900, 1)
        err = self.refused(900, 'whoami')
        self.assertEqual(err.text, NOT_AGENT)
        self.assertEqual(str(err), NOT_AGENT)
        self.assertEqual(err.exit, EXIT_NOT_ALLOWED)

    def test_unrelated_process_whose_exe_cannot_be_read_is_refused(self):
        write_proc(self.paths, 900, ppid=1, start='1', exe=None)
        self.assertEqual(self.refused(900, 'send').text, NOT_AGENT)

    def test_admin_from_a_process_with_no_agent_runtime_above_it_is_user(self):
        self.child(900, 1)
        self.child(910, 900, exe='/usr/bin/python3.14', cmdline=['python3', 'spark-session-relay', 'admin', 'resume'])
        for pid in (900, 910):
            with self.subTest(pid=pid):
                caller = self.resolver().resolve(pid, 'admin')
                self.assertEqual(caller, Caller(None, None, 'admin', pid))
                self.assertFalse(caller.agent_like)
                self.assertFalse(caller.is_agent)

    def test_admin_from_a_claude_session_is_that_session(self):
        # C11: the service then allows it only 'spark-session-relay admin list'.
        session = self.live_engine()
        bash = self.child(300, 200)
        caller = self.resolver().resolve(bash, 'admin')
        self.assertEqual(caller, Caller(Side.CLAUDE, session.host_session_id, 'Login fix plan', bash))
        self.assertTrue(caller.is_agent)

    def test_admin_from_a_codex_task_is_that_task_sandboxed_or_not(self):
        shell = add_codex_process_tree(self.paths, thread_id=THREAD)
        for sandbox in ('full', 'restricted'):
            with self.subTest(sandbox=sandbox):
                self.rows = StubRows(task_row(sandbox=sandbox))
                caller = self.resolver().resolve(shell, 'admin')
                self.assertEqual(caller, Caller(Side.CODEX, THREAD, 'Fix login bug', shell))
                self.assertTrue(caller.is_agent)

    def test_admin_from_under_any_other_agent_runtime_is_agent_like(self):
        add_claude_session(self.paths, pid=200, listen=False)          # an engine discovery does not verify
        unverified = self.child(300, 200)
        add_codex_process_tree(self.paths, thread_id=THREAD)
        mcp = self.child(4650, 4600, exe='/usr/bin/node')             # a Codex Desktop helper, not a task shell
        under_chatgpt = self.child(4550, 4500, exe='/usr/bin/xdg-open')
        cli = self.paths.home / '.local/bin/codex'
        self.child(800, 1, exe=cli, cmdline=['codex'])
        under_codex_cli = self.child(810, 800, environ={'CODEX_THREAD_ID': THREAD})
        make_file(self.paths.claude_desktop_exe)
        write_proc(self.paths, 100, ppid=1, start='10', exe=self.paths.claude_desktop_exe)
        under_claude_desktop = self.child(150, 100, exe='/usr/bin/node')
        cases = {'unverified engine': unverified, 'Codex helper': mcp, 'app-server itself': 4600,
                 'under ChatGPT': under_chatgpt, 'codex CLI': under_codex_cli,
                 'under Claude Desktop': under_claude_desktop}
        for name, pid in cases.items():
            with self.subTest(name):
                caller = self.resolver().resolve(pid, 'admin')
                self.assertEqual(caller, Caller(None, None, 'admin', pid, agent_like=True))
                self.assertTrue(caller.is_agent)
        self.rows = StubRows()                                          # a task shell of an unknown thread
        shell = add_codex_process_tree(self.paths, thread_id=OTHER_THREAD)
        self.assertEqual(self.resolver().resolve(shell, 'admin'), Caller(None, None, 'admin', shell, agent_like=True))

    def test_admin_from_a_caller_that_is_already_gone_is_refused(self):
        self.assertEqual(self.refused(424242, 'admin').text, CHANGED)

    def test_caller_start_time_change_during_the_walk_is_refused(self):
        self.live_engine()
        bash = self.child(300, 200, start='7000')
        reused = HookedProc(self.paths.proc_root,
                            lambda: write_proc(self.paths, bash, ppid=200, start='7001', exe='/usr/bin/bash'))
        self.assertEqual(self.refused(bash, 'send', proc=reused).text, CHANGED)

    def test_caller_that_exits_during_the_walk_is_refused(self):
        shell = add_codex_process_tree(self.paths, thread_id=THREAD)
        python = self.child(4800, shell)
        gone = HookedProc(self.paths.proc_root, lambda: remove_proc(self.paths, python))
        self.assertEqual(self.refused(python, 'send', proc=gone).text, CHANGED)

    def test_caller_that_is_already_gone_is_refused(self):
        self.assertEqual(self.refused(424242, 'whoami').text, CHANGED)

    def test_every_refusal_ends_with_a_next_instruction(self):
        self.child(900, 1)
        shell = add_codex_process_tree(self.paths, thread_id=THREAD)
        self.rows = StubRows(task_row(sandbox='restricted'))
        for pid, op in ((900, 'whoami'), (shell, 'send'), (4600, 'send'), (424242, 'end')):
            with self.subTest(pid=pid, op=op):
                last_line = self.refused(pid, op).text.splitlines()[-1]
                self.assertRegex(last_line, r'NEXT: [^\n]+\.$')


if __name__ == '__main__':
    unittest.main()
