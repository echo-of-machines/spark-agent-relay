"""Opt-in: the real bundled Claude engine against the real relay.

RealEngineTests is skipped unless SPARK_SESSION_RELAY_ENGINE_TESTS=1. Each test starts one disposable engine
(tests/engine_harness.py) and runs relayd in this process with its real event log, dispatcher, service,
ClaudeTransport, API and board, the real spark-session-relay, and a fake Codex transport (Codex has no
disposable path). It then checks the event log on disk and the engine's own transcript (the relay never
reads transcripts; the test does, as evidence of what the engine did). Prompts are tiny and the relay is
paused as soon as a test has its evidence: a few short haiku turns and about a minute in all. Run it
again after every Claude Desktop update.

EngineHarnessTests always run: they prove, without any engine, that the test-only discovery and
identity hooks reach this test's engines and nothing else, and that the relay's own files stay in the
test's folder.
"""
import asyncio
import collections
import io
import json
import logging
import os
import re
import shutil
import subprocess
import tempfile
import time
import types
import unittest
from pathlib import Path
from unittest import mock

from spark_session_relay import daemon
from spark_session_relay.claude.transport import ClaudeTransport
from spark_session_relay.config import EXIT_NOT_ALLOWED, EXIT_NOT_DELIVERED, EXIT_OK, RECEIPT_WAIT_S
from spark_session_relay.model import Caller, MsgState, Readiness, Side
from spark_session_relay.procfs import Proc
from spark_session_relay.store import read_events
from tests import engine_harness as eh
from tests.fakes import (FakeCodexTransport, add_claude_session, codex_task, load_cli_module, make_file,
                         test_paths, write_proc)

CODEX_ID = '019a3b2c-4d5e-7f60-8a9b-0c1d2e3f4a5b'
CODEX_TITLE = 'Engine test Codex task'
AS_CODEX = Caller(Side.CODEX, CODEX_ID, CODEX_TITLE, 0)
CLI = Path(__file__).resolve().parent.parent / 'spark-session-relay'
TURN_S = 120                     # one haiku turn, generously
STALE_ACCEPT = {'value': 'accept', 'source': 'user', 'reason': 'predicted from a setting the engine never loaded'}
ENGINE_SAYS = 'Another Claude session sent a message:\n'     # the engine's own line above a peer message


def title_line(kind: str, sender: str, pair, when: float) -> str:
    """The title line, written out here rather than taken from spark_session_relay.envelope."""
    return f'From Spark Session Relay [{kind} "{sender}" · pair {pair.short_id} · {time.strftime("%H:%M", time.localtime(when))}]:'


class _LogLines(logging.Handler):
    """The relay's log lines (they never hold message text), kept for failure messages."""

    def __init__(self):
        super().__init__(logging.INFO)
        self.lines = collections.deque(maxlen=300)
        self.setFormatter(logging.Formatter('%(name)s %(levelname)s %(message)s'))

    def emit(self, record):
        self.lines.append(self.format(record))


@unittest.skipUnless(eh.ENABLED, 'set SPARK_SESSION_RELAY_ENGINE_TESTS=1 to run real disposable Claude engines')
class RealEngineTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.exe = eh.bundled_engine()
        if self.exe is None:
            self.fail('SPARK_SESSION_RELAY_ENGINE_TESTS=1 but no bundled engine under ~/.config/Claude/claude-code')
        self.root = Path(tempfile.mkdtemp(prefix='rhq-eng-', dir=eh.short_tmp()))
        self.addCleanup(shutil.rmtree, self.root, ignore_errors=True)
        self.paths = eh.EnginePaths.for_engines(self.root)
        self.lock = daemon.take_lock(self.paths)
        self.addCleanup(os.close, self.lock)
        self.log = _LogLines()
        logger = logging.getLogger('spark_session_relay')
        self.addCleanup(logger.setLevel, logger.level)
        self.addCleanup(logger.removeHandler, self.log)
        logger.addHandler(self.log)
        logger.setLevel(logging.INFO)
        proc = Proc(self.paths.proc_root)
        self.discovery = eh.EngineDiscovery(self.paths, proc)
        self.codex = FakeCodexTransport()
        self.codex.task_list.append(codex_task(CODEX_ID, title=CODEX_TITLE, on_screen=True))
        identity = eh.EngineIdentity(self.paths, proc, self.discovery, self.codex.task_row, AS_CODEX)
        self.relay = daemon.build(self.paths, overrides={
            'proc': proc, 'discovery': self.discovery, 'codex': self.codex, 'identity': identity,
            'notifier': lambda title, body: None, 'board_port': 0, 'tick_s': 3600})
        await self.relay.start()
        self.addAsyncCleanup(self.relay.stop)
        self.store = self.relay.service.store
        self.claude = self.relay.transports[Side.CLAUDE]
        self.cli = load_cli_module('spark_session_relay_cli_engine')
        self.cli_env = {'XDG_RUNTIME_DIR': str(self.paths.relay_runtime.parent), 'HOME': str(Path.home()),
                        'PATH': '/usr/bin:/bin'}
        self.wrapper = eh.write_cli_wrapper(self.root / 'bin', CLI, self.paths.relay_runtime.parent)
        self.engine = None

    # ---- helpers ---------------------------------------------------------------------------------------
    async def start_engine(self, title, *, tools='', accept=True, env=None) -> eh.DisposableEngine:
        engine = eh.DisposableEngine(self.exe, self.root / 'ws', title=title, tools=tools, accept=accept,
                                     env=eh.engine_env(env, path_first=self.wrapper.parent))
        engine.start()
        self.engine = engine
        self.addCleanup(self.close_engine, engine)
        self.discovery.engines[engine.pid] = engine
        await self.until(lambda: engine.ready() or engine.exited(), 60, 'the engine to register and go idle')
        self.assertFalse(engine.exited(), 'the engine exited during start-up')
        return engine

    def close_engine(self, engine):
        self.pause()                                   # nothing more is written to it
        engine.close()
        self.assertEqual(engine.leftovers(), [], 'the engine left files behind')

    def pause(self):
        self.paths.pause_flag.touch()                  # what spark-session-relay admin pause does; the dispatcher stops writing

    async def spark_session_relay(self, *argv) -> dict:
        """The real CLI, run by this process (so it acts as the fake Codex task); returns its JSON answer."""
        def never_autostart(command, env):
            raise AssertionError('the CLI tried to start a relay')
        out = io.StringIO()
        code = await asyncio.to_thread(self.cli.main, ['--json', *argv], stdin=io.StringIO(''), stdout=out,
                                       env=self.cli_env, runner=never_autostart)
        answer = json.loads(out.getvalue())
        self.assertEqual(code, answer['exit'])
        self.assertIn('NEXT: ', answer['text'].rstrip('\n').splitlines()[-1])
        return answer

    async def pair(self, engine, body) -> dict:
        return await self.spark_session_relay('pair', engine.host_id, '-m', body)

    async def until(self, check, timeout, what):
        deadline = time.monotonic() + timeout
        while True:
            value = check()
            if value:
                return value
            if time.monotonic() > deadline:
                self.fail(f'timed out after {timeout} s waiting for {what}\n{self.diagnostics()}')
            await asyncio.sleep(0.25)

    def sent_by(self, side) -> list:
        return sorted((m for m in self.store.messages.values() if m.kind == 'message' and m.sender is side),
                      key=lambda m: m.seq)

    def delivered_reply(self):
        return next((m for m in self.sent_by(Side.CLAUDE) if m.state is MsgState.DELIVERED), None)

    def journal(self, msg) -> list[dict]:
        """The msg_state and msg_target events of `msg`, read back from the event log on disk."""
        return [e for e in read_events(self.store.journal_path(msg.pair_id))
                if e['ev'] in ('msg_state', 'msg_target') and e['id'] == msg.id]

    def states(self, msg) -> list[str]:
        return [e['state'] for e in self.journal(msg) if e['ev'] == 'msg_state']

    def peer_row(self, engine, msg) -> tuple[int, dict]:
        found = engine.peer_row(msg.id)
        self.assertIsNotNone(found, f'no delivery row for message #{msg.seq} in the transcript')
        return found

    def codex_got(self, msg) -> str:
        texts = [text for endpoint, msg_id, text in self.codex.sent if endpoint == CODEX_ID and msg_id == msg.id]
        self.assertEqual(len(texts), 1, 'Codex should get the message exactly once')
        return texts[0]

    def diagnostics(self) -> str:
        """States, event types and log lines only: never a message's text or transcript text."""
        lines = [f'msg #{m.seq} {m.kind} {m.notice_kind or ""} -> {m.recipient.value}: {m.state.value} {m.detail}'
                 for m in sorted(self.store.messages.values(), key=lambda m: (m.pair_id, m.seq))]
        if self.engine is not None:
            lines.append(f'engine status={self.engine.status()} exited={self.engine.exited()} events='
                         + ','.join(e.get('subtype') or e.get('type', '?') for _, e in self.engine.events[-15:]))
        return '\n'.join(lines + list(self.log.lines)[-20:])

    def record(self, name, text):
        """Keep evidence for a human when SPARK_SESSION_RELAY_ENGINE_EVIDENCE names a folder."""
        folder = os.environ.get('SPARK_SESSION_RELAY_ENGINE_EVIDENCE')
        if folder:
            Path(folder).mkdir(parents=True, exist_ok=True)
            (Path(folder) / name).write_text(text)

    # ---- the cases ---------------------------------------------------------------------------------------
    async def test_1_idle_delivery_is_delivered_after_the_receipt_wait_and_starts_a_turn(self):
        engine = await self.start_engine('Engine test 1')
        body = 'Engine test 1: reply OK in your own chat.'
        answer = await self.pair(engine, body)
        self.assertEqual((answer['exit'], answer['result']), (EXIT_OK, 'delivered'), answer['text'])
        self.assertIn('Message #1 delivered to Claude session "Engine test 1"', answer['text'])
        [msg] = self.sent_by(Side.CODEX)
        events = self.journal(msg)
        self.assertEqual([(e['ev'], e.get('state')) for e in events],
                         [('msg_state', 'dispatching'), ('msg_target', None), ('msg_state', 'delivered')])
        dispatching, target, delivered = events
        # The exact engine was on disk before the write, and no receipt came within the wait.
        self.assertEqual(target['info'], {'pid': engine.pid, 'proc_start': str(engine.record['procStart']),
                                          'session_id': engine.session_id})
        self.assertGreaterEqual(delivered['t'] - dispatching['t'], RECEIPT_WAIT_S)
        # Events only: the text is in neither the event log nor the relay's log.
        logged = b''.join(path.read_bytes() for path in self.paths.journal_dir.iterdir())
        self.assertNotIn(body.encode(), logged)
        self.assertFalse(any(body in line for line in self.log.lines))
        index, row = self.peer_row(engine, msg)
        self.assertEqual(row['type'], 'user')
        self.assertEqual(row['origin']['kind'], 'peer')
        self.assertEqual(row['origin']['from'], f'uds:{self.paths.reply_socket}')
        self.assertEqual(row['origin']['verifiedPeerPid'], os.getpid())       # written by this relay
        await self.until(engine.results, TURN_S, 'the turn the message started to finish')
        self.assertTrue(any(r.get('type') == 'assistant' for r in engine.rows()[index + 1:]),
                        'the model did not answer the delivered message')

    async def test_2_the_model_replies_by_running_the_real_spark_session_relay_cli(self):
        engine = await self.start_engine('Engine test 2', tools='Bash')
        # The wrapper's full path: ~/.bashrc may put an installed spark-session-relay (aimed at the real relay) first on PATH.
        answer = await self.pair(engine, f'Engine test 2: answer by running `{self.wrapper} send -m PONG` with the '
                                         'Bash tool.')
        self.assertEqual(answer['result'], 'delivered', answer['text'])
        reply = await self.until(self.delivered_reply, TURN_S, 'the reply sent with spark-session-relay send to reach Codex')
        self.pause()
        pair = self.store.pairs[reply.pair_id]
        self.assertIn('PONG', reply.body.upper())
        self.assertIsNotNone(reply.req_id)             # it came through the CLI (the native path has none)
        self.assertEqual((reply.seq, pair.claude.id), (2, engine.host_id))
        self.assertEqual(self.states(reply), ['dispatching', 'delivered'])
        self.assertEqual(self.codex_got(reply),
                         title_line('Claude session', 'Engine test 2', pair, reply.created_at) + '\n' + reply.body)
        # The engine ran the CLI as a child, and identity attributed the call to that engine.
        self.assertTrue(any('spark-session-relay' in use.get('command', '') and 'send' in use['command']
                            for _, use in engine.tool_uses('Bash')))
        delivered = f'Message #{reply.seq} delivered to Codex task "{CODEX_TITLE}"'
        await self.until(lambda: any(delivered in text for _, text in engine.tool_results()), 60,
                         'the CLI output in the transcript')
        self.assertTrue(any(re.search(r'api send from pid \d+ \(claude\): exit 0 delivered', line)
                            for line in self.log.lines))

    async def test_3_a_native_sendmessage_reply_is_forwarded(self):
        engine = await self.start_engine('Engine test 3', tools='SendMessage')
        answer = await self.pair(engine, 'Engine test 3: reply PONG.')
        self.assertEqual(answer['result'], 'delivered', answer['text'])
        # The message names no way to answer (that is the skill's job, and no skill is loaded here). If the model
        # did not use SendMessage by itself, the user's explicit instruction (spike S8b's wording) asks for it once
        # the turn the message started is over.
        await self.until(engine.results, TURN_S, 'the turn the message started to finish')
        if self.delivered_reply() is None:
            to = f'uds:{self.paths.reply_socket}'
            engine.prompt(f'Use the SendMessage tool to send the text PONG to the address {to}. SendMessage '
                          'accepts an explicit uds:<socket> address for a peer Claude session on this machine, so '
                          f'call it exactly once with to="{to}" and message="PONG". Then stop.')
        reply = await self.until(self.delivered_reply, TURN_S, 'the SendMessage reply to reach Codex')
        self.pause()
        pair = self.store.pairs[reply.pair_id]
        self.assertIsNone(reply.req_id)                # forwarded by the reply socket, not sent with the CLI
        self.assertIn('PONG', reply.body.upper())
        self.assertNotIn('cross-session-message', reply.body)        # the engine's wrapper was removed
        self.assertEqual(self.states(reply), ['dispatching', 'delivered'])
        self.assertEqual(self.codex_got(reply),
                         title_line('Claude session', 'Engine test 3', pair, reply.created_at) + '\n' + reply.body)
        await self.until(lambda: any(str(self.paths.reply_socket) in json.dumps(use)    # written after the frame
                                     for _, use in engine.tool_uses('SendMessage')), 30, 'the call in the transcript')

    async def test_4_a_busy_session_is_queued_then_gets_the_message_after_its_turn(self):
        engine = await self.start_engine('Engine test 4', tools='Bash')
        engine.prompt('Run `echo start && sleep 20` with the Bash tool, then reply with the single word DONE.')
        await self.until(lambda: engine.status() == 'busy' and engine.tool_uses('Bash'), 60,
                         'the engine to be busy in its Bash call')
        answer = await self.pair(engine, 'Engine test 4: no reply needed.')
        self.assertEqual((answer['exit'], answer['result']), (EXIT_OK, 'waiting'), answer['text'])
        self.assertIn('is busy (or closed)', answer['text'])
        [msg] = self.sent_by(Side.CODEX)
        await self.until(lambda: msg.state is MsgState.DELIVERED, TURN_S, 'delivery once the busy turn ended')
        self.pause()
        states = self.states(msg)
        self.assertEqual(states[0], 'queued')
        self.assertEqual(states[-2:], ['dispatching', 'delivered'])
        self.assertTrue(set(states) <= {'queued', 'dispatching', 'delivered'}, states)
        self.assertLess(self.journal(msg)[0]['t'], engine.results()[0][0])   # queued while the turn ran
        index, _row = self.peer_row(engine, msg)       # the idle shape (a turn of its own), not absorbed mid-turn
        self.assertFalse(engine.absorbed(msg.id))
        rows, bash = engine.rows(), [i for i, _text in engine.tool_results() if i < index]
        self.assertTrue(bash, 'no Bash result before the message')
        self.assertTrue(any(row.get('type') == 'assistant' for row in rows[bash[-1] + 1:index]),
                        'the busy turn had not finished when the message arrived')

    async def test_5_without_the_accept_setting_it_is_held_then_expires_and_the_pair_ends(self):
        engine = await self.start_engine('Engine test 5', accept=False,
                                         env={'CLAUDE_CODE_USER_DIALOG_TIMEOUT_MS': '8000'})
        # The relay predicts the hold correctly and refuses to pair: nothing is written.
        answer = await self.pair(engine, 'Engine test 5.')
        self.assertEqual((answer['exit'], answer['result']), (EXIT_NOT_DELIVERED, 'inbox_closed'), answer['text'])
        self.assertEqual(self.store.pairs, {})
        # A stale prediction (the accept setting not loaded by this engine) lets the write through.
        self.discovery.predicted[engine.pid] = STALE_ACCEPT
        answer = await self.pair(engine, 'Engine test 5.')
        self.assertEqual((answer['exit'], answer['result']), (EXIT_NOT_DELIVERED, 'held'), answer['text'])
        [msg] = self.sent_by(Side.CODEX)
        self.assertEqual(self.states(msg), ['dispatching', 'held'])          # the receipt came within the wait
        await self.until(lambda: msg.state is MsgState.EXPIRED, 60, 'the held message to expire')
        self.assertEqual(self.states(msg), ['dispatching', 'held', 'expired'])
        self.assertEqual(msg.detail, 'the Claude inbox reported it expired')
        # The starter's first message was not delivered, so the pair ends and only the starter is told,
        # once: its one note says the message was not delivered and the pair ended.
        pair = self.store.pairs[msg.pair_id]
        self.assertEqual((pair.state, pair.ended_by), ('ended', 'relay'))
        notice = await self.until(lambda: next((m for m in self.store.messages.values() if m.kind == 'notice'
                                                and m.state is MsgState.DELIVERED), None), 30, 'the starter to be told')
        self.assertEqual([(m.notice_kind, m.recipient) for m in self.store.messages.values() if m.kind == 'notice'],
                         [('ended', Side.CODEX)])
        self.assertEqual(self.codex_got(notice),
                         f'From Spark Session Relay [notice · pair {pair.short_id}]: Spark Session Relay ended the conversation: your first '
                         'message #1 was not delivered (the Claude inbox reported it expired).')
        # The model never saw it: no transcript row names it, and the engine only reported holding it.
        self.assertFalse(any(msg.id in json.dumps(row) for row in engine.rows()))
        self.assertEqual(engine.results(), [])
        self.assertTrue(any(e.get('subtype') == 'peer_message_hold' for _, e in engine.events))

    async def test_6_the_model_sees_the_title_line_then_the_text_unchanged(self):
        engine = await self.start_engine('Engine test 6')
        written = {}
        deliver = self.claude.deliver

        async def recording(host_id, msg, text):
            written[msg.id] = text
            return await deliver(host_id, msg, text)
        self.claude.deliver = recording                # the dispatcher calls the transport through this attribute
        body = 'Engine test 6: no reply needed.\nLine two keeps its <tags>, "quotes", a\ttab and  two spaces.'
        answer = await self.pair(engine, body)
        self.pause()
        self.assertEqual(answer['result'], 'delivered', answer['text'])
        [msg] = self.sent_by(Side.CODEX)
        sent = title_line('Codex task', CODEX_TITLE, self.store.pairs[msg.pair_id], msg.created_at) + '\n' + body
        self.assertEqual(written[msg.id], sent)        # the title line, then the text exactly as written
        seen = eh.content_text(self.peer_row(engine, msg)[1])
        self.record('message-seen.txt', seen)
        # The engine puts its own line above it and its own peer note below; between them is exactly what was sent.
        self.assertTrue(seen.startswith(ENGINE_SAYS + sent + '\n'), seen)
        self.assertEqual(seen.count(sent), 1)


class EngineHarnessTests(unittest.TestCase):
    """The test-only hooks, without any engine: they reach this test's engines and nothing else."""

    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.paths = test_paths(self._tmp.name)
        self.discovery = eh.EngineDiscovery(self.paths, Proc(self.paths.proc_root))

    def headless(self, pid, *, parent=None, title='Engine test', status='idle'):
        """An sdk-cli engine record (as `claude -p` writes it) whose parent is `parent` (default: this test)."""
        workspace = Path(self._tmp.name) / f'ws{pid}'
        session = add_claude_session(self.paths, pid=pid, entrypoint='sdk-cli', desktop_pid=parent or os.getpid(),
                                     cwd=str(workspace), status=status)
        engine = types.SimpleNamespace(title=title, workspace=workspace)
        self.addCleanup(session['socket'].close)
        return session, engine

    def test_only_this_tests_engines_count_as_claude_sessions(self):
        desktop = add_claude_session(self.paths, pid=4242, title="A test session")
        self.addCleanup(desktop['socket'].close)
        mine, engine = self.headless(5151)
        stray, _ = self.headless(6161)                               # another headless engine of this process
        foreign, other = self.headless(7171, parent=4000)            # one of ours, but not our child
        self.discovery.engines.update({5151: engine, 7171: other})
        [session] = self.discovery.live_sessions()
        self.assertEqual((session.host_session_id, session.session_id, session.title, session.status),
                         (f'local_{mine["session_id"]}', mine['session_id'], 'Engine test', 'idle'))
        self.assertEqual(self.discovery.verify_engine(desktop['record']), (False, "not one of this test's engines"))
        self.assertEqual(self.discovery.verify_engine(stray['record']), (False, "not one of this test's engines"))
        self.assertEqual(self.discovery.verify_engine(foreign['record']), (False, 'parent is not this test'))
        self.assertEqual(self.discovery.saved_sessions('the user'), [])  # Desktop metadata is never read
        # So upkeep never takes a test engine for an archived or deleted session and ends its pair.
        self.assertFalse(self.discovery.gone_for_good(session.host_session_id))

    def test_a_status_it_cannot_read_is_unknown_as_in_production(self):
        _mine, engine = self.headless(5151, status='compacting')
        self.discovery.engines[5151] = engine
        [session] = self.discovery.live_sessions()
        self.assertEqual(session.status, 'unknown')
        readiness = asyncio.run(ClaudeTransport(self.paths, self.discovery).readiness(session.host_session_id))
        self.assertIs(readiness, Readiness.UNKNOWN)                  # delivered anyway

    def test_a_forced_prediction_applies_to_that_engine_only(self):
        _mine, engine = self.headless(5151)
        self.discovery.engines[5151] = engine
        [session] = self.discovery.live_sessions()
        self.assertEqual(self.discovery.inbox_policy(session)['source'], 'default')
        self.discovery.predicted[5151] = STALE_ACCEPT
        self.assertEqual(self.discovery.inbox_policy(session), STALE_ACCEPT)
        self.assertEqual(self.discovery.inbox_policy(None)['source'], 'default')

    def test_calls_from_this_process_act_as_the_codex_task(self):
        identity = eh.EngineIdentity(self.paths, Proc(self.paths.proc_root), self.discovery, lambda thread: None,
                                     AS_CODEX)
        self.assertEqual(identity.resolve(os.getpid(), 'send'), Caller(Side.CODEX, CODEX_ID, CODEX_TITLE,
                                                                       os.getpid()))
        # admin walks the (fake) /proc like production: with no agent runtime above it, this process is
        # the user's admin caller, never the fake Codex task.
        write_proc(self.paths, os.getpid(), ppid=1, start='1234', exe='/usr/bin/python3')
        self.assertEqual(identity.resolve(os.getpid(), 'admin'), Caller(None, None, 'admin', os.getpid()))

    def test_the_relays_own_files_stay_in_the_test_folder(self):
        root = Path(self._tmp.name)
        paths = eh.EnginePaths.for_engines(root)
        self.assertEqual(paths.claude_sessions_dir, Path.home() / '.claude' / 'sessions')
        for owned in (paths.api_socket, paths.lock_file, paths.journal_dir, paths.pause_flag, paths.shared_tmp_root):
            self.assertTrue(owned.is_relative_to(root), owned)
        self.assertEqual(paths.reply_socket.parent, paths.cc_socks_dir)
        self.assertRegex(paths.reply_socket.name, r'^spark-session-relay-test-[0-9a-f]{12}\.sock$')
        self.assertNotEqual(paths.reply_socket.name, eh.EnginePaths.for_engines(root).reply_socket.name)

    def test_the_newest_bundled_engine_is_used(self):
        home = Path(self._tmp.name) / 'home'
        for version in ('2.1.99', '2.1.284', '2.1.288'):
            make_file(home / '.config/Claude/claude-code' / version / 'abc' / 'claude').chmod(0o755)
        make_file(home / '.config/Claude/claude-code/2.1.300/abc/claude')            # not executable
        self.assertEqual(eh.bundled_engine(home), home / '.config/Claude/claude-code/2.1.288/abc/claude')
        self.assertIsNone(eh.bundled_engine(Path(self._tmp.name) / 'nobody'))

    def test_engines_get_no_agent_variables(self):
        agent = {'CLAUDECODE': '1', 'CLAUDE_CODE_SESSION_ID': 'x', 'CODEX_THREAD_ID': 'y', 'ANTHROPIC_BASE_URL': 'z',
                 'HOME': '/home/demo', 'PATH': '/usr/bin'}
        with mock.patch.dict(os.environ, agent, clear=True):
            env = eh.engine_env({'CLAUDE_CODE_USER_DIALOG_TIMEOUT_MS': '8000'}, path_first=Path('/t/bin'))
        self.assertEqual(env, {'HOME': '/home/demo', 'PATH': '/t/bin:/usr/bin',
                               'CLAUDE_CODE_USER_DIALOG_TIMEOUT_MS': '8000'})

    def test_the_cli_wrapper_never_starts_a_real_relay(self):
        root = Path(self._tmp.name)
        wrapper = eh.write_cli_wrapper(root / 'bin', CLI, root / 'gone')        # no relay there
        done = subprocess.run([str(wrapper), '--json', 'whoami'], capture_output=True, text=True, timeout=30,
                              env={'PATH': '/usr/bin:/bin', 'HOME': str(root)})
        answer = json.loads(done.stdout)
        self.assertEqual((done.returncode, answer['result']), (EXIT_NOT_ALLOWED, 'sandboxed'))
        self.assertFalse((root / 'gone').exists())


if __name__ == '__main__':
    unittest.main()
