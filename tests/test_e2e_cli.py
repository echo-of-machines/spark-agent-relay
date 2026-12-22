"""End to end: the real spark-session-relay against an in-process relayd.

relayd runs on this test's event loop with fake transports and a stub identity resolver. The CLI
runs in a worker thread (it blocks) and finds api.sock the way it does in production, through
$XDG_RUNTIME_DIR. The identity stub insists that the peer pid is this process (SO_PEERCRED end
to end) and maps it to the Claude session, then to the Codex task, so one process plays both.
"""
import asyncio
import io
import json
import os
import tempfile
import unittest

from spark_session_relay import daemon
from spark_session_relay.config import EXIT_NOT_ALLOWED, EXIT_OK, EXIT_RULES, EXIT_UNAVAILABLE
from spark_session_relay.identity import SANDBOX_TEXT, IdentityError
from spark_session_relay.model import Caller, Readiness, Side
from tests.fakes import (FakeClaudeDiscovery, FakeClaudeTransport, FakeCodexTransport, StubIdentity, claude_session,
                         codex_task, load_cli_module, make_file, test_paths)

CLAUDE_ID = 'local_6f1c2d3e-4a5b-4c6d-8e7f-001122334455'
CODEX_ID = '019a3b2c-4d5e-7f60-8a9b-0c1d2e3f4a5b'
AS_CLAUDE = Caller(Side.CLAUDE, CLAUDE_ID, 'Claude login work', 0)
AS_CODEX = Caller(Side.CODEX, CODEX_ID, 'Fix login bug', 0)
QUESTION = 'Please review the login fix in auth.py and tell me whether the token refresh is right.'
ANSWER = 'The refresh is right, but the expiry check is off by one second; see line 42 of auth.py.'
FOLLOW_UP = 'Also check that a logout clears the refresh token.'
END_TURN = 'NEXT: end your turn; the reply arrives as a new message.'


async def quick_polls(seconds):
    """The relay's sleep: the dispatcher's busy-partner polls (1-30 s) take 10 ms; the hourly tick never comes."""
    await asyncio.sleep(0.01 if 1 <= seconds < 60 else seconds)


class EndToEndCase(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.paths = test_paths(self._tmp.name)
        self.lock = daemon.take_lock(self.paths)
        self.discovery = FakeClaudeDiscovery()
        self.discovery.sessions.append(claude_session(CLAUDE_ID, title='Claude login work'))
        self.claude, self.codex = FakeClaudeTransport(), FakeCodexTransport()
        self.codex.task_list.append(codex_task(CODEX_ID, title='Fix login bug', on_screen=True))
        self.claude.turn_on_delivery = self.codex.turn_on_delivery = True     # a delivery starts a turn
        self.identity = StubIdentity(AS_CLAUDE, expect_pid=os.getpid())
        self.notes = []
        self.relay = daemon.build(self.paths, overrides={
            'discovery': self.discovery, 'claude': self.claude, 'codex': self.codex, 'identity': self.identity,
            'notifier': lambda title, body: self.notes.append(title), 'board_port': 0, 'sleep': quick_polls,
            'tick_s': 3600})
        await self.relay.start()
        self.cli = load_cli_module()
        self.env = {'XDG_RUNTIME_DIR': str(self.paths.runtime_dir), 'HOME': str(self.paths.home),
                    'PATH': '/usr/bin:/bin'}

    async def asyncTearDown(self):
        await self.relay.stop()
        os.close(self.lock)
        self._tmp.cleanup()

    async def spark_session_relay(self, *argv, stdin=''):
        """Run the real CLI; returns (exit code, printed text). Every text must end with a NEXT line."""
        def never_autostart(command, env):
            raise AssertionError('the CLI tried to start a second relay')
        out = io.StringIO()
        code = await asyncio.to_thread(self.cli.main, list(argv), stdin=io.StringIO(stdin), stdout=out,
                                       env=self.env, runner=never_autostart)
        text = out.getvalue()
        if '--json' not in argv:
            self.assertIn('NEXT: ', text.rstrip('\n').splitlines()[-1], text)
        return code, text

    async def until(self, check, what):
        for _ in range(500):
            if check():
                return
            await asyncio.sleep(0.01)
        self.fail(f'timed out waiting for {what}')


class ConversationTests(EndToEndCase):
    async def test_suggest_and_explicit_reference_required(self):
        self.identity.caller = AS_CLAUDE
        code, output = await self.spark_session_relay('suggest', 'login', '--json')
        [choice] = json.loads(output)['data']['choices']
        self.assertEqual((code, choice['id']), (0, CODEX_ID))
        self.assertFalse(self.codex.sent)
        code, output = await self.spark_session_relay('pair', choice['id'], '-m', QUESTION, '--json')
        self.assertEqual(code, 0)
        ref = json.loads(output)['data']['ref']
        self.identity.caller = AS_CODEX
        for args in [('send', '-m', ANSWER), ('end',), ('pair', CLAUDE_ID, '-m', ANSWER)]:
            code, text = await self.spark_session_relay(*args)
            self.assertEqual(code, EXIT_RULES)
            self.assertNotIn(ref, text)
        self.assertFalse(self.claude.sent)
        code, text = await self.spark_session_relay('status', '--ref', ref)
        self.assertEqual(code, 0)
        code, text = await self.spark_session_relay('send', '--ref', ref, '-m', ANSWER)
        self.assertEqual(code, 0)
        self.assertEqual(len(self.claude.sent), 1)

    async def test_pair_send_reply_end(self):
        # Claude looks around, then pairs with the Codex task and sends the first message in one step.
        self.identity.caller = AS_CLAUDE
        code, text = await self.spark_session_relay('whoami')
        self.assertEqual(code, EXIT_OK)
        code, text = await self.spark_session_relay('find')
        self.assertEqual(code, EXIT_OK)
        self.assertIn('Fix login bug', text)
        code, text = await self.spark_session_relay('pair', CODEX_ID, '-m', QUESTION)
        self.assertEqual(code, EXIT_OK, text)
        self.assertIn('Paired with Codex task "Fix login bug"', text)
        self.assertIn('Message #1 delivered to Codex task "Fix login bug".', text)
        self.assertEqual(text.rstrip('\n').splitlines()[-1], END_TURN)
        [(endpoint, _msg_id, delivered)] = self.codex.sent
        self.assertEqual(endpoint, CODEX_ID)
        title, body = delivered.split('\n', 1)                   # one title line, then the text unchanged
        self.assertRegex(title, r'^From Spark Session Relay \[Claude session "Claude login work" · pair [0-9a-f]{4}#1 · '
                                r'\d\d:\d\d\]:$')
        self.assertEqual(body, QUESTION)
        ref = title.split(' · pair ')[1].split(' · ')[0]
        self.assertIn('--ref ' + ref, text)

        # A second message while Codex is still in the turn the first one started: it waits.
        code, text = await self.spark_session_relay('send', '--ref', ref, '-m', FOLLOW_UP)
        self.assertEqual(code, EXIT_OK, text)
        self.assertIn('Codex task "Fix login bug" is busy (or closed); the relay delivers message #2', text)
        self.assertEqual(len(self.codex.sent), 1)

        # Codex answers with a heredoc on stdin, as the skill tells it to.
        self.identity.caller = AS_CODEX
        code, text = await self.spark_session_relay('send', '--ref', ref, stdin=ANSWER + '\n')
        self.assertEqual(code, EXIT_OK, text)
        self.assertIn('Message #3 delivered to Claude session "Claude login work".', text)
        self.assertEqual(text.rstrip('\n').splitlines()[-1], END_TURN)
        [(endpoint, _msg_id, delivered)] = self.claude.sent
        self.assertEqual(endpoint, CLAUDE_ID)
        self.assertTrue(delivered.startswith('From Spark Session Relay [Codex task "Fix login bug" · pair '), delivered)
        self.assertTrue(delivered.endswith(']:\n' + ANSWER + '\n'), delivered)     # stdin exactly as written

        # Codex's turn ends: the waiting message goes out.
        self.codex.status[CODEX_ID] = Readiness.IDLE
        await self.until(lambda: len(self.codex.sent) == 2, 'the waiting message to Codex')
        self.assertTrue(self.codex.sent[1][2].endswith(']:\n' + FOLLOW_UP), self.codex.sent[1][2])
        self.codex.status[CODEX_ID] = Readiness.IDLE

        # Claude checks its last message, then ends the conversation it started.
        self.identity.caller = AS_CLAUDE
        code, text = await self.spark_session_relay('status')
        self.assertEqual(code, EXIT_OK)
        self.assertIn('Your last message #2: delivered.', text)
        code, text = await self.spark_session_relay('end', '--ref', ref, '--reason', 'fix agreed')
        self.assertEqual(code, EXIT_OK, text)
        await self.until(lambda: len(self.codex.sent) == 3, 'the end note to Codex')
        self.assertRegex(self.codex.sent[2][2], r'^From Spark Session Relay \[notice · pair [0-9a-f]{4}\]: Claude session '
                                                r'"Claude login work" ended the conversation: «fix agreed»\.$')

        # After the end, Codex cannot send any more, but can still look at the pair.
        self.identity.caller = AS_CODEX
        code, text = await self.spark_session_relay('send', '-m', 'One more thought about the expiry check, if you have time.')
        self.assertEqual(code, EXIT_RULES, text)
        code, text = await self.spark_session_relay('status')
        self.assertEqual(code, EXIT_OK, text)
        self.assertIn('has ended', text)
        self.assertEqual(self.identity.calls, [(os.getpid(), op) for op in ('whoami', 'find', 'pair', 'send', 'send',
                                                                           'status', 'end', 'send', 'status')])
        self.assertEqual(self.notes, ['Spark Session Relay: new conversation', 'Spark Session Relay: conversation ended'])

    async def test_json_output_and_admin(self):
        code, text = await self.spark_session_relay('--json', 'admin', 'pause')
        answer = json.loads(text)
        self.assertEqual((code, answer['exit'], answer['result']), (EXIT_OK, EXIT_OK, 'paused'))
        code, text = await self.spark_session_relay('pair', CODEX_ID, '-m', QUESTION)
        self.assertEqual(code, EXIT_RULES, text)
        self.assertEqual(self.codex.sent, [])
        code, _text = await self.spark_session_relay('admin', 'resume')
        self.assertEqual(code, EXIT_OK)

    async def test_a_refused_caller_gets_exit_6(self):
        self.identity.error = IdentityError(SANDBOX_TEXT)
        code, text = await self.spark_session_relay('send', '-m', QUESTION)
        self.assertEqual(code, EXIT_NOT_ALLOWED)
        self.assertEqual(text, SANDBOX_TEXT + '\n')


class DegradedEndToEndTests(EndToEndCase):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        await self.relay.stop()
        make_file(self.paths.journal_dir / '0b1c2d3e-0000-4000-8000-000000000000.jsonl', 'garbage\n{"t": 1}\n')
        with self.assertLogs('spark_session_relay.daemon', 'ERROR'):
            self.relay = daemon.build(self.paths, overrides={'board_port': 0, 'notifier': lambda title, body: None})
        await self.relay.start()

    async def test_every_command_says_the_relay_is_degraded(self):
        for argv in (('whoami',), ('send', '-m', QUESTION), ('admin', 'list')):
            code, text = await self.spark_session_relay(*argv)
            self.assertEqual(code, EXIT_UNAVAILABLE, text)
            self.assertIn('degraded', text)
            self.assertIn('journal of pair 0b1c', text)


if __name__ == '__main__':
    unittest.main()
