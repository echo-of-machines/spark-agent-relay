"""Gate G1 script against the fake Codex Desktop (hermetic: temp socket, temp rollout, temp results)."""
import asyncio
import json
import tempfile
import unittest
from pathlib import Path

from gates import g1_codex_probe as g1
from tests.fakes import (FakeCodexDesktop, codex_rollout, codex_row, make_codex_db, test_paths,
                         write_chatgpt_metadata)

T1 = '0000aa03-0000-7000-8000-000000000003'
T2 = '0000aa02-0000-7000-8000-000000000002'
FAST = ['--timeout', '1', '--rollout-wait', '1', '--finish-wait', '0.3', '--poll', '0.05', '--busy-wait', '1']


class G1Desktop(FakeCodexDesktop):
    """The Task 7 fake plus: stream pushes, busy-while-active errors, a reply only at turn completion,
    and a distinct error for a wrong method version."""

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.busy_when_active = False
        self.reply_at_completion = False
        self.wrong_version_error = None

    async def push(self, thread_id, change):
        for writer, client_id in list(self._clients.items()):
            await self._send(writer, self._state_changed(thread_id, change, client_id))

    async def _owner(self, message, writer, reply):
        if self.wrong_version_error and message.get('version') != 1:
            await self._send(writer, {**reply, 'resultType': 'error', 'error': self.wrong_version_error})
            return
        await super()._owner(message, writer, reply)

    async def _start_turn(self, message, writer, reply):
        thread_id = (message.get('params') or {}).get('conversationId')
        if self.busy_when_active and self.status.get(thread_id) == 'active':
            await self._send(writer, {**reply, 'resultType': 'error', 'error': self.busy_error})
            return
        if not self.reply_at_completion:
            await super()._start_turn(message, writer, reply)
            return
        text = message['params']['turnStart']['request']['input'][0]['text']
        self.turns.append((thread_id, text))
        with open(self.rollouts[thread_id], 'a') as f:
            f.write(json.dumps({'type': 'response_item', 'payload': {'type': 'message', 'role': 'user',
                                'content': [{'type': 'input_text', 'text': text}]}}) + '\n')
            f.write(json.dumps({'type': 'event_msg', 'payload': {'type': 'task_complete'}}) + '\n')
        await self._send(writer, {**reply, 'resultType': 'success', 'method': 'thread-follower-start-turn',
                                  'handledByClientId': self.OWNER, 'result': {'result': {'turn': {'id': 't9'}}}})


class G1Case(unittest.IsolatedAsyncioTestCase):
    title = 'relay scratch'

    async def asyncSetUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.paths = test_paths(self.tmp.name)
        self.results = Path(self.tmp.name) / 'results'
        self.rollout = codex_rollout(self.paths, T1)
        make_codex_db(self.paths, [codex_row(T1, title=self.title, rollout_path=str(self.rollout))])
        write_chatgpt_metadata(self.paths, '26.930.61225')
        self.desktop = G1Desktop(self.paths.codex_ipc_socket, owned={T1}, on_screen=[T1],
                                 titles={T1: self.title}, rollouts={T1: self.rollout})
        await self.desktop.start()
        self.lines = []

    async def asyncTearDown(self):
        await self.desktop.stop()
        self.tmp.cleanup()

    async def gate(self, *argv):
        code = await g1.amain([*argv, '--results-dir', str(self.results), '--request-timeout', '1'],
                              paths=self.paths, out=self.lines.append)
        saved = [line for line in self.lines if line.startswith('Saved: ')][-1]
        path = Path(saved.removeprefix('Saved: '))
        self.assertEqual(path.parent, self.results)
        self.assertTrue(path.name.startswith(f'g1-{argv[0]}-'))
        return code, json.loads(path.read_text())

    def flags_from(self, client_id):
        return [m['params']['following'] for m in self.desktop.sent('thread-stream-following-changed')
                if m['params']['conversationId'] == T1 and m['sourceClientId'] == client_id]


class Versions(G1Case):
    async def test_wrong_version_looks_like_not_held(self):
        code, rec = await self.gate('versions', '--thread', T1)
        self.assertEqual(code, g1.EXIT_OK)
        self.assertEqual(rec['installed']['version'], '26.930.61225')
        self.assertTrue(rec['correct_version']['held'])
        self.assertEqual(rec['wrong_version']['result'], 'no-client-found')
        self.assertEqual(rec['wrong_version']['error_text'], 'no-client-found')
        self.assertEqual(rec['wrong_version']['raw_reply']['resultType'], 'error')
        self.assertEqual([m['version'] for m in self.desktop.sent('thread-owner-discovery')], [1, 99])
        self.assertTrue(rec['verdict'].startswith('A wrong version looks exactly like "task not held"'))
        self.assertTrue(any("exact error text: 'no-client-found'" in line for line in self.lines))
        self.assertEqual(self.desktop.turns, [])
        self.assertEqual(self.desktop.sent('thread-stream-following-changed'), [])

    async def test_distinct_wrong_version_error_is_reported(self):
        self.desktop.wrong_version_error = 'unsupported-version'
        code, rec = await self.gate('versions', '--thread', T1)
        self.assertEqual(code, g1.EXIT_OK)
        self.assertEqual(rec['wrong_version']['result'], 'error-reply')
        self.assertEqual(rec['wrong_version']['error_text'], 'unsupported-version')
        self.assertIn('protocol mismatch', rec['verdict'])

    async def test_not_held_task_is_inconclusive(self):
        code, rec = await self.gate('versions', '--thread', T2)
        self.assertEqual(code, g1.EXIT_OK)
        self.assertFalse(rec['correct_version']['held'])
        self.assertTrue(rec['verdict'].startswith('INCONCLUSIVE'))

    async def test_wrong_version_override_never_sticks(self):
        client = g1.GateClient(self.paths.codex_ipc_socket)
        self.addAsyncCleanup(client.stop)
        self.assertIsNone(await client.owner_with_version(T1, 7))
        self.assertEqual(await client.owner(T1), self.desktop.OWNER)
        self.assertEqual([m['version'] for m in self.desktop.sent('thread-owner-discovery')], [7, 1])
        self.assertEqual(client.last_raw('thread-owner-discovery')['resultType'], 'success')

    async def test_missing_metadata_is_recorded_not_fatal(self):
        self.paths.chatgpt_metadata.unlink()
        code, rec = await self.gate('versions', '--thread', T1)
        self.assertEqual(code, g1.EXIT_OK)
        self.assertIsNone(rec['installed']['version'])


class Probe(G1Case):
    async def test_on_screen_task_is_probed_read_only(self):
        code, rec = await self.gate('probe')
        self.assertEqual(code, g1.EXIT_OK)
        self.assertEqual(rec['thread_id'], T1)
        self.assertTrue(rec['held'])
        self.assertTrue(rec['on_screen'])
        self.assertEqual(rec['task']['title'], 'relay scratch')
        self.assertEqual(rec['task']['runtime_status'], {'type': 'idle'})
        self.assertEqual(rec['task']['rollout_path'], str(self.rollout))
        self.assertIn('threadRuntimeStatus', rec['task']['state_keys'])
        self.assertEqual(rec['task_row']['sandbox'], 'full')
        self.assertEqual(rec['task_row']['source'], 'vscode')
        self.assertTrue(rec['scratch_title'])
        self.assertEqual(self.desktop.turns, [])
        self.assertEqual(self.flags_from('client-1'), [True, False])

    async def test_not_held(self):
        code, rec = await self.gate('probe', '--thread', T2)
        self.assertEqual(code, g1.EXIT_FAILED)
        self.assertFalse(rec['held'])
        self.assertIn('does not hold', rec['error'])

    async def test_codex_not_running(self):
        await self.desktop.stop()
        self.paths.codex_ipc_socket.unlink(missing_ok=True)
        code, rec = await self.gate('probe', '--thread', T1)
        self.assertEqual(code, g1.EXIT_FAILED)
        self.assertIn('not reachable', rec['error'])

    async def test_ambiguous_screen_needs_thread(self):
        self.desktop.on_screen = [T1, T2]
        code, rec = await self.gate('probe')
        self.assertEqual(code, g1.EXIT_FAILED)
        self.assertIn('pass --thread', rec['error'])


class StartTurn(G1Case):
    async def test_needs_explicit_scratch_flag(self):
        code, rec = await self.gate('start-turn', '--thread', T1, *FAST)
        self.assertEqual(code, g1.EXIT_REFUSED)
        self.assertIn('--i-opened-a-scratch-task', rec['refused'])
        self.assertEqual(self.desktop.connections, 0)

    async def test_success_records_raw_reply_timing_and_rollout_lines(self):
        code, rec = await self.gate('start-turn', '--i-opened-a-scratch-task', *FAST)
        self.assertEqual(code, g1.EXIT_OK)
        turn = rec['turn']
        self.assertEqual(len(self.desktop.turns), 1)
        sent = self.desktop.turns[0][1]
        self.assertTrue(sent.startswith(g1.GATE_TEXT + ' (gate run '))
        self.assertEqual(sent, turn['text'])
        self.assertEqual(turn['outcome'], 'success')
        self.assertEqual(turn['parsed'], {'turn_id': 'turn-1'})
        self.assertEqual(turn['raw_reply']['result'], {'result': {'turn': {'id': 'turn-1'}}})
        self.assertEqual(turn['raw_reply']['method'], 'thread-follower-start-turn')
        self.assertIsInstance(turn['latency_s'], float)
        self.assertEqual(turn['status_right_after'], {'type': 'active'})
        self.assertEqual(turn['returned_at'], 'turn start')
        self.assertTrue(turn['rollout']['found'])
        self.assertEqual(turn['rollout']['text_lines'], ['response_item:message'])
        self.assertIsNone(turn['turn_finished_after_s'])
        self.assertTrue(rec['verdict'].startswith('PASS: start-turn is accepted and replies at turn START'))
        request = self.desktop.sent('thread-follower-start-turn')[0]
        self.assertEqual(request['params']['turnStart']['context'], {'inheritThreadSettings': True})

    async def test_reply_at_completion_is_a_late_reply(self):
        self.desktop.reply_at_completion = True
        code, rec = await self.gate('start-turn', '--thread', T1, '--i-opened-a-scratch-task', *FAST)
        self.assertEqual(code, g1.EXIT_OK)
        self.assertEqual(rec['turn']['status_right_after'], {'type': 'idle'})
        self.assertEqual(rec['turn']['returned_at'], 'turn completion')
        self.assertEqual(rec['turn']['rollout']['after'], ['event_msg:task_complete'])
        self.assertIsNotNone(rec['turn']['turn_finished_after_s'])
        self.assertTrue(rec['verdict'].startswith('PASS (late reply)'))
        self.assertIn('"uncertain"', rec['verdict'])

    async def test_success_without_the_text_in_the_rollout_asks_to_check_the_window(self):
        self.desktop.rollouts.clear()                      # the snapshot names no rollout file
        code, rec = await self.gate('start-turn', '--thread', T1, '--i-opened-a-scratch-task', *FAST)
        self.assertEqual(code, g1.EXIT_OK)
        self.assertEqual(rec['turn']['outcome'], 'success')
        self.assertFalse(rec['turn']['rollout']['found'])
        self.assertTrue(rec['verdict'].startswith('CHECK'))
        self.assertIn('Codex window', rec['verdict'])

    async def test_refuses_a_task_not_titled_scratch(self):
        self.desktop.titles[T1] = 'Use the scratchpad in /tmp to fix the login bug'   # contains 'scratch'
        code, rec = await self.gate('start-turn', '--thread', T1, '--i-opened-a-scratch-task', *FAST)
        self.assertEqual(code, g1.EXIT_REFUSED)
        self.assertIn("is not exactly 'relay scratch'", rec['refused'])
        self.assertEqual(self.desktop.turns, [])
        self.assertEqual(self.desktop.sent('thread-follower-start-turn'), [])

    async def test_refuses_a_busy_task(self):
        self.desktop.status[T1] = 'active'
        code, rec = await self.gate('start-turn', '--thread', T1, '--i-opened-a-scratch-task', *FAST)
        self.assertEqual(code, g1.EXIT_REFUSED)
        self.assertIn('not idle', rec['refused'])
        self.assertEqual(self.desktop.turns, [])

    async def test_not_held_is_failure_without_writing(self):
        code, rec = await self.gate('start-turn', '--thread', T2, '--i-opened-a-scratch-task', *FAST)
        self.assertEqual(code, g1.EXIT_FAILED)
        self.assertEqual(self.desktop.sent('thread-follower-start-turn'), [])

    async def test_rejected_turn_means_stop(self):
        self.desktop.start_turn = 'error'
        code, rec = await self.gate('start-turn', '--thread', T1, '--i-opened-a-scratch-task', *FAST)
        self.assertEqual(code, g1.EXIT_OK)
        self.assertEqual(rec['turn']['outcome'], 'error-reply')
        self.assertEqual(rec['turn']['error'], 'invalid-request')
        self.assertEqual(rec['turn']['raw_reply']['error'], 'invalid-request')
        self.assertFalse(rec['turn']['rollout']['found'])
        self.assertTrue(rec['verdict'].startswith('FAIL: start-turn was rejected'))

    async def test_lost_reply_with_the_turn_in_the_rollout_is_uncertain(self):
        self.desktop.start_turn = 'hang'
        code, rec = await self.gate('start-turn', '--thread', T1, '--i-opened-a-scratch-task', *FAST)
        self.assertEqual(code, g1.EXIT_OK)
        self.assertEqual(rec['turn']['outcome'], 'no-reply')
        self.assertIsNone(rec['turn']['raw_reply'])
        self.assertTrue(rec['turn']['rollout']['found'])
        self.assertTrue(rec['verdict'].startswith('FALLBACK'))
        self.assertIn('"uncertain"', rec['verdict'])


class BusyTurn(G1Case):
    async def test_idle_task_is_refused_without_make_busy(self):
        code, rec = await self.gate('busy-turn', '--thread', T1, '--i-opened-a-scratch-task', *FAST)
        self.assertEqual(code, g1.EXIT_REFUSED)
        self.assertIn('not mid-turn', rec['refused'])
        self.assertEqual(self.desktop.turns, [])

    async def test_make_busy_then_busy_error_is_classified(self):
        self.desktop.busy_when_active = True
        code, rec = await self.gate('busy-turn', '--thread', T1, '--i-opened-a-scratch-task', '--make-busy', *FAST)
        self.assertEqual(code, g1.EXIT_OK)
        self.assertEqual(len(self.desktop.turns), 1)
        self.assertTrue(self.desktop.turns[0][1].startswith(g1.BUSY_SETUP_TEXT))
        self.assertEqual(rec['setup_turn']['outcome'], 'success')
        self.assertEqual(rec['status_before_probe'], {'type': 'active'})
        probe = rec['probe']
        self.assertEqual(probe['outcome'], 'error-reply')
        self.assertEqual(probe['error'], self.desktop.busy_error)
        self.assertEqual(probe['raw_reply'], {'type': 'response', 'requestId': probe['raw_reply']['requestId'],
                                              'resultType': 'error', 'error': self.desktop.busy_error})
        self.assertTrue(probe['busy_classifier'])
        self.assertFalse(probe['rollout']['found'])
        self.assertTrue(rec['verdict'].startswith('PASS: the busy error'))

    async def test_unmatched_busy_text_asks_to_pin_it(self):
        self.desktop.busy_when_active = True
        self.desktop.busy_error = 'turn-conflict'
        code, rec = await self.gate('busy-turn', '--thread', T1, '--i-opened-a-scratch-task', '--make-busy', *FAST)
        self.assertEqual(code, g1.EXIT_OK)
        self.assertFalse(rec['probe']['busy_classifier'])
        self.assertTrue(rec['verdict'].startswith('ACTION'))
        self.assertIn("'turn-conflict'", rec['verdict'])

    async def test_users_own_running_turn_counts_as_busy(self):
        self.desktop.status[T1] = 'active'
        code, rec = await self.gate('busy-turn', '--thread', T1, '--i-opened-a-scratch-task', *FAST)
        self.assertEqual(code, g1.EXIT_OK)
        self.assertNotIn('setup_turn', rec)
        self.assertEqual(len(self.desktop.turns), 1)
        self.assertTrue(self.desktop.turns[0][1].startswith(g1.BUSY_PROBE_TEXT))
        self.assertTrue(rec['verdict'].startswith('ACCEPTED WHILE BUSY'))
        self.assertTrue(rec['probe']['rollout']['found'])

    async def test_busy_turn_also_refuses_non_scratch(self):
        self.desktop.titles[T1] = 'Real work'
        self.desktop.status[T1] = 'active'
        code, rec = await self.gate('busy-turn', '--thread', T1, '--i-opened-a-scratch-task', *FAST)
        self.assertEqual(code, g1.EXIT_REFUSED)
        self.assertEqual(self.desktop.turns, [])


class Follow(G1Case):
    async def drive(self, *steps):
        for delay, action in steps:
            await asyncio.sleep(delay)
            await action()

    async def test_counts_frames_transitions_and_unfollows(self):
        active = {'type': 'patches', 'revision': 3,
                  'patches': [{'op': 'replace', 'path': ['threadRuntimeStatus'], 'value': {'type': 'active'}}]}
        idle = {'type': 'patches', 'revision': 4,
                'patches': [{'op': 'replace', 'path': ['threadRuntimeStatus', 'type'], 'value': 'idle'},
                            {'op': 'add', 'path': ['turns', 0], 'value': {'secret': 'body text'}}]}
        driver = asyncio.create_task(self.drive(
            (0.3, lambda: self.desktop.push(T1, active)),
            (0.2, lambda: self.desktop.announce(T1, False)),
            (0.2, lambda: self.desktop.push(T1, idle))))
        code, rec = await self.gate('follow', '--thread', T1, '--minutes', '0.025', '--tick-seconds', '0.5',
                                    '--poll-seconds', '0.2')
        await driver
        self.assertEqual(code, g1.EXIT_OK)
        self.assertEqual([s['status'] for s in rec['status_transitions_stream']], ['idle', 'active', 'idle'])
        self.assertEqual(rec['status_transitions_poll'][0]['status'], 'idle')
        self.assertEqual(rec['patch_heads'], {'threadRuntimeStatus': 2, 'turns': 1})
        self.assertEqual(rec['change_types']['snapshot'], 1)
        self.assertGreaterEqual(rec['totals']['frames'], 5)
        self.assertGreater(rec['totals']['bytes'], 0)
        self.assertGreaterEqual(len(rec['intervals']), 2)
        self.assertTrue(all(row['held'] for row in rec['intervals']))
        self.assertEqual([c['on_screen'] for c in rec['on_screen_changes']], [False])
        self.assertTrue(rec['on_screen_at_start'])
        self.assertTrue(rec['held_at_end'])
        self.assertFalse(rec['interrupted'])
        self.assertNotIn('body text', json.dumps(rec))
        # probe snapshot (follow+unfollow), then the long follow, then the final unfollow
        self.assertEqual(self.flags_from('client-1'), [True, False, True, False])
        self.assertTrue(rec['verdict'].startswith('HELD at the end'))

    async def test_task_dropped_by_window_is_reported(self):
        async def drop():
            self.desktop.owned.discard(T1)
        driver = asyncio.create_task(self.drive((0.3, drop)))
        code, rec = await self.gate('follow', '--thread', T1, '--minutes', '0.015', '--tick-seconds', '0.4',
                                    '--poll-seconds', '0')
        await driver
        self.assertEqual(code, g1.EXIT_OK)
        self.assertFalse(rec['held_at_end'])
        self.assertFalse(rec['intervals'][-1]['held'])
        self.assertEqual(rec['status_transitions_poll'], [])
        self.assertEqual(self.flags_from('client-1'), [True, False, True])
        self.assertTrue(rec['verdict'].startswith('NOT HELD'))

    async def test_ctrl_c_still_unfollows_and_saves(self):
        task = asyncio.create_task(self.gate('follow', '--thread', T1, '--minutes', '5', '--tick-seconds', '60',
                                             '--poll-seconds', '0'))
        for _ in range(100):
            await asyncio.sleep(0.02)
            if len(self.flags_from('client-1')) == 3:
                break
        task.cancel()
        code, rec = await task
        self.assertEqual(code, g1.EXIT_OK)
        self.assertTrue(rec['interrupted'])
        self.assertEqual(self.flags_from('client-1'), [True, False, True, False])


class Helpers(unittest.TestCase):
    def test_runtime_status_in(self):
        self.assertEqual(g1.runtime_status_in({'type': 'snapshot', 'conversationState': {
            'threadRuntimeStatus': {'type': 'idle'}}}), 'idle')
        self.assertEqual(g1.runtime_status_in({'type': 'patches', 'patches': [
            {'path': '/threadRuntimeStatus/type', 'value': 'active'}]}), 'active')
        self.assertIsNone(g1.runtime_status_in({'type': 'patches', 'patches': [{'path': ['turns'], 'value': 1}]}))
        self.assertIsNone(g1.runtime_status_in('garbage'))

    def test_is_scratch(self):
        self.assertTrue(g1.is_scratch('Relay SCRATCH'))
        self.assertTrue(g1.is_scratch('  relay scratch '))
        self.assertFalse(g1.is_scratch('Fix login bug'))
        self.assertFalse(g1.is_scratch('Use the scratchpad in /tmp to fix the login bug'))
        self.assertFalse(g1.is_scratch('relay scratch 2'))
        self.assertFalse(g1.is_scratch(None))

    def test_shape_hides_values(self):
        self.assertEqual(g1.shape({'a': 'secret', 'b': [{'c': 1}]}), {'a': 'str', 'b': [{'c': 'int'}, 'len=1']})

    def test_returned_at(self):
        self.assertEqual(g1.returned_at('active', {}), 'turn start')
        self.assertEqual(g1.returned_at('idle', {'completed_after': True}), 'turn completion')
        self.assertEqual(g1.returned_at('idle', {'completed_after': False}), 'unclear')
        self.assertEqual(g1.returned_at(None, {}), 'unknown (no snapshot)')

    def test_scan_rollout_missing_file(self):
        self.assertEqual(g1.scan_rollout('/nonexistent/rollout.jsonl', 'gate text')['exists'], False)
        self.assertFalse(g1.scan_rollout(None, 'gate text')['found'])

    def test_scan_rollout_finds_only_this_runs_text(self):
        text = g1.turn_text(g1.GATE_TEXT)
        rows = [{'type': 'response_item', 'payload': {'type': 'message', 'content': [
                    {'type': 'input_text', 'text': g1.turn_text(g1.GATE_TEXT)}]}},          # an earlier run
                {'type': 'response_item', 'payload': {'type': 'message', 'content': [
                    {'type': 'input_text', 'text': text}]}},
                {'type': 'event_msg', 'payload': {'type': 'task_complete'}}]
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / 'rollout.jsonl'
            path.write_text(''.join(json.dumps(row) + '\n' for row in rows) + 'not json\n')
            scan = g1.scan_rollout(path, text)
        self.assertTrue(scan['found'])
        self.assertEqual(scan['text_lines'], ['response_item:message'])
        self.assertEqual(scan['after'], ['event_msg:task_complete', '?'])
        self.assertTrue(scan['completed_after'])

    def test_turn_text_is_unique_and_survives_json(self):
        self.assertNotEqual(g1.turn_text(g1.GATE_TEXT), g1.turn_text(g1.GATE_TEXT))
        for text in (g1.GATE_TEXT, g1.BUSY_SETUP_TEXT, g1.BUSY_PROBE_TEXT):
            tagged = g1.turn_text(text)
            self.assertTrue(tagged.startswith(text + ' (gate run '))
            self.assertEqual(json.dumps(tagged)[1:-1], tagged)    # so it shows verbatim in a JSON rollout line


if __name__ == '__main__':
    unittest.main()
