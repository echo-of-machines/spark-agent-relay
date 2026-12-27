"""Queue resume uses a single URL for one verified waiting task. No real apps."""
from contextlib import closing
import json
import sqlite3
from unittest.mock import patch

from spark_agent_relay.codex import wake
from spark_agent_relay.model import CODEX_QUEUE_ACCEPTED, Delivery, MsgState
from spark_agent_relay.monitor import Monitor
from tests.fakes import add_codex_process_tree, make_file, remove_proc, set_proc_cmdline
from tests.test_service import CLAUDE_ID, CODEX_ID, CODEX_2, ServiceCase


class QueueWake(ServiceCase):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        add_codex_process_tree(self.paths, thread_id=CODEX_ID)
        self.bundle = self.paths.chatgpt_exe.parent / 'resources/app.asar'
        make_file(self.bundle, 'case"threads" "wake" kind:"wakeQueuedThread" wakeQueuedThread: thread/queue/list')
        self.home = self.paths.codex_home
        self.home.mkdir(parents=True, exist_ok=True)
        self.history = self.home / 'thread_history_1.sqlite'
        self.queue = self.home / 'queue_1.sqlite'
        with closing(sqlite3.connect(self.history)) as db, db:
            db.execute('CREATE TABLE thread_turns(thread_id,turn_id,status,rollout_ordinal)')
            db.execute('CREATE TABLE thread_items(thread_id,turn_id,item_type,item_json,rollout_ordinal)')
            db.execute("INSERT INTO thread_turns VALUES (?,1,'completed',1)", (CODEX_ID,))
        self.sql('CREATE TABLE queued_items(thread_id,id,queue_order,payload_json)')
        self.launch = self.enterContext(patch('spark_agent_relay.codex.wake.subprocess.Popen'))

    def sql(self, statement, args=()):
        with closing(sqlite3.connect(self.queue)) as db, db:
            db.execute(statement, args)

    async def enqueue(self, reply=False):
        self.codex.script = [Delivery(MsgState.DELIVERED, CODEX_QUEUE_ACCEPTED, info={'queue_id': 'receipt'})]
        if reply:
            await self.pair(self.from_codex, CLAUDE_ID)
            await self.send()
        else:
            await self.pair()
        pair = self.live_pair()
        msg = self.messages(pair)[-1]
        self.assertEqual(msg.detail, CODEX_QUEUE_ACCEPTED)
        self.sql("INSERT INTO queued_items VALUES (?, 'receipt', 1, ?)",
                 (CODEX_ID, json.dumps({'UserInput': {'client_id': msg.uuid}})))
        self.notes.clear()
        self.clock.t += 30
        return pair, msg

    async def test_wake_once_including_restart_never_submit_again(self):
        pair, msg = await self.enqueue()
        self.clock.t -= 29
        await self.service.tick()
        self.launch.assert_not_called()
        self.clock.t += 30
        await self.service.tick()
        self.service.monitor = Monitor(self.paths, self.store, self.clock, self.service._notify_desktop)
        await self.service.tick()
        self.launch.assert_called_once()
        self.assertEqual(self.launch.call_args.args[0],
                         [str(self.paths.chatgpt_exe), 'codex://threads/wake/' + CODEX_ID])
        self.assertEqual(len(self.codex.sent), 1)
        self.assertEqual(msg.state, MsgState.DELIVERED)
        self.assertFalse(self.notes)
        self.clock.t += 601
        await self.service.tick()
        self.assertIn(pair.short_id + '#1', self.notes[0][1])
        self.assertEqual(len(self.codex.sent), 1)
        self.launch.assert_called_once()

    async def test_reply_waiting_across_a_new_request(self):
        pair, msg = await self.enqueue(reply=True)
        await self.send(self.from_codex, body='A second, independent question about this feature.')
        await self.service.tick()
        self.launch.assert_called_once()
        self.assertEqual(msg.seq, 2)
        self.assertEqual(len(self.codex.sent), 1)

    async def test_dead_desktop_helper_process_and_unsupported_version(self):
        await self.enqueue()
        self.bundle.write_text('older build')
        await self.service.tick()
        self.bundle.write_text('case"threads" "wake" kind:"wakeQueuedThread" wakeQueuedThread: thread/queue/list')
        set_proc_cmdline(self.paths, 4500, ['ChatGPT', '--type=renderer'])
        await self.service.tick()
        remove_proc(self.paths, 4500)
        await self.service.tick()
        self.launch.assert_not_called()

    async def test_missing_receipt_wrong_thread_client_or_earlier_draft(self):
        await self.enqueue()
        self.sql("INSERT INTO queued_items VALUES (?, 'draft', 0, '{}')", (CODEX_ID,))
        await self.service.tick()
        self.sql("DELETE FROM queued_items WHERE id='draft'")
        self.sql("UPDATE queued_items SET thread_id=?", (CODEX_2,))
        await self.service.tick()
        self.sql("UPDATE queued_items SET thread_id=?,id='other'", (CODEX_ID,))
        await self.service.tick()
        self.sql("""UPDATE queued_items SET id='receipt',payload_json='{}'""")
        await self.service.tick()
        self.sql('DELETE FROM queued_items')
        await self.service.tick()
        self.launch.assert_not_called()

    async def test_no_wake_while_busy_interrupted_or_already_observed(self):
        pair, msg = await self.enqueue()
        for status in ('inProgress', 'interrupted', 'failed', 'unknown'):
            with closing(sqlite3.connect(self.history)) as db, db:
                db.execute('UPDATE thread_turns SET status=?', (status,))
            await self.service.tick()
        with closing(sqlite3.connect(self.history)) as db, db:
            db.execute("UPDATE thread_turns SET status='completed'")
            db.execute("INSERT INTO thread_items VALUES (?,1,'userMessage',?,2)",
                       (CODEX_ID, json.dumps({'clientId': msg.uuid})))
        await self.service.tick()
        self.launch.assert_not_called()

    async def test_pause_end_and_revoked_access(self):
        pair, msg = await self.enqueue()
        self.paths.pause_flag.touch()
        await self.service.tick()
        self.paths.pause_flag.unlink()
        self.task.sandbox = 'restricted'
        await self.service.tick()
        self.task.sandbox = 'full'
        self.store.end_pair(pair.id, 'claude', '')
        await self.service.tick()
        self.launch.assert_not_called()

    async def test_pause_during_readiness_does_not_spend_the_wake(self):
        await self.enqueue()
        def pause(*args):
            self.paths.pause_flag.touch()
            return True

        with patch.object(wake, 'ready', pause):
            await self.service.tick()
        self.launch.assert_not_called()
        self.paths.pause_flag.unlink()
        await self.service.tick()
        self.launch.assert_called_once()

    async def test_history_missing_or_incomplete_leaves_queue_alone(self):
        await self.enqueue()
        with closing(sqlite3.connect(self.history)) as db, db:
            db.execute('DELETE FROM thread_turns')
        await self.service.tick()
        self.history.unlink()
        await self.service.tick()
        self.assertFalse(self.history.exists())
        self.launch.assert_not_called()

    async def test_launch_failure_keeps_receipt_and_never_requeues(self):
        pair, msg = await self.enqueue()
        self.launch.side_effect = OSError('cannot launch')
        with self.assertLogs(wake.log, 'WARNING'):
            await self.service.tick()
        await self.service.tick()
        self.launch.assert_called_once()
        self.assertEqual((msg.state, len(self.codex.sent)), (MsgState.DELIVERED, 1))
        self.assertEqual(self.store.target_for(msg)['queue_id'], 'receipt')

    async def test_never_pass_non_uuid_routes(self):
        for thread in ('new', '../new', CODEX_ID+'?prompt=x', CODEX_ID+'#x'):
            wake.request(self.paths, thread)
        self.launch.assert_not_called()
