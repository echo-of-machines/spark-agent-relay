import asyncio
import dataclasses
import tempfile
import unittest
from pathlib import Path

from spark_session_relay import config
from spark_session_relay.config import Paths
from spark_session_relay.model import (FINAL_STATES, NOT_DELIVERED_STATES, NOTICE_KINDS, Endpoint, Message, MsgState, Pair,
                           Side)
from spark_session_relay.transports import Transport, journal_target, target_hook
from tests import fakes


class Foundation(unittest.TestCase):
    def test_package_init_is_empty(self):
        # The stdlib-only CLI and tests import spark_session_relay.config without pulling in aiohttp.
        import spark_session_relay
        self.assertEqual(Path(spark_session_relay.__file__).read_text(), '')

    def test_paths_for_test_keeps_everything_under_root(self):
        with tempfile.TemporaryDirectory() as tmp:
            paths = Paths.for_test(tmp)
            for name in ('journal_dir', 'api_socket', 'lock_file', 'reply_socket', 'claude_sessions_dir',
                         'claude_user_settings', 'codex_state_db', 'codex_ipc_socket', 'pause_flag'):
                self.assertTrue(str(getattr(paths, name)).startswith(tmp), name)
            for name in ('proc_root', 'managed_settings', 'claude_desktop_exe', 'chatgpt_exe', 'codex_exe',
                         'chatgpt_metadata', 'shared_tmp_root'):
                self.assertTrue(str(getattr(paths, name)).startswith(tmp), name)

    def test_default_paths(self):
        paths = Paths.default()
        self.assertEqual(paths.reply_socket.name, 'spark-session-relay.sock')
        self.assertEqual(paths.reply_socket.parent.name, 'cc-socks')
        self.assertEqual(paths.state_dir.name, 'spark-session-relay')
        self.assertEqual(config.BOARD_PORT, 7789)

    def test_basic_limits_only(self):
        # No budget, chatter guard, idle end, dormancy, still-queued notice or watchdog.
        for name in ('DEFAULT_BUDGET', 'EXTEND_STEP_MAX', 'BUDGET_CEILING', 'BUDGET_LOW_WARN', 'CHATTER_LEN',
                     'CHATTER_WARN', 'CHATTER_END', 'IDLE_TIMEOUT_S', 'DORMANT_AFTER_S', 'STILL_QUEUED_NOTICE_S',
                     'NOTICE_PENDING_MAX_S', 'WATCHDOG_CLAUDE_POLL_S', 'WATCHDOG_CODEX_POLL_S'):
            self.assertFalse(hasattr(config, name), name)
        self.assertEqual((config.RECEIPT_WAIT_S, config.DUP_WINDOW_S, config.BODY_MAX_BYTES), (3.0, 300, 204800))

    def test_side_and_states(self):
        self.assertEqual(Side.ANTIGRAVITY.label, 'Antigravity')
        self.assertEqual(Side.CODEX.label, 'Codex')
        self.assertNotIn(MsgState.UNCERTAIN, FINAL_STATES)
        self.assertNotIn(MsgState.DELIVERED, NOT_DELIVERED_STATES)
        self.assertTrue(NOT_DELIVERED_STATES <= FINAL_STATES)
        self.assertEqual(NOTICE_KINDS, ('not_delivered', 'ended', 'restart', 'uncertain'))

    def test_pair_holds_no_topic_budget_or_timers(self):
        self.assertEqual([f.name for f in dataclasses.fields(Pair)],
                         ['id', 'created_at', 'initiator', 'claude', 'codex', 'state', 'seq', 'ended_at',
                          'ended_by', 'end_reason', 'requires_seq', 'antigravity'])
        self.assertLessEqual({'body', 'sha256', 'req_id', 'reported', 'notice_kind'},
                             {f.name for f in dataclasses.fields(Message)})

    def test_pair_helpers(self):
        pair = Pair('0f3a9c1e-1111-4222-8333-944445555666', 1.0, Side.CLAUDE,
                    Endpoint(Side.CLAUDE, 'local_x', 'C', '/c'), Endpoint(Side.CODEX, 'thread-1', 'X', '/x'))
        self.assertEqual((pair.state, pair.seq), ('active', 0))
        self.assertEqual(pair.short_id, '0f3a')
        self.assertIs(pair.endpoint(Side.CODEX), pair.codex)
        self.assertIs(pair.member_side('thread-1'), Side.CODEX)
        self.assertIsNone(pair.member_side('other'))
        self.assertEqual(Endpoint.from_json(pair.claude.to_json()), pair.claude)

    def test_transport_protocol(self):
        for name in ('start', 'stop', 'readiness', 'deliver', 'describe'):
            self.assertTrue(callable(getattr(Transport, name)), name)
        self.assertFalse(hasattr(Transport, 'watch'))
        self.assertFalse(hasattr(Transport, 'settle'))
        self.assertIn('on_receipt', Transport.__annotations__)

    def test_fakes_build_a_live_claude_session_and_codex_tree(self):
        with tempfile.TemporaryDirectory() as tmp:
            paths = fakes.test_paths(tmp)
            session = fakes.add_claude_session(paths, pid=1234, start='777')
            try:
                stat = (paths.proc_root / '1234' / 'stat').read_text()
                self.assertEqual(stat.rsplit(') ', 1)[1].split()[19], '777')
                self.assertTrue(session['socket_path'].is_socket())
            finally:
                session['socket'].close()
            shell = fakes.add_codex_process_tree(paths, thread_id='t-1')
            env = (paths.proc_root / str(shell) / 'environ').read_bytes()
            self.assertIn(b'CODEX_THREAD_ID=t-1', env)
            fakes.make_codex_db(paths, [fakes.codex_row('t-1')])
            self.assertTrue(paths.codex_state_db.exists())


class TargetHookTests(unittest.IsolatedAsyncioTestCase):
    """journal_target(): a transport journals its exact target right before it writes."""

    def test_outside_a_dispatcher_write_it_does_nothing(self):
        self.assertIsNone(journal_target({'pid': 1}))

    def test_the_hook_gets_a_copy_of_the_target(self):
        seen, info = [], {'pid': 4242, 'proc_start': '5000'}
        with target_hook(seen.append):
            journal_target(info)
        info['pid'] = 1
        self.assertEqual(seen, [{'pid': 4242, 'proc_start': '5000'}])

    def test_a_failed_journal_write_raises_so_the_transport_does_not_write(self):
        def disk_full(info):
            raise OSError('No space left on device')
        with target_hook(disk_full):
            with self.assertRaises(OSError):
                journal_target({'pid': 1})

    def test_the_hook_ends_with_its_block_even_after_an_error(self):
        seen = []
        with self.assertRaises(RuntimeError):
            with target_hook(seen.append):
                raise RuntimeError('deliver failed')
        journal_target({'pid': 1})
        self.assertEqual(seen, [])

    async def test_concurrent_writes_each_journal_to_their_own_hook(self):
        claude, codex, go = [], [], asyncio.Event()

        async def deliver(hook, info):
            with target_hook(hook):
                await go.wait()              # both writes are in progress at once
                journal_target(info)

        tasks = [asyncio.create_task(deliver(claude.append, {'to': 'claude'})),
                 asyncio.create_task(deliver(codex.append, {'to': 'codex'}))]
        await asyncio.sleep(0)
        go.set()
        await asyncio.gather(*tasks)
        self.assertEqual((claude, codex), ([{'to': 'claude'}], [{'to': 'codex'}]))


if __name__ == '__main__':
    unittest.main()
