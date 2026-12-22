"""CodexTransport against a fake Codex Desktop and a fake state_5.sqlite (hermetic)."""
import asyncio
import json
import os
import sqlite3
import stat
import tempfile
import time
import unittest
import uuid
from contextlib import closing

from spark_session_relay.codex.ipc import CodexIPCClient
from spark_session_relay.codex.transport import CodexTransport, sandbox_class
from spark_session_relay.model import CodexTask, Message, MsgState, Readiness, Side
from tests.fakes import (FakeCodexDesktop, codex_rollout, codex_row, make_codex_db, make_file, test_paths,
                         write_chatgpt_metadata)

HELD = '0000aa03-0000-7000-8000-000000000003'
BUSY = '019e8287-1111-7000-8000-000000000001'
CLOSED = '0000aa01-0000-7000-8000-000000000001'
EXEC = '019a0000-0000-7000-8000-00000000e0ec'
ARCHIVED = '019b0000-0000-7000-8000-0000000a0c00'
INSTALLED = '26.930.61225'


def message(body='please review the login fix'):
    return Message(id=str(uuid.uuid4()), uuid=str(uuid.uuid4()), pair_id='pair-1', seq=1, sender=Side.CLAUDE,
                   recipient=Side.CODEX, kind='message', body=body, sha256='0' * 64, req_id=None,
                   created_at=1000.0)


def titled(msg):
    return f'From Spark Session Relay [Claude session "Fix login bug" · pair 7f3a · 14:32]:\n{msg.body}'


async def eventually(predicate, timeout=1.0):
    deadline = time.monotonic() + timeout
    while not predicate():
        if time.monotonic() > deadline:
            raise AssertionError('condition not reached')
        await asyncio.sleep(0.01)


class TransportTestCase(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.paths = test_paths(self.tmp.name)
        write_chatgpt_metadata(self.paths, INSTALLED)
        self.rollout = codex_rollout(self.paths, HELD, [{'type': 'session_meta'}])
        make_codex_db(self.paths, [
            codex_row(HELD, title='Fix login bug', cwd='/work/app', updated_at=300, rollout_path=str(self.rollout)),
            codex_row(BUSY, title='Refactor relay', cwd='/work/relay', sandbox='danger-full-access', updated_at=200),
            codex_row(CLOSED, title='Old docs task', cwd='/work/docs', sandbox='managed', updated_at=100),
            codex_row(EXEC, title='ai-today run', source='exec', updated_at=400),
            codex_row(ARCHIVED, title='Archived login', archived=1, updated_at=500)])
        self.desktop = FakeCodexDesktop(self.paths.codex_ipc_socket, owned={HELD, BUSY, EXEC, ARCHIVED},
                                        status={BUSY: 'active'}, on_screen=[HELD],
                                        titles={HELD: 'Fix login bug', BUSY: 'Refactor relay'})
        await self.desktop.start()
        self.t = self.make_transport(self.paths)
        await self.t.start()

    def make_transport(self, paths):
        client = CodexIPCClient(paths.codex_ipc_socket)
        client.request_timeout = 1.0
        client.reply_grace = 0.05
        transport = CodexTransport(paths, client=client)
        transport.discovery_timeout = 2.0
        self.addAsyncCleanup(transport.stop)
        return transport

    async def asyncTearDown(self):
        await self.t.stop()
        await self.desktop.stop()
        self.tmp.cleanup()

    async def stop_desktop(self):
        await self.desktop.stop()
        await eventually(lambda: not self.t.client.connected)

    def meta(self):
        return json.loads(self.paths.meta_file.read_text())

    def follows(self):
        return self.desktop.sent('thread-stream-following-changed')


class TaskRows(TransportTestCase):
    async def test_row_fields(self):
        self.assertEqual(self.t.task_row(HELD), {
            'id': HELD, 'title': 'Fix login bug', 'cwd': '/work/app', 'updated_at': 300, 'source': 'vscode',
            'sandbox': 'full', 'approval': 'never', 'rollout_path': str(self.rollout), 'archived': False})
        self.assertEqual(self.t.task_row(EXEC)['source'], 'exec')
        self.assertTrue(self.t.task_row(ARCHIVED)['archived'])

    async def test_sandbox_classes(self):
        cases = {'{"type": "disabled"}': 'full', '{"type": "danger-full-access"}': 'full',
                 '{"type": "managed", "network": "restricted"}': 'restricted',
                 '{"type": "workspace-write"}': 'restricted', '{"type": "read-only"}': 'restricted',
                 'not json': 'unknown', '{"mode": "x"}': 'unknown', 'null': 'unknown',
                 '"disabled"': 'unknown', '': 'unknown', None: 'unknown'}
        rows = []
        for i, policy in enumerate(cases):
            row = codex_row(f'sandbox-{i}')
            row['sandbox_policy'] = policy
            rows.append(row)
        make_codex_db(self.paths, rows)
        for i, (policy, expected) in enumerate(cases.items()):
            self.assertEqual(self.t.task_row(f'sandbox-{i}')['sandbox'], expected, policy)
            self.assertEqual(sandbox_class(policy), expected, policy)

    async def test_missing_row_and_missing_database(self):
        self.assertIsNone(self.t.task_row('no-such-thread'))
        other = test_paths(os.path.join(self.tmp.name, 'empty'))
        self.assertIsNone(self.make_transport(other).task_row(HELD))
        self.assertFalse(other.codex_state_db.exists())

    async def test_reads_never_write_codex_state(self):
        def tree():
            return {str(p): (p.stat().st_size, p.stat().st_mtime_ns)
                    for p in self.paths.codex_home.rglob('*') if p.is_file()}
        before = tree()
        self.t.task_row(HELD)
        self.t.gone_for_good(HELD)
        await self.t.tasks()
        await self.t.tasks('login', include_closed=True)
        self.assertEqual(tree(), before)


class SidebarNames(TransportTestCase):
    """The title agents and the user see is the sidebar name (`threads.name`: the user's rename, or Codex's own
    generated name). `threads.title` holds the first message and must stay private. Seen live
    2026-10-14 (ChatGPT 26.930.61225): a task renamed "relay scratch" kept its first message in `title`."""

    def add_task(self, name, title):
        thread_id = str(uuid.uuid4())
        make_codex_db(self.paths, [codex_row(thread_id, title=title, name=name, updated_at=600)])
        return thread_id

    async def test_the_sidebar_name_is_the_title(self):
        thread_id = self.add_task('relay scratch', 'relay scratch: a test task for Spark Session Relay. Just reply OK.')
        self.assertEqual(self.t.task_row(thread_id)['title'], 'relay scratch')

    async def test_no_prompt_disclosure_when_there_is_no_name(self):
        for name in (None, ''):
            thread_id = self.add_task(name, 'Fix the flaky test')
            self.assertEqual(self.t.task_row(thread_id)['title'], 'Untitled task')

    async def test_find_matches_the_sidebar_name_not_the_first_message(self):
        thread_id = self.add_task('Payments refactor', 'please look at the billing module')
        self.desktop.owned.add(thread_id)
        self.assertEqual([t.title for t in await self.t.tasks('payments')], ['Payments refactor'])
        self.assertEqual(await self.t.tasks('billing'), [])

    async def test_an_older_task_list_without_names_still_reads(self):
        db = self.paths.codex_state_db
        db.unlink()
        with closing(sqlite3.connect(db)) as conn, conn:
            conn.execute('CREATE TABLE threads (id TEXT PRIMARY KEY, rollout_path TEXT, updated_at INTEGER, '
                         'source TEXT, cwd TEXT, title TEXT, sandbox_policy TEXT, approval_mode TEXT, '
                         'archived INTEGER)')
            conn.execute('INSERT INTO threads VALUES (?,?,?,?,?,?,?,?,?)',
                         (HELD, '', 300, 'vscode', '/work/app', 'Fix login bug', '{"type":"disabled"}', 'never', 0))
        self.assertEqual(self.t.task_row(HELD)['title'], 'Untitled task')
        self.assertFalse(self.t.gone_for_good(HELD))


class GoneForGood(TransportTestCase):
    """A pair ends when its Codex task is archived or deleted. A task list that cannot be read
    proves nothing, so it never ends a pair."""

    async def test_open_closed_and_other_tasks_are_not_gone(self):
        for thread_id in (HELD, BUSY, CLOSED, EXEC):
            with self.subTest(thread_id=thread_id):
                self.assertFalse(self.t.gone_for_good(thread_id))

    async def test_archived_or_deleted_is_gone(self):
        self.assertTrue(self.t.gone_for_good(ARCHIVED))
        self.assertTrue(self.t.gone_for_good('no-such-thread'))

    async def test_an_unreadable_task_list_is_not_proof(self):
        with self.assertLogs('spark_session_relay.codex.transport', 'WARNING'):
            self.paths.codex_state_db.write_bytes(b'not a database' * 100)
            self.assertFalse(self.t.gone_for_good('no-such-thread'))
            self.assertIsNone(self.t.task_row(HELD))
        self.paths.codex_state_db.unlink()
        with closing(sqlite3.connect(self.paths.codex_state_db)) as db, db:
            db.execute('CREATE TABLE other (id TEXT)')                # a changed schema
        self.assertFalse(self.t.gone_for_good('no-such-thread'))
        self.paths.codex_state_db.unlink()                            # moved by an update
        self.assertFalse(self.t.gone_for_good('no-such-thread'))


class Discovery(TransportTestCase):
    async def test_lists_only_held_desktop_tasks(self):
        tasks = await self.t.tasks()
        self.assertEqual([t.thread_id for t in tasks], [HELD, BUSY])
        self.assertEqual(tasks[0], CodexTask(thread_id=HELD, title='Fix login bug', cwd='/work/app',
                                             updated_at=300, held=True, status='unknown', on_screen=True,
                                             sandbox='full', approval='never'))
        self.assertEqual((tasks[1].on_screen, tasks[1].sandbox), (False, 'full'))

    async def test_include_closed_adds_tasks_not_held(self):
        tasks = await self.t.tasks(include_closed=True)
        self.assertEqual([t.thread_id for t in tasks], [HELD, BUSY, CLOSED])
        self.assertEqual((tasks[2].held, tasks[2].status, tasks[2].sandbox), (False, 'closed', 'restricted'))

    async def test_listing_never_follows_a_task(self):
        # A follow (snapshot) restarts the Codex window's 3 h unload timer, so only readiness() and
        # deliver() follow, for a task that has a message waiting.
        await self.t.tasks()
        await self.t.tasks('login', include_closed=True)
        await self.t.task(HELD)
        self.assertEqual(self.follows(), [])
        self.assertGreater(len(self.desktop.sent('thread-owner-discovery')), 0)

    async def test_slow_owner_discovery_is_unknown_not_closed(self):
        self.desktop.owner_delay = {BUSY: 30}
        self.t.discovery_timeout = 0.3
        started = time.monotonic()
        tasks = {t.thread_id: t for t in await self.t.tasks()}
        self.assertLess(time.monotonic() - started, 3)
        self.assertEqual((tasks[BUSY].held, tasks[BUSY].status), (None, 'unknown'))
        self.assertEqual(tasks[HELD].held, True)

    async def test_owner_discovery_error_is_unknown(self):
        self.desktop.owner_mode = 'hang'
        self.t.client.request_timeout = 0.2
        task = await self.t.task(HELD)
        self.assertEqual((task.held, task.status), (None, 'unknown'))

    async def test_desktop_not_running(self):
        await self.stop_desktop()
        self.assertEqual(await self.t.tasks(), [])
        tasks = await self.t.tasks(include_closed=True)
        self.assertEqual([(t.held, t.status) for t in tasks], [(False, 'closed')] * 3)

    async def test_fuzzy_query(self):
        async def ids(query, **kwargs):
            return [t.thread_id for t in await self.t.tasks(query, **kwargs)]
        self.assertEqual(await ids('login'), [HELD])
        self.assertEqual(await ids('Lgoin bug'), [HELD])
        self.assertEqual(await ids('relay'), [BUSY])
        self.assertEqual(await ids('work'), [HELD, BUSY])
        self.assertEqual(await ids(HELD[:8]), [HELD])
        self.assertEqual(await ids('zebra'), [])
        self.assertEqual(await ids('docs'), [])
        self.assertEqual(await ids('docs', include_closed=True), [CLOSED])

    async def test_only_matching_rows_are_probed(self):
        await self.t.tasks('login')
        probed = [m['params']['conversationId'] for m in self.desktop.sent('thread-owner-discovery')]
        self.assertEqual(probed, [HELD])

    async def test_single_task(self):
        task = await self.t.task(HELD)
        self.assertEqual((task.held, task.on_screen), (True, True))
        closed = await self.t.task(CLOSED)
        self.assertEqual((closed.held, closed.status), (False, 'closed'))
        for thread_id in (EXEC, ARCHIVED, 'no-such-thread'):
            self.assertIsNone(await self.t.task(thread_id))

    async def test_describe(self):
        self.assertEqual(self.t.describe(HELD), {'title': 'Fix login bug', 'cwd': '/work/app'})
        self.assertIsNone(self.t.describe('no-such-thread'))


class ReadinessChecks(TransportTestCase):
    async def test_states(self):
        self.assertEqual(await self.t.readiness(HELD), Readiness.IDLE)
        self.assertEqual(await self.t.readiness(BUSY), Readiness.BUSY)
        self.assertEqual(await self.t.readiness(CLOSED), Readiness.CLOSED)

    async def test_owner_timeout_is_unknown(self):
        self.desktop.owner_mode = 'hang'
        self.t.client.request_timeout = 0.2
        self.assertEqual(await self.t.readiness(HELD), Readiness.UNKNOWN)

    async def test_snapshot_timeout_is_unknown(self):
        self.desktop.snapshot_mode = 'none'
        self.t.client.request_timeout = 0.2
        self.assertEqual(await self.t.readiness(HELD), Readiness.UNKNOWN)

    async def test_unknown_runtime_status_is_unknown(self):
        self.desktop.status[HELD] = 'notLoaded'
        self.assertEqual(await self.t.readiness(HELD), Readiness.UNKNOWN)

    async def test_desktop_not_running_is_closed(self):
        await self.stop_desktop()
        self.assertEqual(await self.t.readiness(HELD), Readiness.CLOSED)


class Deliver(TransportTestCase):
    async def test_success_is_delivered_and_verified(self):
        msg = message()
        result = await self.t.deliver(HELD, msg, titled(msg))
        self.assertEqual((result.state, result.detail, result.info), (MsgState.DELIVERED, '', {'turn_id': 'turn-1'}))
        self.assertEqual(self.desktop.turns, [(HELD, titled(msg))])
        self.assertEqual(self.meta(), {'codex_verified_version': INSTALLED})
        self.assertEqual(stat.S_IMODE(self.paths.meta_file.stat().st_mode), 0o600)
        self.assertEqual(self.t.version_status(), {'installed': INSTALLED, 'last_verified': INSTALLED,
                                                   'warning': None, 'reachable': True})

    async def test_fresh_owner_and_idle_check_right_before_start_turn(self):
        msg = message()
        await self.t.deliver(HELD, msg, titled(msg))
        steps = [(m.get('method'), (m.get('params') or {}).get('following')) for m in self.desktop.received
                 if m.get('type') in ('request', 'broadcast') and m.get('method') != 'initialize']
        self.assertEqual(steps, [('thread-owner-discovery', None), ('thread-stream-following-changed', True),
                                 ('thread-stream-following-changed', False), ('thread-follower-start-turn', None)])
        self.assertEqual(self.desktop.connections, 1)

    async def test_unreadable_idle_check_delivers_anyway(self):
        # Fail-open: a status the relay cannot read never holds a message back.
        self.desktop.snapshot_mode = 'none'
        self.t.client.request_timeout = 0.2
        msg = message()
        self.assertEqual((await self.t.deliver(HELD, msg, titled(msg))).state, MsgState.DELIVERED)
        self.desktop.snapshot_mode, self.desktop.status[HELD] = 'ok', 'notLoaded'
        self.assertEqual((await self.t.deliver(HELD, msg, titled(msg))).state, MsgState.DELIVERED)
        self.assertEqual(len(self.desktop.turns), 2)

    async def test_no_owner_answer_requeues_without_writing(self):
        self.desktop.owner_mode = 'hang'
        self.t.client.request_timeout = 0.2
        result = await self.t.deliver(HELD, message(), 'text')
        self.assertEqual((result.state, result.requeue), (MsgState.FAILED, True))
        self.assertEqual(self.desktop.sent('thread-follower-start-turn'), [])

    async def test_busy_reply_requeues(self):
        self.desktop.start_turn = 'busy'
        result = await self.t.deliver(HELD, message(), 'text')
        self.assertEqual((result.state, result.requeue), (MsgState.FAILED, True))
        self.assertFalse(self.paths.meta_file.exists())

    async def test_task_became_busy_requeues_without_writing(self):
        self.desktop.status[HELD] = 'active'
        result = await self.t.deliver(HELD, message(), 'text')
        self.assertEqual((result.state, result.requeue), (MsgState.FAILED, True))
        self.assertEqual(self.desktop.sent('thread-follower-start-turn'), [])

    async def test_restricted_task_is_never_written_even_if_held(self):
        self.desktop.owned.add(CLOSED)
        result = await self.t.deliver(CLOSED, message(), 'text')
        self.assertEqual((result.state, result.requeue), (MsgState.FAILED, False))
        self.assertEqual(self.desktop.sent('thread-follower-start-turn'), [])

    async def test_not_held_requeues_without_writing(self):
        make_codex_db(self.paths, [codex_row(CLOSED, sandbox='disabled')])
        result = await self.t.deliver(CLOSED, message(), 'text')
        self.assertEqual((result.state, result.requeue), (MsgState.FAILED, True))
        self.assertEqual(self.desktop.sent('thread-follower-start-turn'), [])

    async def test_desktop_down_requeues(self):
        await self.stop_desktop()
        result = await self.t.deliver(HELD, message(), 'text')
        self.assertEqual((result.state, result.requeue), (MsgState.FAILED, True))

    async def test_no_client_found_after_owner_is_protocol_mismatch(self):
        self.desktop.start_turn = 'no-client-found'
        with self.assertLogs('spark_session_relay.codex.transport', 'WARNING'):
            result = await self.t.deliver(HELD, message(), 'text')
        self.assertEqual((result.state, result.detail, result.requeue),
                         (MsgState.FAILED, 'protocol mismatch suspected', False))
        self.assertIn('protocol mismatch', self.t.version_status()['warning'])
        self.desktop.start_turn = 'ok'
        msg = message()
        self.assertEqual((await self.t.deliver(HELD, msg, titled(msg))).state, MsgState.DELIVERED)
        self.assertIsNone(self.t.version_status()['warning'])

    async def test_other_error_reply_fails(self):
        self.desktop.start_turn = 'error'
        result = await self.t.deliver(HELD, message(), 'text')
        self.assertEqual((result.state, result.requeue), (MsgState.FAILED, False))
        self.assertIn('invalid-request', result.detail)

    async def test_timeout_after_write_is_uncertain(self):
        self.desktop.start_turn = 'hang'
        self.t.start_turn_timeout = 0.2
        msg = message()
        with self.assertLogs('spark_session_relay.codex.transport', 'WARNING'):
            result = await self.t.deliver(HELD, msg, titled(msg))
        self.assertEqual((result.state, result.requeue, result.info), (MsgState.UNCERTAIN, False, {}))
        self.assertEqual(self.desktop.turns, [(HELD, titled(msg))])      # it was written: never sent again
        self.assertFalse(self.paths.meta_file.exists())

    async def test_disconnect_after_write_is_uncertain(self):
        self.desktop.start_turn = 'disconnect'
        with self.assertLogs('spark_session_relay.codex.transport', 'WARNING'):
            result = await self.t.deliver(HELD, message(), 'text')
        self.assertEqual(result.state, MsgState.UNCERTAIN)

    async def test_ack_from_wrong_owner_is_uncertain(self):
        self.desktop.start_turn = 'wrong-owner'
        with self.assertLogs('spark_session_relay.codex.transport', 'WARNING'):
            self.assertEqual((await self.t.deliver(HELD, message(), 'text')).state, MsgState.UNCERTAIN)

    async def test_logs_never_contain_the_body(self):
        msg = message('SECRET-BODY-TEXT do not log me')
        self.t.start_turn_timeout = 0.2
        with self.assertLogs('spark_session_relay', 'DEBUG') as logs:
            for mode in ('no-client-found', 'hang', 'ok'):
                self.desktop.start_turn, self.desktop.status[HELD] = mode, 'idle'
                await self.t.deliver(HELD, msg, titled(msg))
        self.assertTrue(logs.output)
        self.assertFalse([line for line in logs.output if 'SECRET-BODY-TEXT' in line])


class QueueFallback(TransportTestCase):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        from unittest.mock import AsyncMock
        self.t.queue.supported = True
        self.t.queue.deliver = AsyncMock()

    async def test_offline_socket_uses_queue_for_a_saved_desktop_task(self):
        from spark_session_relay.model import CODEX_QUEUE_ACCEPTED, Delivery
        self.t.queue.deliver.return_value = Delivery(MsgState.DELIVERED, CODEX_QUEUE_ACCEPTED)
        await self.stop_desktop()
        tasks = {task.thread_id: task for task in await self.t.tasks()}
        self.assertEqual(set(tasks), {HELD, BUSY})
        self.assertTrue(tasks[HELD].queueable)
        self.assertIs(tasks[HELD].held, False)
        self.assertIs(await self.t.readiness(HELD), Readiness.NATIVE_QUEUE)
        msg = message()
        self.assertEqual((await self.t.deliver(HELD, msg, titled(msg))).detail, CODEX_QUEUE_ACCEPTED)
        self.t.queue.deliver.assert_awaited_once_with(HELD, msg, titled(msg))
        self.assertEqual(self.meta(), {'codex_verified_version': INSTALLED})

    async def test_offline_socket_never_queues_to_an_ineligible_task(self):
        await self.stop_desktop()
        for target in (EXEC, ARCHIVED, CLOSED, str(uuid.uuid4())):
            result = await self.t.deliver(target, message(), 'text')
            self.assertEqual((result.state, result.requeue), (MsgState.FAILED, False))
        self.t.queue.deliver.assert_not_awaited()

    async def test_busy_legacy_task_never_switches_to_the_queue(self):
        result = await self.t.deliver(BUSY, message(), 'text')
        self.assertEqual((result.state, result.requeue), (MsgState.FAILED, True))
        self.t.queue.deliver.assert_not_awaited()


class Versions(TransportTestCase):
    async def test_binary_replacement_reprobes_the_native_queue(self):
        from unittest.mock import AsyncMock
        self.t.queue.start = AsyncMock()
        self.paths.codex_exe.parent.mkdir(parents=True, exist_ok=True)
        self.paths.codex_exe.write_text('version one')
        await self.t.tasks()
        await self.t.tasks()
        self.t.queue.start.assert_awaited_once()
        self.paths.codex_exe.write_text('a new version')
        await self.t.tasks()
        self.assertEqual(self.t.queue.start.await_count, 2)


    async def test_installed_version_refreshes_without_reconnect(self):
        self.assertEqual(self.t.version_status()['installed'], INSTALLED)
        write_chatgpt_metadata(self.paths, '26.1007.21434')
        self.assertEqual(self.t.version_status()['installed'], '26.1007.21434')
        await self.desktop.drop_clients()
        await eventually(lambda: not self.t.client.connected)
        await self.t.readiness(HELD)
        self.assertEqual(self.t.version_status()['installed'], '26.1007.21434')

    async def test_updated_codex_warns_until_next_verified_delivery(self):
        self.t.record_verified()
        self.assertIsNone(self.t.version_status()['warning'])
        write_chatgpt_metadata(self.paths, '26.1007.21434')
        await self.desktop.drop_clients()
        await eventually(lambda: not self.t.client.connected)
        await self.t.readiness(HELD)
        status = self.t.version_status()
        self.assertEqual((status['last_verified'], status['warning']),
                         (INSTALLED, 'Codex updated — next delivery re-verifies'))
        msg = message()
        await self.t.deliver(HELD, msg, titled(msg))
        self.assertEqual(self.t.version_status()['last_verified'], '26.1007.21434')
        self.assertIsNone(self.t.version_status()['warning'])

    async def test_meta_keeps_other_keys(self):
        make_file(self.paths.meta_file, json.dumps({'other': 1}))
        self.t.record_verified()
        self.assertEqual(self.meta(), {'other': 1, 'codex_verified_version': INSTALLED})

    async def test_missing_metadata(self):
        self.paths.chatgpt_metadata.unlink()
        await self.stop_desktop()
        transport = self.make_transport(self.paths)
        self.assertEqual(transport.version_status(), {'installed': None, 'last_verified': None,
                                                      'warning': None, 'reachable': False})
        transport.record_verified()
        self.assertFalse(self.paths.meta_file.exists())

    async def test_snapshot_protocol_warning_surfaces(self):
        self.desktop.snapshot_mode = 'version'
        with self.assertLogs('spark_session_relay.codex.ipc', 'WARNING'):
            self.assertEqual(await self.t.readiness(HELD), Readiness.UNKNOWN)
        self.assertIn('version 12', self.t.version_status()['warning'])


class Lifecycle(TransportTestCase):
    async def test_stop_is_idempotent_and_default_client_uses_paths(self):
        await self.t.stop()
        await self.t.stop()
        transport = CodexTransport(self.paths)
        self.assertEqual((transport.side, transport.on_receipt), (Side.CODEX, None))
        self.assertEqual(transport.client.socket_path, self.paths.codex_ipc_socket)


if __name__ == '__main__':
    unittest.main()
