"""CodexIPCClient against a fake Codex Desktop IPC server (hermetic: temp socket only)."""
import asyncio
import json
import os
import struct
import tempfile
import time
import unittest

from spark_session_relay.codex.ipc import (VERSIONS, CodexIPCClient, IPCError, IPCErrorReply, IPCNotSent,
                               is_busy_error)
from tests.fakes import CODEX_OWNER_ID, CODEX_SNAPSHOT_KEYS, FakeCodexDesktop, bind_socket, make_file, test_paths

T1 = '0000aa03-0000-7000-8000-000000000003'
T2 = '0000aa02-0000-7000-8000-000000000002'


async def eventually(predicate, timeout=1.0):
    deadline = time.monotonic() + timeout
    while not predicate():
        if time.monotonic() > deadline:
            raise AssertionError('condition not reached')
        await asyncio.sleep(0.01)


def reader_tasks():
    """The client's live reader tasks (each open IPC connection has one)."""
    return [task for task in asyncio.all_tasks() if not task.done()
            and getattr(task.get_coro(), '__qualname__', '').endswith('_read_loop')]


class StalledDesktop:
    """A Codex Desktop whose main loop is stuck, on a private 0600 socket.

    answer_initialize=True: it answers `initialize`, then never reads the socket again (a frozen
    Electron main process), so the client's writes pile up. False: it reads everything and answers
    nothing (a Desktop still starting), so a handshake stays in flight until the client gives up."""

    def __init__(self, path, answer_initialize=True):
        self.path = path
        self.answer_initialize = answer_initialize
        self.accepted = self.open = self.bytes_in = 0
        self._server = None
        self._writers = []
        self._release = asyncio.Event()

    async def start(self):
        self.path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        self._server = await asyncio.start_unix_server(self._serve, path=str(self.path))
        os.chmod(self.path, 0o600)

    async def stop(self):
        self._release.set()
        for writer in self._writers:
            writer.close()
        self._server.close()
        await asyncio.sleep(0.01)

    async def _serve(self, reader, writer):
        self.accepted += 1
        self.open += 1
        self._writers.append(writer)
        try:
            if self.answer_initialize:
                size = struct.unpack('<I', await reader.readexactly(4))[0]
                request = json.loads(await reader.readexactly(size))
                reply = json.dumps({'type': 'response', 'requestId': request['requestId'], 'resultType': 'success',
                                    'method': 'initialize', 'result': {'clientId': f'client-{self.accepted}'}})
                writer.write(struct.pack('<I', len(reply)) + reply.encode())
                await writer.drain()
                await self._release.wait()                   # frozen: nothing is read any more
            else:
                while chunk := await reader.read(65536):
                    self.bytes_in += len(chunk)
        except (ConnectionError, asyncio.IncompleteReadError):
            pass
        finally:
            self.open -= 1


class IPCTestCase(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.paths = test_paths(self.tmp.name)
        self.desktop = FakeCodexDesktop(self.paths.codex_ipc_socket, owned={T1}, on_screen=[T1])
        await self.desktop.start()
        self.screen_events = []
        self.client = self.make_client(self.paths.codex_ipc_socket)

    def make_client(self, path, **kwargs):
        client = CodexIPCClient(path, on_screen_cb=lambda tid, on: self.screen_events.append((tid, on)), **kwargs)
        client.request_timeout = 1.0
        client.reply_grace = 0.05
        self.addAsyncCleanup(client.stop)
        return client

    async def asyncTearDown(self):
        await self.client.stop()
        await self.desktop.stop()
        self.tmp.cleanup()


class Handshake(IPCTestCase):
    async def test_version_table_is_unchanged_from_v2(self):
        self.assertEqual(VERSIONS, {'thread-owner-discovery': 1, 'thread-follower-start-turn': 2,
                                    'thread-follower-steer-turn': 1, 'thread-stream-following-changed': 1})

    async def test_initialize_then_requests_carry_assigned_client_id(self):
        await self.client.start()
        self.assertTrue(self.client.connected)
        self.assertEqual(self.client.client_id, 'client-1')
        init = self.desktop.sent('initialize')
        self.assertEqual(len(init), 1)
        self.assertEqual(init[0]['params'], {'clientType': 'spark-session-relay'})
        self.assertEqual(init[0]['version'], 0)
        await self.client.owner(T1)
        request = self.desktop.sent('thread-owner-discovery')[0]
        self.assertEqual(request['sourceClientId'], 'client-1')
        self.assertEqual(request['version'], 1)
        self.assertEqual(request['params'], {'hostId': 'local', 'conversationId': T1})
        self.assertEqual(request['timeoutMs'], 1000)

    async def test_one_long_lived_connection_for_many_calls(self):
        owner = await self.client.owner(T1)
        await self.client.snapshot(T1, owner)
        await self.client.start_turn(T1, owner, 'hi')
        await self.client.owner(T1)
        self.assertEqual(self.desktop.connections, 1)
        self.assertEqual(len(self.desktop.sent('initialize')), 1)

    async def test_client_discovery_requests_answered_cannot_handle(self):
        self.desktop.discovery_requests = 2
        await self.client.start()
        await eventually(lambda: len(self.desktop.received) >= 3)
        answers = [m for m in self.desktop.received if m.get('type') == 'client-discovery-response']
        self.assertEqual(len(answers), 2)
        for answer in answers:
            self.assertEqual(answer['response'], {'canHandle': False})
            self.assertTrue(answer['requestId'])

    async def test_start_without_desktop_does_not_raise(self):
        client = self.make_client(self.paths.home / 'missing' / 'ipc.sock')
        await client.start()
        self.assertFalse(client.connected)
        with self.assertRaises(IPCNotSent) as caught:
            await client.owner(T1)
        self.assertTrue(caught.exception.offline)

    async def test_refuses_regular_file(self):
        path = make_file(self.paths.home / 'plain' / 'ipc.sock', 'x')
        client = self.make_client(path)
        with self.assertRaises(IPCNotSent) as caught:
            await client.owner(T1)
        self.assertTrue(caught.exception.offline)

    async def test_refuses_socket_open_to_other_users(self):
        path = self.paths.home / 'open' / 'ipc.sock'
        sock = bind_socket(path)
        self.addCleanup(sock.close)
        os.chmod(path, 0o666)
        client = self.make_client(path)
        with self.assertRaises(IPCNotSent) as caught:
            await client.owner(T1)
        self.assertFalse(caught.exception.offline)
        self.assertIn('other users', str(caught.exception))

    async def test_on_connect_hook_runs_on_every_connect(self):
        calls = []
        self.client.on_connect = lambda: calls.append(self.client.client_id)
        await self.client.start()
        await self.desktop.drop_clients()
        await eventually(lambda: not self.client.connected)
        self.assertIsNone(await self.client.owner(T2))
        self.assertEqual(calls, ['client-1', 'client-2'])


class Owner(IPCTestCase):
    async def test_owned_returns_owner_id(self):
        self.assertEqual(await self.client.owner(T1), CODEX_OWNER_ID)

    async def test_not_held_returns_none(self):
        self.assertIsNone(await self.client.owner(T2))

    async def test_other_error_reply_raises_error_reply(self):
        self.desktop.owner_mode = 'error'
        with self.assertRaises(IPCErrorReply) as caught:
            await self.client.owner(T1)
        self.assertEqual(caught.exception.error, 'internal-error')
        self.assertIsInstance(caught.exception, IPCError)

    async def test_responses_are_demuxed_by_request_id(self):
        self.desktop.owned.add(T2)
        self.desktop.owner_delay = {T1: 0.2}
        done = []

        async def ask(tid):
            done.append((tid, await self.client.owner(tid)))
        await asyncio.gather(ask(T1), ask(T2))
        self.assertEqual(done, [(T2, CODEX_OWNER_ID), (T1, CODEX_OWNER_ID)])

    async def test_concurrency_is_bounded(self):
        client = self.make_client(self.paths.codex_ipc_socket, concurrency=2)
        ids = [f'thread-{i}' for i in range(6)]
        self.desktop.owned.update(ids)
        self.desktop.owner_delay = {tid: 0.05 for tid in ids}
        results = await asyncio.gather(*(client.owner(tid) for tid in ids))
        self.assertEqual(results, [CODEX_OWNER_ID] * 6)
        self.assertEqual(self.desktop.max_inflight, 2)

    async def test_hang_is_transport_error_not_reply(self):
        self.desktop.owner_mode = 'hang'
        self.client.request_timeout = 0.2
        started = time.monotonic()
        with self.assertRaises(IPCError) as caught:
            await self.client.owner(T1)
        self.assertNotIsInstance(caught.exception, (IPCErrorReply, IPCNotSent))
        self.assertLess(time.monotonic() - started, 1.0)

    async def test_bad_frame_drops_connection_then_reconnects(self):
        self.desktop.owner_mode = 'garbage'
        with self.assertRaises(IPCError) as caught:
            await self.client.owner(T1)
        self.assertNotIsInstance(caught.exception, IPCErrorReply)
        self.desktop.owner_mode = 'ok'
        self.assertEqual(await self.client.owner(T1), CODEX_OWNER_ID)
        self.assertEqual(self.desktop.connections, 2)


class Snapshot(IPCTestCase):
    async def test_idle_snapshot_follow_then_unfollow(self):
        state = await self.client.snapshot(T1, CODEX_OWNER_ID)
        self.assertEqual(state['id'], T1)
        self.assertEqual(state['threadRuntimeStatus'], {'type': 'idle'})
        self.assertEqual(set(state), set(CODEX_SNAPSHOT_KEYS))
        await eventually(lambda: self.desktop.following_flags(T1) == [True, False])
        for frame in self.desktop.sent('thread-stream-following-changed'):
            self.assertEqual(frame['type'], 'broadcast')
            self.assertEqual(frame['version'], 1)
            self.assertEqual(frame['targetClientIds'], [CODEX_OWNER_ID])
            self.assertEqual(frame['sourceClientId'], 'client-1')
            self.assertEqual(frame['params']['hostId'], 'local')

    async def test_active_snapshot(self):
        self.desktop.status[T1] = 'active'
        state = await self.client.snapshot(T1, CODEX_OWNER_ID)
        self.assertEqual(state['threadRuntimeStatus'], {'type': 'active'})

    async def test_no_snapshot_times_out_and_still_unfollows(self):
        self.desktop.snapshot_mode = 'none'
        self.client.request_timeout = 0.2
        with self.assertRaises(IPCError):
            await self.client.snapshot(T1, CODEX_OWNER_ID)
        await eventually(lambda: self.desktop.following_flags(T1) == [True, False])

    async def test_wrong_broadcast_version_is_protocol_warning(self):
        self.desktop.snapshot_mode = 'version'
        with self.assertRaises(IPCError) as caught, self.assertLogs('spark_session_relay.codex.ipc', 'WARNING'):
            await self.client.snapshot(T1, CODEX_OWNER_ID)
        self.assertIn('version', str(caught.exception))
        self.assertIn('12', self.client.protocol_warning)
        self.desktop.snapshot_mode = 'ok'
        await self.client.snapshot(T1, CODEX_OWNER_ID)
        self.assertIsNone(self.client.protocol_warning)

    async def test_state_for_another_task_is_rejected(self):
        self.desktop.snapshot_mode = 'mismatch'
        with self.assertRaises(IPCError):
            await self.client.snapshot(T1, CODEX_OWNER_ID)

    async def test_concurrent_snapshots_of_one_task_do_not_overlap(self):
        first, second = await asyncio.gather(self.client.snapshot(T1, CODEX_OWNER_ID),
                                             self.client.snapshot(T1, CODEX_OWNER_ID))
        self.assertEqual(first['id'], second['id'])
        await eventually(lambda: len(self.desktop.following_flags(T1)) == 4)
        self.assertEqual(self.desktop.following_flags(T1), [True, False, True, False])


class StartTurn(IPCTestCase):
    async def test_success_returns_turn_id_and_sends_exact_request(self):
        result = await self.client.start_turn(T1, CODEX_OWNER_ID, 'hello')
        self.assertEqual(result, {'turn_id': 'turn-1'})
        request = self.desktop.sent('thread-follower-start-turn')[0]
        self.assertEqual(request['targetClientId'], CODEX_OWNER_ID)
        self.assertEqual(request['version'], 2)
        self.assertEqual(request['timeoutMs'], 30000)
        self.assertEqual(request['params'], {'conversationId': T1, 'turnStart': {
            'request': {'threadId': T1, 'input': [{'type': 'text', 'text': 'hello', 'text_elements': []}]},
            'context': {'inheritThreadSettings': True}}})

    async def test_success_without_turn_metadata(self):
        self.desktop.start_turn = 'empty'
        self.assertEqual(await self.client.start_turn(T1, CODEX_OWNER_ID, 'hello'), {'turn_id': None})

    async def test_busy_error_reply(self):
        self.desktop.start_turn = 'busy'
        with self.assertRaises(IPCErrorReply) as caught:
            await self.client.start_turn(T1, CODEX_OWNER_ID, 'hello')
        self.assertTrue(is_busy_error(caught.exception.error))
        self.assertEqual(self.desktop.turns, [])

    async def test_no_client_found_reply(self):
        self.desktop.start_turn = 'no-client-found'
        with self.assertRaises(IPCErrorReply) as caught:
            await self.client.start_turn(T1, CODEX_OWNER_ID, 'hello')
        self.assertEqual(caught.exception.error, 'no-client-found')
        self.assertFalse(is_busy_error(caught.exception.error))

    async def test_hang_after_write_is_transport_error(self):
        self.desktop.start_turn = 'hang'
        with self.assertRaises(IPCError) as caught:
            await self.client.start_turn(T1, CODEX_OWNER_ID, 'hello', timeout=0.2)
        self.assertNotIsInstance(caught.exception, (IPCErrorReply, IPCNotSent))

    async def test_disconnect_mid_request_then_lazy_reconnect(self):
        self.desktop.start_turn = 'disconnect'
        with self.assertRaises(IPCError) as caught:
            await self.client.start_turn(T1, CODEX_OWNER_ID, 'hello')
        self.assertNotIsInstance(caught.exception, (IPCErrorReply, IPCNotSent))
        self.assertEqual(await self.client.owner(T1), CODEX_OWNER_ID)
        self.assertEqual(self.desktop.connections, 2)

    async def test_ack_from_a_different_client_is_transport_error(self):
        self.desktop.start_turn = 'wrong-owner'
        with self.assertRaises(IPCError) as caught:
            await self.client.start_turn(T1, CODEX_OWNER_ID, 'hello')
        self.assertNotIsInstance(caught.exception, IPCErrorReply)


class OnScreenAndLifecycle(IPCTestCase):
    async def test_on_screen_from_following_broadcasts(self):
        await self.client.start()
        await eventually(lambda: self.client.on_screen() == {T1})
        await self.desktop.announce(T2, True)
        await eventually(lambda: T2 in self.client.on_screen())
        await self.desktop.announce(T1, False)
        await eventually(lambda: self.client.on_screen() == {T2})
        self.assertEqual(self.screen_events, [(T1, True), (T2, True), (T1, False)])

    async def test_broadcast_for_another_client_is_ignored(self):
        await self.client.start()
        await eventually(lambda: self.client.on_screen() == {T1})
        await self.desktop.announce(T2, True, target='someone-else')
        await asyncio.sleep(0.05)
        self.assertEqual(self.client.on_screen(), {T1})

    async def test_on_screen_empty_after_disconnect(self):
        await self.client.start()
        await eventually(lambda: self.client.on_screen() == {T1})
        await self.desktop.drop_clients()
        await eventually(lambda: not self.client.connected)
        self.assertEqual(self.client.on_screen(), set())

    async def test_stop_fails_pending_and_is_idempotent(self):
        self.desktop.owner_mode = 'hang'
        pending = asyncio.create_task(self.client.owner(T1))
        await eventually(lambda: self.desktop.sent('thread-owner-discovery'))
        await self.client.stop()
        with self.assertRaises(IPCError):
            await pending
        await self.client.stop()
        with self.assertRaises(IPCNotSent):
            await self.client.owner(T1)
        self.desktop.owner_mode = 'ok'
        await self.client.start()
        self.assertEqual(await self.client.owner(T1), CODEX_OWNER_ID)


class StalledDesktopTests(IPCTestCase):
    """A Desktop that is alive but stuck must never wedge the client (review C4, C6)."""

    async def stalled(self, **kwargs):
        desktop = StalledDesktop(self.paths.home / 'stalled' / 'ipc.sock', **kwargs)
        await desktop.start()
        self.addAsyncCleanup(desktop.stop)
        return desktop

    async def test_a_write_the_desktop_never_reads_times_out_and_drops_the_connection(self):
        desktop = await self.stalled()
        client = self.make_client(desktop.path)
        client.request_timeout = 0.3
        await client.start()
        first = client._conn
        big = 'x' * 8_000_000                     # far more than the socket buffers hold
        started = time.monotonic()
        turn = asyncio.create_task(client.start_turn(T1, CODEX_OWNER_ID, big, timeout=0.3))
        await asyncio.sleep(0.05)
        queued = asyncio.create_task(client.owner(T1))      # waits behind the stuck write
        with self.assertRaises(IPCError) as caught:
            await asyncio.wait_for(turn, 3)
        self.assertLess(time.monotonic() - started, 0.3 + 1.0)
        # Part of the frame may already be out, so a start-turn is uncertain, never "not sent".
        self.assertNotIsInstance(caught.exception, (IPCNotSent, IPCErrorReply))
        self.assertIn('stalled', str(caught.exception))
        self.assertTrue(first.closed)
        # Dropped, not closed: close() would keep the backlog and could deliver it to the Desktop later.
        self.assertEqual(first.writer.transport.get_write_buffer_size(), 0)
        with self.assertRaises(IPCNotSent):
            await asyncio.wait_for(queued, 1)
        # The next request opens a new connection instead of hanging on the dead one.
        with self.assertRaises(IPCError) as caught:
            await asyncio.wait_for(client.owner(T1), 3)
        self.assertIn('no reply', str(caught.exception))
        self.assertEqual(desktop.accepted, 2)

    async def test_a_handshake_cancelled_mid_way_closes_its_connection(self):
        desktop = await self.stalled(answer_initialize=False)
        client = self.make_client(desktop.path)
        request = asyncio.create_task(client.owner(T1))
        await eventually(lambda: desktop.bytes_in > 0)        # `initialize` is in flight
        request.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await request
        await eventually(lambda: desktop.open == 0)           # the half-open socket was closed
        await eventually(lambda: not reader_tasks())          # and its reader task ended
        self.assertFalse(client.connected)


class BusyClassifier(unittest.TestCase):
    def test_busy_like_errors(self):
        for text in ('thread-busy', 'Thread is not idle', 'turn_in_progress', 'TURN ALREADY RUNNING',
                     'active-turn'):
            self.assertTrue(is_busy_error(text), text)

    def test_other_errors(self):
        for text in ('no-client-found', 'invalid-request', 'internal-error', '', None):
            self.assertFalse(is_busy_error(text), text)


if __name__ == '__main__':
    unittest.main()
