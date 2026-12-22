"""ClaudeTransport: inbox frames, the short receipt wait, late receipts and the reply socket.

Fake engines are real listening AF_UNIX sockets in a temp tree. Peer identity is
injected (test sockets all belong to this process) by mapping each socket's bound
path to a (pid, start) pair; DefaultIdentityTests exercises the real SO_PEERCRED path.
"""
import asyncio
import errno
import inspect
import json
import os
import socket
import stat
import tempfile
import time
import unittest
import uuid
from pathlib import Path

from spark_session_relay.claude.transport import (HELD_TEXT, NOT_JOURNALED, RECEIPT_KEEP_S, RECEIPT_POLL_S, REGISTRY,
                                     WRITE_LOST, ClaudeTransport)
from spark_session_relay.config import CLAUDE_SEND_GAP_S, RECEIPT_WAIT_S, REPLY_SOCKET_LINE_MAX, REPLY_SOCKET_MAX_CONN
from spark_session_relay.model import ClaudeSession, Message, MsgState, Readiness, Side
from spark_session_relay.transports import target_hook
from tests.fakes import add_claude_session, remove_proc, test_paths, write_proc


class StubProc:
    """Just enough of spark_session_relay.procfs.Proc over the fake /proc tree."""

    def __init__(self, root):
        self.root = Path(root)

    def start_time(self, pid):
        try:
            text = (self.root / str(pid) / 'stat').read_text()
        except OSError:
            raise ProcessLookupError(pid) from None
        return text.rsplit(') ', 1)[1].split()[19]


class StubDiscovery:
    """ClaudeDiscovery stand-in: live = registry record whose fake proc start matches procStart."""

    def __init__(self, paths):
        self.paths = paths
        self.proc = StubProc(paths.proc_root)
        self.fail = False

    def live_sessions(self):
        if self.fail:
            raise OSError(errno.EIO, 'registry unreadable')
        out = []
        for path in sorted(self.paths.claude_sessions_dir.glob('*.json')):
            r = json.loads(path.read_text())
            if r.get('entrypoint') != 'claude-desktop':
                continue
            try:
                if self.proc.start_time(r['pid']) != r['procStart']:
                    continue
            except ProcessLookupError:
                continue
            out.append(ClaudeSession(host_session_id=r['hostSessionId'], session_id=r['sessionId'],
                                     title=r['name'], cwd=r['cwd'], status=r['status'], pid=r['pid'],
                                     proc_start=r['procStart'], socket_path=Path(r['messagingSocketPath']),
                                     engine_version=r['version'], permission_mode='bypassPermissions',
                                     registry_path=path))
        return out

    def session(self, host_session_id):
        return next((s for s in self.live_sessions() if s.host_session_id == host_session_id), None)

    def by_engine_pid(self, pid):
        return next((s for s in self.live_sessions() if s.pid == pid), None)


class FakeTime:
    def __init__(self):
        self.t = 1000.0
        self.sleeps = []          # (clock at call, duration)

    def clock(self):
        return self.t

    async def sleep(self, d):
        self.sleeps.append((self.t, d))
        self.t += max(d, 0)
        await asyncio.sleep(0.002)   # let real socket IO progress


class FakeEngine:
    """A Claude engine inbox: records raw bytes per connection and calls on_frame(frame)."""

    def __init__(self, sock, on_frame=None):
        self.sock = sock
        self.on_frame = on_frame
        self.received = []
        self.server = None

    async def start(self):
        self.server = await asyncio.start_unix_server(self._handle, sock=self.sock)

    async def _handle(self, reader, writer):
        buf = b''
        try:
            line = await reader.readline()
            buf += line
            if line.endswith(b'\n') and self.on_frame:
                result = self.on_frame(json.loads(line))
                if inspect.isawaitable(result):
                    await result
            buf += await reader.read()
        finally:
            self.received.append(buf)
            writer.close()

    async def close(self):
        self.server.close()
        await self.server.wait_closed()


async def until(pred, timeout=3.0):
    deadline = time.monotonic() + timeout
    while not pred():
        if time.monotonic() > deadline:
            raise AssertionError('condition not reached')
        await asyncio.sleep(0.005)


def new_msg(body='hello'):
    return Message(id=str(uuid.uuid4()), uuid=str(uuid.uuid4()), pair_id='pair-1', seq=1, sender=Side.CODEX,
                   recipient=Side.CLAUDE, kind='message', body=body, sha256='x', req_id=None, created_at=0.0)


def titled(msg):
    return f'From Spark Session Relay [Codex task "Fix é │ login" · pair 7f3a · 14:32]:\n{msg.body}\nline two'


class Base(unittest.IsolatedAsyncioTestCase):
    use_identity = True

    async def asyncSetUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp = Path(self._tmp.name)
        self.paths = test_paths(self.tmp)
        self.disc = StubDiscovery(self.paths)
        self.time = FakeTime()
        self.peers = {}
        self.replies = []
        self.late = []
        self.engines = []
        self.t = self.make_transport()
        await self.t.start()

    async def asyncTearDown(self):
        await self.t.stop()
        for engine in self.engines:
            await engine.close()
        self._tmp.cleanup()

    def make_transport(self):
        kw = {'peer_identity': self.identify} if self.use_identity else {}
        transport = ClaudeTransport(self.paths, self.disc, on_native_reply=self.on_reply, clock=self.time.clock,
                                    sleep=self.time.sleep, **kw)
        transport.on_receipt = lambda msg_id, state: self.late.append((msg_id, state))
        return transport

    def identify(self, sock):
        name = sock.getpeername()
        name = name.decode() if isinstance(name, bytes) else name
        if name not in self.peers:
            raise ValueError('unknown test peer')
        return self.peers[name]

    async def on_reply(self, session, msg_id, text):
        self.replies.append((session.host_session_id, msg_id, text))

    async def add_session(self, *, pid=4242, start='5000', status='idle', title='Claude task', on_frame=None):
        s = add_claude_session(self.paths, pid=pid, start=start, status=status, title=title)
        engine = FakeEngine(s['socket'], on_frame)
        await engine.start()
        self.engines.append(engine)
        self.peers[str(s['socket_path'])] = (pid, start)
        s.update(engine=engine, pid=pid, start=start)
        return s

    async def send_reply(self, frame=None, *, ident=None, raw=None):
        """Connect to the relay reply socket from a bound client path mapped to `ident`."""
        cdir = self.tmp / 'c'
        cdir.mkdir(exist_ok=True)
        path = cdir / (uuid.uuid4().hex[:8] + '.c')
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        sock.bind(str(path))
        if ident is not None:
            self.peers[str(path)] = ident
        sock.setblocking(False)
        await asyncio.get_running_loop().sock_connect(sock, str(self.paths.reply_socket))
        reader, writer = await asyncio.open_unix_connection(sock=sock)
        data = raw if raw is not None else (json.dumps(frame) + '\n').encode()
        back = b''
        try:
            writer.write(data)
            await writer.drain()
            writer.write_eof()
            back = await asyncio.wait_for(reader.read(), 5)
        except (ConnectionResetError, BrokenPipeError):
            pass
        finally:
            writer.close()
        return back

    async def receipt(self, s, msg, status, *, ident=None, from_=None, orig=None, **extra):
        frame = {'type': 'control', 'action': 'peer_message_status', 'status': status,
                 'orig_msg_id': orig or msg.id, 'from': from_ or f'uds:{s["socket_path"]}',
                 'msgV': 1, 'msg_id': str(uuid.uuid4()), **extra}
        return await self.send_reply(frame, ident=ident or (s['pid'], s['start']))

    def answer(self, s, msg, status, **extra):
        """on_frame callback: the engine answers the frame with one receipt, inside the receipt wait."""
        async def reply(frame):
            await self.receipt(s, msg, status, **extra)
        return reply

    def native_frame(self, s, text='hello relay', from_=None):
        sender = from_ or f'uds:{s["socket_path"]}'
        content = (f'<cross-session-message from="{sender}" from-session="{s["host_id"]}" '
                   f'from-name="Claude task" from-mode="bypass">\n{text}\n</cross-session-message>')
        return {'msgV': 1, 'msg_id': str(uuid.uuid4()), 'type': 'user',
                'message': {'role': 'user', 'content': content}, 'priority': 'next', 'from': sender}

    async def delivered(self, s):
        """Deliver a message that the engine accepts silently (no receipt): DELIVERED after the wait."""
        msg = new_msg()
        d = await self.t.deliver(s['host_id'], msg, titled(msg))
        self.assertEqual(d.state, MsgState.DELIVERED)
        return msg

    async def answered(self, s, status, **extra):
        """Deliver a message the engine answers with one receipt. The wait is long (in test time), so even a
        slow machine sees the receipt inside it; a receipt ends the wait at once anyway."""
        msg = new_msg()
        s['engine'].on_frame = self.answer(s, msg, status, **extra)
        wait, self.t.receipt_wait = self.t.receipt_wait, 60
        started = self.time.t
        try:
            d = await self.t.deliver(s['host_id'], msg, titled(msg))
        finally:
            self.t.receipt_wait, s['engine'].on_frame = wait, None
        self.assertLess(self.time.t - started, 60)
        return msg, d


class DeliverTests(Base):
    async def test_no_receipt_within_the_wait_is_delivered(self):
        s = await self.add_session()
        msg = new_msg()
        started = self.time.t
        d = await self.t.deliver(s['host_id'], msg, titled(msg))
        self.assertEqual((d.state, d.detail, d.requeue), (MsgState.DELIVERED, '', False))
        self.assertEqual(d.info, {'pid': 4242, 'proc_start': '5000', 'session_id': s['session_id']})
        self.assertGreaterEqual(self.time.t - started, RECEIPT_WAIT_S)
        self.assertLess(self.time.t - started, RECEIPT_WAIT_S + 2 * RECEIPT_POLL_S)
        self.assertTrue(all(duration == RECEIPT_POLL_S for _, duration in self.time.sleeps))
        await until(lambda: len(s['engine'].received) == 1)

    async def test_frame_json_exactly_matches_contract(self):
        s = await self.add_session()
        msg = new_msg()
        text = titled(msg)
        await self.t.deliver(s['host_id'], msg, text)
        await until(lambda: len(s['engine'].received) == 1)
        raw = s['engine'].received[0]
        self.assertTrue(raw.endswith(b'\n'))
        self.assertEqual(raw.count(b'\n'), 1)
        self.assertIn('é │'.encode(), raw)           # ensure_ascii=False
        frame = json.loads(raw)
        self.assertEqual(list(frame), ['type', 'message', 'msg_id', 'uuid', 'session_id', 'from', 'priority'])
        self.assertEqual(frame, {'type': 'user', 'message': {'role': 'user', 'content': text},
                                 'msg_id': msg.id, 'uuid': msg.uuid, 'session_id': s['session_id'],
                                 'from': f'uds:{self.paths.reply_socket}', 'priority': 'next'})

    async def test_busy_or_waiting_requeues_without_connecting(self):
        for status in ('busy', 'waiting'):
            with self.subTest(status=status):
                s = await self.add_session(pid=4300 + len(status), status=status)
                msg = new_msg()
                d = await self.t.deliver(s['host_id'], msg, titled(msg))
                self.assertEqual((d.state, d.requeue, d.detail), (MsgState.FAILED, True, status))
                await asyncio.sleep(0.02)
                self.assertEqual(s['engine'].received, [])

    async def test_an_unknown_status_is_delivered_anyway(self):
        s = await self.add_session(status='unknown')                  # Fail-open
        await self.delivered(s)
        await until(lambda: len(s['engine'].received) == 1)

    async def test_closed_session_requeues(self):
        msg = new_msg()
        d = await self.t.deliver('local_unknown', msg, titled(msg))
        self.assertEqual((d.state, d.requeue, d.detail), (MsgState.FAILED, True, 'Claude session closed'))
        s = await self.add_session()
        remove_proc(self.paths, 4242)
        d = await self.t.deliver(s['host_id'], msg, titled(msg))
        self.assertEqual((d.state, d.requeue, d.detail), (MsgState.FAILED, True, 'Claude session closed'))
        self.assertEqual(s['engine'].received, [])

    async def test_unreadable_registry_requeues(self):
        s = await self.add_session()
        self.disc.fail = True
        msg = new_msg()
        d = await self.t.deliver(s['host_id'], msg, titled(msg))
        self.assertEqual((d.state, d.requeue, d.detail), (MsgState.FAILED, True, REGISTRY))
        self.assertEqual(s['engine'].received, [])

    async def test_peer_pid_mismatch_fails_and_writes_nothing(self):
        s = await self.add_session()
        self.peers[str(s['socket_path'])] = (9999, '5000')
        msg = new_msg()
        d = await self.t.deliver(s['host_id'], msg, titled(msg))
        self.assertEqual((d.state, d.requeue, d.detail),
                         (MsgState.FAILED, False, 'Claude session identity check failed'))
        await until(lambda: len(s['engine'].received) == 1)
        self.assertEqual(s['engine'].received, [b''])

    async def test_peer_start_time_mismatch_fails_and_writes_nothing(self):
        s = await self.add_session()
        self.peers[str(s['socket_path'])] = (4242, '4999')
        msg = new_msg()
        d = await self.t.deliver(s['host_id'], msg, titled(msg))
        self.assertEqual((d.state, d.requeue), (MsgState.FAILED, False))
        await until(lambda: len(s['engine'].received) == 1)
        self.assertEqual(s['engine'].received, [b''])

    async def test_engine_gone_during_verify_requeues(self):
        s = await self.add_session()

        def vanish(sock):
            remove_proc(self.paths, 4242)
            raise ProcessLookupError(4242)
        self.t._peer_identity = vanish
        msg = new_msg()
        d = await self.t.deliver(s['host_id'], msg, titled(msg))
        self.assertEqual((d.state, d.requeue, d.detail), (MsgState.FAILED, True, 'Claude session closed'))
        await until(lambda: len(s['engine'].received) == 1)
        self.assertEqual(s['engine'].received, [b''])

    async def test_cannot_connect_fails(self):
        s = await self.add_session()
        await s['engine'].close()
        self.engines.remove(s['engine'])
        msg = new_msg()
        d = await self.t.deliver(s['host_id'], msg, titled(msg))
        self.assertEqual((d.state, d.requeue, d.detail),
                         (MsgState.FAILED, False, 'could not connect to the Claude session'))

    async def test_oversize_frame_refused_before_connecting(self):
        s = await self.add_session()
        msg = new_msg()
        d = await self.t.deliver(s['host_id'], msg, 'x' * (600 * 1024))
        self.assertEqual((d.state, d.requeue, d.detail),
                         (MsgState.FAILED, False, 'message too large for Claude inbox'))
        await asyncio.sleep(0.02)
        self.assertEqual(s['engine'].received, [])

    async def test_a_failed_write_is_uncertain_and_never_retried(self):
        s = await self.add_session()

        class BrokenWriter:
            def __init__(self):
                self.writes = 0

            def write(self, data):
                self.writes += 1

            async def drain(self):
                raise ConnectionResetError(errno.ECONNRESET, 'reset')

            def close(self):
                pass

            async def wait_closed(self):
                pass
        writer = BrokenWriter()

        async def connect(session):
            return writer
        self.t._connect = connect
        msg = new_msg()
        d = await self.t.deliver(s['host_id'], msg, titled(msg))
        self.assertEqual((d.state, d.requeue, d.detail, writer.writes), (MsgState.UNCERTAIN, False, WRITE_LOST, 1))
        self.assertEqual(d.info['pid'], 4242)

    async def test_send_gap_between_frames_to_one_session(self):
        self.t.receipt_wait = 0                              # frames back to back
        s = await self.add_session()
        other = await self.add_session(pid=4343, start='6000')
        written = self.time.t
        await self.delivered(s)
        await self.delivered(other)                          # another session's frame does not wait
        self.assertEqual(self.time.sleeps, [])
        await self.delivered(s)
        self.assertEqual(self.time.sleeps, [(written, CLAUDE_SEND_GAP_S)])


class ReceiptWaitTests(Base):
    async def test_the_default_wait(self):
        self.assertEqual((self.t.receipt_wait, RECEIPT_WAIT_S), (3.0, 3.0))

    async def test_held_receipt_returns_held_at_once(self):
        s = await self.add_session()
        msg, d = await self.answered(s, 'held', reason='held for approval')
        self.assertEqual((d.state, d.detail, d.requeue), (MsgState.HELD, HELD_TEXT, False))
        self.assertEqual(d.info['pid'], 4242)
        self.assertEqual(self.late, [])

    async def test_final_receipts_are_not_delivered(self):
        cases = (('refused', {}, MsgState.REFUSED), ('expired', {'status_detail': 'refused'}, MsgState.REFUSED),
                 ('expired', {}, MsgState.EXPIRED), ('dropped', {}, MsgState.DROPPED),
                 ('denied', {}, MsgState.DENIED))
        for i, (status, extra, state) in enumerate(cases):
            with self.subTest(status=status, extra=extra):
                s = await self.add_session(pid=4400 + i, start='7000')
                msg, d = await self.answered(s, status, reason='inbox\nfull', **extra)
                self.assertEqual((d.state, d.requeue), (state, False))
                self.assertIn('(inbox full)', d.detail)            # the reason, control characters removed
        self.assertEqual(self.late, [])

    async def test_delivered_receipt_ends_the_wait_early(self):
        s = await self.add_session()
        msg, d = await self.answered(s, 'delivered')
        self.assertEqual(d.state, MsgState.DELIVERED)

    async def test_receipts_not_from_the_engine_written_to_are_ignored(self):
        s = await self.add_session()
        msg = new_msg()

        async def forged(frame):
            await self.receipt(s, msg, 'refused', ident=(9999, '5000'))
            await self.receipt(s, msg, 'refused', ident=(4242, '4999'))
            await self.receipt(s, msg, 'refused', from_='uds:/run/user/1000/cc-socks/9999.sock')
            await self.receipt(s, msg, 'refused', orig=str(uuid.uuid4()))
            await self.receipt(s, msg, 'bogus-status')             # right engine, unknown status
            await self.receipt(s, msg, 'delivered')                # the real one ends the wait
        s['engine'].on_frame = forged
        self.t.receipt_wait = 60
        started = self.time.t
        d = await self.t.deliver(s['host_id'], msg, titled(msg))
        self.assertEqual(d.state, MsgState.DELIVERED)
        self.assertLess(self.time.t - started, 60)
        self.assertEqual(self.late, [])


class LateReceiptTests(Base):
    async def test_restore_held_only_for_same_engine_then_expire(self):
        s = await self.add_session()
        msg, result = await self.answered(s, 'held')
        self.t._sent.clear()
        msg.state = result.state
        self.assertFalse(self.t.restore_receipt(s['host_id'], msg, dict(result.info, proc_start='other')))
        self.assertTrue(self.t.restore_receipt(s['host_id'], msg, result.info))
        await self.receipt(s, msg, 'expired')
        await until(lambda: self.late)
        self.assertEqual(self.late, [(msg.id, MsgState.EXPIRED)])

    async def test_held_then_expired_is_reported_once(self):
        s = await self.add_session()
        msg, d = await self.answered(s, 'held')
        self.assertEqual(d.state, MsgState.HELD)
        await self.receipt(s, msg, 'held')                          # a repeat: nothing new
        await self.receipt(s, msg, 'expired', reason='expired without approval')
        await until(lambda: self.late)
        await self.receipt(s, msg, 'dropped')                       # after a final state: forgotten
        await asyncio.sleep(0.05)
        self.assertEqual(self.late, [(msg.id, MsgState.EXPIRED)])

    async def test_held_then_released_is_delivered(self):
        s = await self.add_session()
        msg, _ = await self.answered(s, 'held')
        await self.receipt(s, msg, 'delivered')
        await until(lambda: self.late)
        self.assertEqual(self.late, [(msg.id, MsgState.DELIVERED)])

    async def test_a_receipt_after_delivered_is_reported(self):
        s = await self.add_session()
        msg = await self.delivered(s)
        await self.receipt(s, msg, 'delivered')                    # what it already was: nothing new
        await self.receipt(s, msg, 'held')
        await self.receipt(s, msg, 'expired', status_detail='refused')
        await until(lambda: len(self.late) == 2)
        self.assertEqual(self.late, [(msg.id, MsgState.HELD), (msg.id, MsgState.REFUSED)])

    async def test_late_receipts_still_need_the_right_engine(self):
        s = await self.add_session()
        msg = await self.delivered(s)
        await self.receipt(s, msg, 'dropped', ident=(9999, '5000'))
        await self.receipt(s, msg, 'dropped', from_='uds:/run/user/1000/cc-socks/9999.sock')
        await asyncio.sleep(0.05)
        self.assertEqual(self.late, [])

    async def test_async_callback_and_a_failing_callback(self):
        s = await self.add_session()
        msg = await self.delivered(s)
        seen = []

        async def later(msg_id, state):
            seen.append((msg_id, state))
        self.t.on_receipt = later
        await self.receipt(s, msg, 'held')
        await until(lambda: seen)

        def broken(msg_id, state):
            raise RuntimeError('dispatcher bug')
        self.t.on_receipt = broken
        with self.assertLogs('spark_session_relay.claude.transport', 'WARNING'):
            await self.receipt(s, msg, 'dropped')
        self.t.on_receipt = None                                     # no callback: dropped quietly
        other = await self.delivered(s)
        await self.receipt(s, other, 'dropped')
        self.assertEqual(seen, [(msg.id, MsgState.HELD)])

    async def test_records_are_kept_for_a_bounded_time(self):
        s = await self.add_session()
        old = await self.delivered(s)
        self.time.t += RECEIPT_KEEP_S + 1
        await self.delivered(s)                                    # a new write prunes old records
        await self.receipt(s, old, 'dropped')
        await asyncio.sleep(0.05)
        self.assertEqual(self.late, [])


class TargetJournalTests(Base):
    """The engine written to is journaled (through the dispatcher's hook) before the first byte."""

    async def test_the_engine_is_journaled_before_the_frame_is_written(self):
        s = await self.add_session()
        order, journaled = [], []
        s['engine'].on_frame = lambda frame: order.append('frame')

        def hook(info):
            order.append('journal')
            journaled.append(info)
        msg = new_msg()
        with target_hook(hook):
            d = await self.t.deliver(s['host_id'], msg, titled(msg))
        self.assertEqual(d.state, MsgState.DELIVERED)
        self.assertEqual(order, ['journal', 'frame'])
        self.assertEqual(journaled, [{'pid': 4242, 'proc_start': '5000', 'session_id': s['session_id']}])

    async def test_nothing_is_written_when_the_target_cannot_be_journaled(self):
        s = await self.add_session()
        frames = []
        s['engine'].on_frame = frames.append

        def disk_full(info):
            raise OSError(errno.ENOSPC, 'No space left on device')
        msg = new_msg()
        with self.assertLogs('spark_session_relay.claude.transport', 'ERROR'):
            with target_hook(disk_full):
                d = await self.t.deliver(s['host_id'], msg, titled(msg))
        self.assertEqual((d.state, d.requeue, d.detail), (MsgState.FAILED, True, NOT_JOURNALED))
        await until(lambda: len(s['engine'].received) == 1)
        self.assertEqual((s['engine'].received, frames), ([b''], []))
        with target_hook(lambda info: None):                 # the journal works again: sent normally
            d = await self.t.deliver(s['host_id'], msg, titled(msg))
        self.assertEqual(d.state, MsgState.DELIVERED)
        self.assertEqual(len(frames), 1)


class ReadinessTests(Base):
    async def test_registry_status_maps_to_readiness(self):
        idle = await self.add_session(pid=4501, status='idle', title='Idle one')
        busy = await self.add_session(pid=4502, status='busy')
        waiting = await self.add_session(pid=4503, status='waiting')
        self.assertEqual(await self.t.readiness(idle['host_id']), Readiness.IDLE)
        self.assertEqual(await self.t.readiness(busy['host_id']), Readiness.BUSY)
        self.assertEqual(await self.t.readiness(waiting['host_id']), Readiness.WAITING_INPUT)
        self.assertEqual(await self.t.readiness('local_nope'), Readiness.CLOSED)
        remove_proc(self.paths, 4501)
        self.assertEqual(await self.t.readiness(idle['host_id']), Readiness.CLOSED)

    async def test_discovery_error_or_unknown_status_is_unknown(self):
        s = await self.add_session()
        odd = await self.add_session(pid=4504, status='unknown')     # discovery's word for a status it can't read
        self.assertEqual(await self.t.readiness(odd['host_id']), Readiness.UNKNOWN)
        self.disc.fail = True
        self.assertEqual(await self.t.readiness(s['host_id']), Readiness.UNKNOWN)

    async def test_describe_is_cached_from_discovery(self):
        s = await self.add_session(title='Refactor')
        await self.t.readiness(s['host_id'])
        remove_proc(self.paths, 4242)
        self.assertEqual(self.t.describe(s['host_id']), {'title': 'Refactor', 'cwd': '/work/app'})
        self.assertIsNone(self.t.describe('local_never_seen'))


class ReplySocketTests(Base):
    async def test_bound_0600_replaces_stale_file_and_stop_is_idempotent(self):
        await self.t.stop()
        self.paths.reply_socket.write_text('stale')
        t = self.make_transport()
        await t.start()
        info = self.paths.reply_socket.lstat()
        self.assertTrue(stat.S_ISSOCK(info.st_mode))
        self.assertEqual(stat.S_IMODE(info.st_mode), 0o600)
        await t.stop()
        await t.stop()
        self.assertFalse(os.path.lexists(self.paths.reply_socket))

    async def test_unsafe_socket_directory_refused(self):
        await self.t.stop()
        os.chmod(self.paths.cc_socks_dir, 0o755)
        try:
            with self.assertRaises(PermissionError):
                await self.make_transport().start()
        finally:
            os.chmod(self.paths.cc_socks_dir, 0o700)

    async def test_native_reply_accepted_and_nothing_written_back(self):
        s = await self.add_session()
        frame = self.native_frame(s, 'hello relay\nsecond line')
        back = await self.send_reply(frame, ident=(4242, '5000'))
        self.assertEqual(back, b'')
        self.assertEqual(self.replies, [(s['host_id'], frame['msg_id'], 'hello relay\nsecond line')])
        self.assertEqual(self.t.describe(s['host_id'])['title'], 'Claude task')

    async def test_unwrapped_native_text_passes_through(self):
        s = await self.add_session()
        frame = self.native_frame(s)
        frame['message']['content'] = 'plain text'
        await self.send_reply(frame, ident=(4242, '5000'))
        self.assertEqual(self.replies, [(s['host_id'], frame['msg_id'], 'plain text')])

    async def test_native_reply_from_mismatch_dropped(self):
        s = await self.add_session()
        frame = self.native_frame(s, from_='uds:/run/user/1000/cc-socks/1.sock')
        await self.send_reply(frame, ident=(4242, '5000'))
        self.assertEqual(self.replies, [])

    async def test_native_reply_from_unknown_or_reused_pid_dropped(self):
        s = await self.add_session()
        await self.send_reply(self.native_frame(s), ident=(8888, '5000'))
        await self.send_reply(self.native_frame(s), ident=(4242, '1'))
        await self.send_reply(self.native_frame(s))            # unbound client: no identity
        self.assertEqual(self.replies, [])

    async def test_garbage_lines_dropped_valid_frame_still_handled(self):
        s = await self.add_session()
        frame = self.native_frame(s)
        raw = b'not json\n[1, 2]\n{"type": "auth", "token": "x"}\n' + (json.dumps(frame) + '\n').encode()
        await self.send_reply(raw=raw, ident=(4242, '5000'))
        self.assertEqual([r[1] for r in self.replies], [frame['msg_id']])

    async def test_oversized_line_dropped_and_connection_closed(self):
        s = await self.add_session()
        frame = self.native_frame(s, 'x' * (REPLY_SOCKET_LINE_MAX + 10))
        back = await self.send_reply(frame, ident=(4242, '5000'))
        self.assertEqual(back, b'')
        self.assertEqual(self.replies, [])
        await self.send_reply(self.native_frame(s), ident=(4242, '5000'))   # socket still serves
        self.assertEqual(len(self.replies), 1)

    async def test_connection_cap(self):
        loop = asyncio.get_running_loop()
        held = []

        async def connect():
            path = self.tmp / 'c' / (uuid.uuid4().hex[:8] + '.c')
            path.parent.mkdir(exist_ok=True)
            sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            sock.bind(str(path))
            self.peers[str(path)] = (7777, '1')
            sock.setblocking(False)
            await loop.sock_connect(sock, str(self.paths.reply_socket))
            return await asyncio.open_unix_connection(sock=sock)
        try:
            for _ in range(REPLY_SOCKET_MAX_CONN):
                held.append(await connect())
            await asyncio.sleep(0.05)
            reader, writer = await connect()
            self.assertEqual(await asyncio.wait_for(reader.read(), 2), b'')     # over the cap: closed
            writer.close()
            with self.assertRaises(TimeoutError):
                await asyncio.wait_for(held[0][0].read(), 0.1)                  # under the cap: open
            held.pop()[1].close()
            await asyncio.sleep(0.05)
            reader, writer = await connect()
            held.append((reader, writer))
            with self.assertRaises(TimeoutError):
                await asyncio.wait_for(reader.read(), 0.1)
        finally:
            for _, writer in held:
                writer.close()

    async def test_idle_connection_closed_after_read_timeout(self):
        self.t.read_timeout = 0.1
        path = self.tmp / 'c.sock'
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        sock.bind(str(path))
        self.peers[str(path)] = (7777, '1')
        sock.setblocking(False)
        await asyncio.get_running_loop().sock_connect(sock, str(self.paths.reply_socket))
        reader, writer = await asyncio.open_unix_connection(sock=sock)
        try:
            self.assertEqual(await asyncio.wait_for(reader.read(), 2), b'')
        finally:
            writer.close()


class DefaultIdentityTests(Base):
    """No injected identity: SO_PEERCRED of real sockets (always this process) + fake /proc start time."""
    use_identity = False

    async def test_deliver_verifies_kernel_peer(self):
        s = await self.add_session(pid=os.getpid(), start='777')
        msg = new_msg()
        d = await self.t.deliver(s['host_id'], msg, titled(msg))
        self.assertEqual(d.state, MsgState.DELIVERED)

    async def test_kernel_peer_mismatch_writes_nothing(self):
        s = await self.add_session(pid=4242, start='5000')
        write_proc(self.paths, os.getpid(), ppid=1, start='1')
        msg = new_msg()
        d = await self.t.deliver(s['host_id'], msg, titled(msg))
        self.assertEqual((d.state, d.detail), (MsgState.FAILED, 'Claude session identity check failed'))
        await until(lambda: len(s['engine'].received) == 1)
        self.assertEqual(s['engine'].received, [b''])

    async def test_native_reply_with_kernel_identity(self):
        s = await self.add_session(pid=os.getpid(), start='777')
        frame = self.native_frame(s)
        await self.send_reply(frame)
        self.assertEqual(self.replies, [(s['host_id'], frame['msg_id'], 'hello relay')])


if __name__ == '__main__':
    unittest.main()
