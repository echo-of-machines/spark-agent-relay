"""Two members, three apps. Temporary DB, fake process tree and local socket."""
import asyncio
from contextlib import closing
import json
import sqlite3
import subprocess
import uuid
from unittest.mock import patch

from spark_session_relay.antigravity import sidecar
from spark_session_relay.antigravity.transport import AntigravityTransport, Session, sessions
from spark_session_relay.identity import IdentityResolver, IdentityError
from spark_session_relay.model import Caller, Delivery, Endpoint, MsgState, Pair, Readiness, Side
from spark_session_relay.procfs import Proc
from spark_session_relay.service import RelayService
from spark_session_relay.store import Store
from tests.fakes import FakeTransport, write_proc
from tests.test_identity import StubClaude
from tests.test_service import ServiceCase, CLAUDE_ID, CODEX_ID, CLAUDE, CODEX

AG = Side.ANTIGRAVITY
RAW = '0abcde10-0000-4000-8000-000000000123'
TARGET = 'ag:' + RAW


class App(FakeTransport):
    def __init__(self):
        super().__init__(AG)
        self.online = True
        self.cached = [Session(TARGET, 'Check', '/work', 10, True)]
        self.script = [Delivery(MsgState.DISPATCHED)] * 6

    async def refresh(self):
        return self.cached if self.online else []

    def gone_for_good(self, endpoint):
        return False

    def session(self, endpoint):
        return next((x for x in self.cached if x.id == endpoint), None)


class ThreeApps(ServiceCase):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.ag = App()
        self.dispatcher.transports[AG] = self.ag
        self.service = RelayService(self.paths, self.store, self.dispatcher, self.discovery, self.codex,
                                    clock=self.clock)
        self.from_ag = Caller(AG, TARGET, 'Check', 123)

    async def request(self, caller, op, **args):
        return await self.service.handle(caller, op, args, str(uuid.uuid4()))

    async def start(self, caller):
        result = await self.request(caller, 'pair', target=TARGET, body='private 星空')
        self.assertEqual(result.result, 'waiting', result.text)
        return result.data['ref']

    async def test_status_exposes_helper_availability_without_a_directory(self):
        self.assertEqual(self.service.snapshot()['antigravity'], {'online': True})
        self.assertNotIn(TARGET, str(self.service.snapshot()))
        self.assertNotIn(self.ag.cached[0].title, str(self.service.snapshot()))

    async def test_two_apps_racing_for_one_session(self):
        outcomes = await asyncio.gather(*(self.request(c, 'pair', target=TARGET, body='first')
                                          for c in (self.from_claude, self.from_codex)))
        self.assertEqual([r.result for r in outcomes], ['waiting', 'waiting'])
        self.assertEqual(len(self.store.active_pairs_for(TARGET)), 2)
        [(_, first, _)] = self.ag.sent
        a, b = sorted(outcomes, key=lambda r: self.store.messages[first].pair_id[:4] != r.data['pair'])
        self.assertNotEqual((await self.request(self.from_ag, 'receive', ref=b.data['ref'])).exit, 0)
        for count, result in enumerate((a, b), 1):
            self.assertEqual(len(self.ag.sent), count)
            read = await self.request(self.from_ag, 'receive', ref=result.data['ref'])
            self.assertEqual(read.exit, 0, read.text)
            await self.settle(20)

    async def test_collection_is_bound_and_repeatable_then_reply(self):
        ref = await self.start(self.from_codex)
        pair = self.store.active_pair_for(TARGET)
        other = Caller(AG, 'ag:' + str(uuid.uuid4()), 'Other', 22)
        for caller, value in [(other, ref), (self.from_ag, ref + '0')]:
            self.assertNotEqual((await self.request(caller, 'receive', ref=value)).exit, 0)
        self.assertNotEqual((await self.request(self.from_ag, 'send', ref=ref, body='too soon')).exit, 0)
        result = await self.request(self.from_ag, 'receive', ref=ref)
        self.assertIn('private 星空', result.data['message'])
        self.assertEqual((await self.request(self.from_ag, 'receive', ref=ref)).data, result.data)
        self.assertNotEqual((await self.request(other, 'receive', ref=ref)).exit, 0)
        reply = await self.request(self.from_ag, 'send', ref=ref, body='answer')
        self.assertEqual(reply.exit, 0, reply.text)
        self.assertIn('Antigravity session', self.codex.sent[0][2])
        self.assertEqual(self.codex.sent[0][0], CODEX_ID)
        a, b = self.messages(pair)
        self.assertEqual(a.id, b.about_id)
        self.assertNotIn('private', self.store.journal_path(pair.id).read_text())
        await self.service.tick()
        snap = self.service.snapshot()
        self.assertNotIn('claude', snap['pairs'][0])
        self.assertNotIn(TARGET, json.dumps(snap))
        self.assertNotIn('private', json.dumps(snap))
        reopened = Store(self.paths)
        reopened.open()
        self.assertEqual(reopened.active_pair_for(TARGET).other(AG), CODEX)

    async def test_end_then_switch_rejects_old_notification_and_reply(self):
        ref = await self.start(self.from_claude)
        old = self.store.active_pair_for(TARGET)
        await self.request(self.from_claude, 'end', ref=ref)
        self.assertEqual(self.messages(old)[0].state, MsgState.CANCELLED)
        await self.start(self.from_codex)
        for op in ('send', 'receive', 'end'):
            self.assertNotEqual((await self.request(self.from_ag, op, ref=ref, body='late')).exit, 0)
        self.assertEqual(self.store.active_pair_for(TARGET).other(AG), CODEX)

    async def test_ag_initiates_claude_and_gets_native_answer(self):
        result = await self.request(self.from_ag, 'pair', target=CLAUDE_ID, body='hello')
        self.assertEqual(result.exit, 0, result.text)
        self.assertEqual(self.claude.sent[0][0], CLAUDE_ID)
        await self.service.on_native_reply(self.me, 'one', 'response')
        await self.settle()
        self.assertEqual(self.ag.sent[0][0], TARGET)
        self.assertFalse(self.codex.sent)
        self.assertEqual(len(self.messages(self.live_pair())), 2)

    async def test_ag_initiates_codex_and_admin_end_notifies_only_members(self):
        result = await self.request(self.from_ag, 'pair', target=CODEX_ID, body='hello')
        self.assertEqual(result.exit, 0, result.text)
        pair = self.store.active_pair_for(TARGET)
        self.assertIn('Antigravity', (await self.request(self.admin, 'admin', action='list')).text)
        await self.request(self.admin, 'admin', action='end-all')
        self.assertCountEqual([m.recipient for m in self.notices(pair)], [AG, CODEX])

    async def test_picker_and_app_filter_recheck(self):
        result = await self.request(self.from_ag, 'suggest')
        self.assertCountEqual([c['app'] for c in result.data['choices']], ['codex', 'claude'])
        result = await self.request(self.from_codex, 'suggest', app='antigravity')
        self.assertEqual([c['id'] for c in result.data['choices']], [TARGET])
        self.assertIn(TARGET, (await self.request(self.from_claude, 'find', app='antigravity')).text)
        self.ag.online = False
        self.assertNotEqual((await self.request(self.from_claude, 'pair', target=TARGET, body='oops')).exit, 0)
        self.assertFalse(self.store.pairs)

    async def test_fifo_and_stalled_collection_warning(self):
        ref = await self.start(self.from_claude)
        pair = self.live_pair()
        waiting = await self.request(self.from_claude, 'send', body='next', ref=ref)
        self.assertEqual(waiting.result, 'waiting')
        self.assertEqual(len(self.ag.sent), 1)
        self.clock.t += 61
        await self.service.monitor.check(pair)
        self.assertIn('Antigravity', self.service.monitor.alerts[pair.id])
        self.assertEqual((await self.request(self.from_ag, 'receive', ref=ref)).result, 'collected')
        await self.settle()
        self.assertEqual(len(self.ag.sent), 2)
        self.assertIn('next', self.ag.sent[-1][2])

    async def test_fetch_during_notification(self):
        self.ag.deliver_gate = asyncio.Event()
        start = asyncio.create_task(self.start_or_collected())
        await self.settle()
        pair = self.store.active_pair_for(TARGET)
        result = await self.request(self.from_ag, 'receive', ref=pair.short_id + '#1')
        self.assertEqual(result.result, 'collected')
        self.ag.deliver_gate.set()
        await start
        self.assertIs(self.messages(pair)[0].state, MsgState.DELIVERED)

    async def start_or_collected(self):
        result = await self.request(self.from_claude, 'pair', target=TARGET, body='fast')
        self.assertEqual(result.exit, 0)

    async def test_restart_of_uncollected_notification_does_not_resend(self):
        ref = await self.start(self.from_claude)
        msg = self.messages(self.live_pair())[0]
        msg.body = ''
        self.dispatcher.recover()
        await self.settle()
        self.assertIs(msg.state, MsgState.FAILED)
        self.assertFalse(self.store.active_pair_for(TARGET))
        self.assertNotEqual((await self.request(self.from_ag, 'receive', ref=ref)).exit, 0)
        self.assertEqual(len(self.ag.sent), 1)

    async def test_three_endpoints_rejected(self):
        with self.assertRaises(ValueError):
            Pair('invalid', 0, AG, Endpoint(CLAUDE, CLAUDE_ID, '', ''), Endpoint(CODEX, CODEX_ID, '', ''),
                 antigravity=Endpoint(AG, TARGET, '', ''))


class Adapter(ServiceCase):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.paths.antigravity_db.parent.mkdir(parents=True)
        with closing(sqlite3.connect(self.paths.antigravity_db)) as db:
            db.execute("""CREATE TABLE conversation_summaries(
                conversation_id, title, workspace_uris, last_modified_time, status, not_fully_idle,
                source, app_data_dir, nesting_depth, parent_conversation_id, killed, battle_id)""")
            for source, depth, killed in [('', 0, 0), ('CLI', 0, 0), ('', 1, 0), ('', 0, 1)]:
                db.execute("""INSERT INTO conversation_summaries VALUES (?, 'Title', '["file:///work%20one"]',
                    '2026-10-12 12:00:00+00:00', 'CASCADE_RUN_STATUS_IDLE', 0, ?, 'antigravity', ?, '', ?, '')""",
                           (str(uuid.uuid4()) if source or depth or killed else RAW, source, depth, killed))
            db.commit()

    async def test_identity_and_filter(self):
        [s] = sessions(self.paths)
        self.assertEqual((s.id, s.cwd), (TARGET, '/work one'))
        resolver = IdentityResolver(self.paths, Proc(self.paths.proc_root), StubClaude(self.paths), lambda _: None)
        env = {'ANTIGRAVITY_CONVERSATION_ID': RAW}
        write_proc(self.paths, 22, ppid=1, exe=self.paths.antigravity_exe)
        write_proc(self.paths, 23, ppid=22, exe=self.paths.antigravity_server)
        write_proc(self.paths, 24, ppid=23, exe='/bin/bash', environ=env)
        write_proc(self.paths, 25, ppid=24, exe='/bin/python3', environ={'ANTIGRAVITY_CONVERSATION_ID':'fake'})
        self.assertEqual(resolver.resolve(25, 'send').endpoint_id, TARGET)
        write_proc(self.paths, 24, ppid=23, exe='/bin/bash')
        with self.assertRaises(IdentityError):
            resolver.resolve(25, 'send')
        self.assertTrue(resolver.resolve(25, 'admin').is_agent)

    async def test_socket_notification_carries_only_reference(self):
        ag = AntigravityTransport(self.paths)
        self.paths.runtime_dir.mkdir(parents=True, exist_ok=True)
        args = []
        def run(argv, **kw):
            args.append(argv)
            return subprocess.CompletedProcess(argv, 0, json.dumps(
                {'response':{'sendMessage':{'recipientId':argv[2], 'content':argv[3]}}}).encode())
        server = await asyncio.start_unix_server(sidecar.handle, self.paths.antigravity_socket)
        async with server, asyncio.timeout(5):
            self.assertIs(await ag.readiness(TARGET), Readiness.IDLE)
            with patch.object(sidecar.subprocess, 'run', run):
                msg = type('Msg', (), dict(seq=3, pair_id='acde123', kind='message'))()
                result = await ag.deliver(TARGET, msg, 'secret payload')
            self.assertIs(result.state, MsgState.DISPATCHED)
            self.assertNotIn('secret payload', repr(args))
            self.assertIn('receive --ref acde#3', args[0][-1])
            self.assertEqual(args[0][2], RAW)

    async def test_wrong_receipt_is_uncertain_and_invalid_ref_rejected(self):
        response = b'{"response":{"sendMessage":{"recipientId":"other","content":"x"}}}'
        with patch.object(sidecar.subprocess, 'run', return_value=subprocess.CompletedProcess([], 0, response)) as run:
            self.assertEqual(sidecar.wake(RAW, 'ab12#3', False), 'uncertain')
            with self.assertRaises(ValueError):
                sidecar.wake(RAW, 'ab12#3 ; echo bad', False)
            run.assert_called_once()
