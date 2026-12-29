"""Antigravity recovery regressions. No live apps, network or user files."""
import asyncio
from contextlib import closing
import errno
import socket
import sys
import json
from pathlib import Path
import sqlite3
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from spark_agent_relay.antigravity.install import install
from spark_agent_relay.antigravity.transport import AntigravityTransport
from spark_agent_relay.dispatch import Dispatcher
from spark_agent_relay.identity import IdentityError, IdentityResolver
from spark_agent_relay.model import Delivery, MsgState as S, Readiness
from spark_agent_relay.procfs import Proc
from spark_agent_relay.service import RelayService
from spark_agent_relay.store import Store, read_events
from spark_agent_relay.transports import target_hook
from tests import test_antigravity as base
from tests.fakes import new_message, write_proc
from tests.test_identity import StubClaude
from tests.test_service import CODEX_ID, ServiceCase


class Recovery(ServiceCase):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.ag = base.App()
        self.dispatcher.transports[base.AG] = self.ag
        self.from_ag = base.Caller(base.AG, base.TARGET, 'Check', 123)
        self.connect()

    def connect(self):
        self.service = RelayService(self.paths, self.store, self.dispatcher, self.discovery, self.codex,
                                    clock=self.clock, notifier=lambda *args: self.notes.append(args))

    async def reopen(self):
        await self.dispatcher.stop()
        self.store = Store(self.paths, clock=self.clock)
        self.store.open()
        self.dispatcher = Dispatcher(self.store, self.dispatcher.transports, sleep=self.clock.sleep,
                                     paused=self.paths.pause_flag.exists)
        self.connect()
        self.dispatcher.recover()
        await self.settle(20)

    async def begin(self, body='first'):
        result = await self.pair(target=base.TARGET, body=body)
        return result.data['ref']

    async def read(self, ref):
        return await self.call(self.from_ag, 'receive', ref=ref)

    async def test_uncertain_wake_gives_out_of_band_recovery(self):
        self.ag.script[0] = Delivery(S.UNCERTAIN)
        result = await self.pair(target=base.TARGET)
        self.assertEqual(result.exit, 4)
        ref = result.data['ref']
        self.assertIn('spark-agent-relay receive --ref ' + ref, result.text)
        self.assertNotIn('ask your partner', result.text)
        await self.read(ref)
        self.ag.status[base.TARGET] = Readiness.BUSY
        self.ag.script[0] = Delivery(S.UNCERTAIN)
        await self.call(self.from_claude, 'send', ref=ref, body='later')
        self.ag.status.clear()
        await self.settle(30)
        [notice] = self.notices(self.live_pair())
        self.assertIn('spark-agent-relay receive --ref ' + ref.split('#')[0] + '#2', notice.body)

    async def test_replay_after_answer_warns_against_duplicate(self):
        ref = await self.begin()
        await self.read(ref)
        await self.call(self.from_ag, 'send', ref=ref, body='answer')
        self.assertIn('already replied with #2', (await self.read(ref)).text)

    async def test_paused_replay_gets_one_reminder_without_another_delivery(self):
        ref = await self.begin()
        first = await self.read(ref)
        msg = self.messages(self.live_pair())[0]
        await self.call(self.admin, 'admin', action='pause')
        for _ in range(2):
            self.assertEqual((await self.read(ref)).result, 'paused')
        await self.call(self.admin, 'admin', action='resume')
        await self.settle(30)
        self.assertEqual(len(self.ag.sent), 2)
        self.assertIs(msg.state, S.DELIVERED)
        self.assertEqual((await self.read(ref)).data, first.data)
        events = read_events(self.store.journal_path(msg.pair_id))
        self.assertEqual(sum(e.get('state') == 'delivered' for e in events), 1)

    async def test_paused_end_notice_survives_reopen(self):
        ref = await self.begin()
        await self.read(ref)
        p = self.live_pair()
        await self.call(self.from_claude, 'end', ref=ref)
        await self.settle(30)
        [notice] = self.notices(p)
        ref = f'{p.short_id}#{notice.seq}'
        await self.call(self.admin, 'admin', action='pause')
        self.assertEqual((await self.read(ref)).result, 'paused')
        await self.reopen()
        self.assertEqual(len(self.ag.sent), 2)
        await self.call(self.admin, 'admin', action='resume')
        await self.settle(30)
        self.assertEqual(len(self.ag.sent), 3)
        self.assertEqual((await self.read(ref)).data['message'], notice.body)

    async def test_end_notice_replay_is_scoped(self):
        ref = await self.begin()
        await self.read(ref)
        p = self.live_pair()
        await self.call(self.from_claude, 'end', ref=ref)
        await self.settle(20)
        [notice] = self.notices(p)
        ref = f'{p.short_id}#{notice.seq}'
        for _ in range(2):
            self.assertEqual((await self.read(ref)).data.get('message'), notice.body)
        other = base.Caller(base.AG, 'ag:other', 'other', 432)
        self.assertNotEqual((await self.call(other, 'receive', ref=ref)).exit, 0)
        events = read_events(self.store.journal_path(p.id))
        self.assertEqual(sum(e.get('id') == notice.id and e.get('state') == 'delivered' for e in events), 1)

    async def test_old_reference_still_works_while_reminder_waits(self):
        ref = await self.begin()
        await self.call(self.admin, 'admin', action='pause')
        await self.read(ref)
        self.ag.status[base.TARGET] = Readiness.CLOSED
        await self.call(self.admin, 'admin', action='resume')
        await self.settle(20)
        await self.call(self.from_claude, 'send', ref=ref, body='second')
        self.assertNotEqual((await self.read(self.live_pair().short_id + '#2')).exit, 0)
        self.assertEqual((await self.read(ref)).exit, 0)
        self.ag.status.clear()
        await self.settle(30)
        self.assertEqual([s[1] for s in self.ag.sent], [m.id for m in self.messages(self.live_pair())])

    async def test_collection_wins_over_late_requeue(self):
        ref = await self.begin()
        msg = self.messages(self.live_pair())[0]
        await self.call(self.admin, 'admin', action='pause')
        await self.read(ref)
        self.ag.script[0] = Delivery(S.FAILED, 'busy', requeue=True)
        self.ag.deliver_gate = asyncio.Event()
        await self.call(self.admin, 'admin', action='resume')
        await self.settle(20)
        self.assertIs(msg.state, S.DISPATCHING)
        self.assertEqual((await self.read(ref)).exit, 0)
        self.ag.deliver_gate.set()
        await self.settle(30)
        self.assertIs(msg.state, S.DELIVERED)
        self.assertEqual(len(self.ag.sent), 2)

    async def test_failed_resume_journal_does_not_skip_reconcile(self):
        ref = await self.begin()
        await self.call(self.admin, 'admin', action='pause')
        await self.read(ref)
        other = self.make_pair(claude_id='local_other')
        pending = self.store.accept(new_message(other, base.CLAUDE))
        self.store.set_state(pending.id, S.QUEUED, 'busy')
        with patch.object(self.store, 'set_state', side_effect=OSError(errno.ENOSPC, 'full')):
            result = await self.call(self.admin, 'admin', action='resume')
            self.assertEqual(result.exit, 0)
            self.assertFalse(self.paths.pause_flag.exists())
            self.dispatcher.reconcile()
            self.assertIn((other.id, base.CODEX), self.dispatcher._workers)
        await self.settle(20)
        self.assertIs(pending.state, S.DELIVERED)
        self.dispatcher.reconcile()
        await self.settle(25)
        self.assertEqual(len(self.ag.sent), 2)

    async def test_reread_before_reminder_socket_write_cancels_wake(self):
        ref = await self.begin()
        await self.read(ref)
        await self.call(self.admin, 'admin', action='pause')
        await self.read(ref)
        gate = asyncio.Event()
        deliver = self.ag.deliver

        async def delayed(*args):
            await gate.wait()
            return await deliver(*args)

        with patch.object(self.ag, 'deliver', delayed):
            await self.call(self.admin, 'admin', action='resume')
            await self.settle(20)
            self.assertEqual((await self.read(ref)).exit, 0)
            gate.set()
            await self.settle(30)
        self.assertEqual(len(self.ag.sent), 1)

    async def test_old_uncertain_message_in_closed_pair_stays_closed(self):
        ref = await self.begin()
        p = self.live_pair()
        msg = self.messages(p)[0]
        await self.call(self.from_claude, 'end', ref=ref)
        await self.settle(20)
        self.store.set_state(msg.id, S.UNCERTAIN)
        await self.reopen()
        self.assertIs(self.store.messages[msg.id].state, S.CANCELLED)
        self.assertFalse(self.notices(p, base.CLAUDE))

    async def test_pre_upgrade_uncertain_notice_still_matches_its_journal(self):
        await self.begin()
        p = self.live_pair()
        msg = self.messages(p)[0]
        self.claude.status[self.from_claude.endpoint_id] = Readiness.BUSY
        notice = self.dispatcher.notice(p.id, base.CLAUDE, 'uncertain', msg, to=base.AG, seq=1, legacy=True)
        await self.settle(20)
        self.assertIs(notice.state, S.QUEUED)
        await self.reopen()
        self.assertEqual(self.store.messages[notice.id].body, notice.body)
        self.claude.status.clear()
        await self.settle(25)
        self.assertEqual(len(self.claude.sent), 1)

    async def test_stalls_are_deduplicated_per_announcement(self):
        ref = await self.begin()
        p = self.live_pair()
        self.notes.clear()
        for n in (1, 2):
            if n == 2:
                await self.call(self.admin, 'admin', action='pause')
                await self.read(ref)
                await self.call(self.admin, 'admin', action='resume')
                await self.settle(20)
            self.clock.t += 120
            for _ in range(2):
                await self.service.monitor.check(p)
            self.assertEqual(len(self.notes), n)

    async def test_transient_absence_is_reset_by_positive_sighting(self):
        await self.begin()
        p = self.live_pair()
        for missing in (True, False, True):
            self.ag.gone_for_good = lambda endpoint: missing
            await self.service._end_if_gone(p)
            self.assertEqual(p.state, 'active')
        await self.service._end_if_gone(p)
        self.assertEqual(p.state, 'ended')

    async def test_replay_large_body_is_scoped_and_journaled_once(self):
        ref = await self.begin('星空' * 30000)
        p = self.live_pair()
        one = await self.read(ref)
        two = await self.read(ref)
        self.assertEqual(two.exit, 0)
        self.assertEqual(two.data['message'], one.data['message'])
        self.assertEqual(len(self.ag.sent), 1)
        events = read_events(self.store.journal_path(p.id))
        self.assertEqual(sum(e.get('state') == 'delivered' for e in events), 1)
        await self.call(self.from_claude, 'end', ref=ref)
        self.assertNotEqual((await self.read(ref)).exit, 0)

    async def test_crossed_reply_cannot_hide_stalled_followup(self):
        ref = await self.begin()
        await self.read(ref)
        p = self.live_pair()
        self.ag.status[base.TARGET] = Readiness.BUSY
        await self.call(self.from_claude, 'send', ref=ref, body='second')
        await self.call(self.from_ag, 'send', ref=ref, body='answer to first')
        self.ag.status.clear()
        await self.settle(30)
        self.assertIs(self.messages(p)[1].state, S.DISPATCHED)
        self.notes.clear()
        self.clock.t += 3600
        await self.service.monitor.check(p)
        await self.service.monitor.check(p)
        self.assertEqual(len(self.notes), 1)
        self.assertIn(p.short_id + '#2', self.service.monitor.alerts[p.id])
        await self.read(p.short_id + '#2')
        await self.service.monitor.check(p)
        self.assertNotIn(p.id, self.service.monitor.alerts)

    async def test_deleted_or_killed_session_ends_pair(self):
        await self.begin()
        p = self.live_pair()
        self.ag.gone_for_good = lambda ident: ident == base.TARGET
        await self.service._end_if_gone(p)
        self.assertEqual(p.state, 'active')
        await self.service._end_if_gone(p)
        self.assertEqual(p.state, 'ended')
        self.assertEqual([m.recipient for m in self.notices(p)], [base.CLAUDE])

    async def test_restart_recovers_announced_end_without_second_wake(self):
        ref = await self.begin()
        await self.read(ref)
        p = self.live_pair()
        await self.call(self.from_claude, 'end', ref=ref, reason='done')
        await self.settle(20)
        [notice] = self.notices(p)
        self.assertIs(notice.state, S.DISPATCHED)
        ref = f'{p.short_id}#{notice.seq}'
        await self.reopen()
        self.assertEqual((await self.read(ref)).data.get('message'), notice.body)
        self.assertEqual((await self.read(ref)).data.get('message'), notice.body)
        self.assertEqual(len(self.ag.sent), 2)

    async def test_restart_recovers_failure_notice(self):
        ref = await self.begin()
        await self.read(ref)
        p = self.live_pair()
        self.claude.status[self.from_claude.endpoint_id] = Readiness.BUSY
        self.claude.script = [Delivery(S.FAILED, 'refused')]
        await self.call(self.from_ag, 'send', ref=ref, body='answer')
        self.claude.status.clear()
        await self.settle(30)
        [notice] = self.notices(p)
        self.assertIs(notice.state, S.DISPATCHED)
        await self.reopen()
        self.assertEqual((await self.read(f'{p.short_id}#{notice.seq}')).data.get('message'), notice.body)
        self.assertEqual(len(self.ag.sent), 2)

    async def test_pause_blocks_content_then_renotifies_only_on_attempt(self):
        ref = await self.begin()
        await self.call(self.admin, 'admin', action='pause')
        self.assertEqual((await self.read(ref)).result, 'paused')
        self.assertEqual((await self.read(ref)).result, 'paused')
        await self.settle(10)
        self.assertEqual(len(self.ag.sent), 1)
        await self.call(self.admin, 'admin', action='resume')
        await self.call(self.admin, 'admin', action='resume')
        await self.settle(20)
        self.assertEqual(len(self.ag.sent), 2)
        self.assertEqual((await self.read(ref)).exit, 0)
        await self.call(self.admin, 'admin', action='pause')
        await self.call(self.admin, 'admin', action='resume')
        await self.settle(10)
        self.assertEqual(len(self.ag.sent), 2)

    async def test_pause_and_resume_while_agentapi_is_returning(self):
        self.ag.deliver_gate = asyncio.Event()
        first = asyncio.create_task(self.begin())
        await self.settle(15)
        p = self.live_pair()
        ref = p.short_id + '#1'
        self.assertIs(self.messages(p)[0].state, S.DISPATCHING)
        await self.call(self.admin, 'admin', action='pause')
        self.assertEqual((await self.read(ref)).result, 'paused')
        await self.call(self.admin, 'admin', action='resume')
        self.ag.deliver_gate.set()
        await first
        await self.settle(20)
        self.assertEqual(len(self.ag.sent), 2)
        self.assertEqual((await self.read(ref)).exit, 0)

    async def test_unchallenged_pause_and_closed_pair_do_not_wake(self):
        ref = await self.begin()
        await self.call(self.admin, 'admin', action='pause')
        await self.call(self.admin, 'admin', action='resume')
        await self.settle(10)
        self.assertEqual(len(self.ag.sent), 1)
        await self.call(self.admin, 'admin', action='pause')
        self.assertEqual((await self.read(ref)).result, 'paused')
        await self.call(self.from_claude, 'end', ref=ref)
        await self.call(self.admin, 'admin', action='resume')
        await self.settle(20)
        self.assertEqual(len(self.ag.sent), 2)
        self.assertIn('notice', self.ag.sent[-1][2])
        self.assertNotEqual((await self.read(ref)).exit, 0)

    async def test_restart_mid_wake_fails_uncollected_first_message(self):
        await self.begin()
        p = self.live_pair()
        msg = self.messages(p)[0]
        self.store.set_state(msg.id, S.DISPATCHING)
        await self.reopen()
        self.assertIs(self.store.messages[msg.id].state, S.FAILED)
        self.assertEqual(self.store.pairs[p.id].state, 'ended')
        self.assertEqual(len(self.notices(p)), 1)

    async def test_offline_starter(self):
        self.ag.online = False
        r = await self.pair(self.from_ag, CODEX_ID)
        self.assertNotEqual(r.exit, 0)
        self.assertIn('offline', r.text)
        self.assertFalse(self.store.pairs)

    async def test_uncertain_wake_preserves_fifo_and_alerts(self):
        self.ag.script[0] = Delivery(S.UNCERTAIN, 'wake unconfirmed')
        ref = await self.begin()
        await self.call(self.from_claude, 'send', ref=ref, body='next')
        self.assertEqual(len(self.ag.sent), 1)
        self.clock.t += 120
        await self.service.monitor.check(self.live_pair())
        self.assertIn(ref, self.service.monitor.alerts[self.live_pair().id])
        await self.read(ref)
        await self.settle(20)
        self.assertEqual(len(self.ag.sent), 2)

    async def test_offline_alert(self):
        self.ag.status[base.TARGET] = Readiness.CLOSED
        await self.begin()
        p = self.live_pair()
        self.clock.t += 1200
        await self.service.monitor.check(p)
        self.assertIn('Antigravity', self.service.monitor.alerts.get(p.id, ''))

    async def test_partial_discovery(self):
        with patch.object(self.codex, 'tasks', AsyncMock(side_effect=OSError('unavailable'))):
            for op in ('find', 'suggest'):
                with self.subTest(op=op):
                    r = await self.call(self.from_claude, op)
                    self.assertEqual(r.exit, 0)
                    self.assertIn(base.TARGET, r.text)
                    self.assertIn('Codex', r.text)
                    self.assertNotEqual((await self.call(self.from_claude, op, app='codex')).exit, 0)

    async def test_numbering_across_apps(self):
        result = await self.call(self.from_claude, 'find')
        self.assertEqual([s.split('.')[0] for s in result.text.splitlines() if s[:1].isdigit()], ['1','2'])


class Compatibility(ServiceCase):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        db_path = self.paths.antigravity_db
        db_path.parent.mkdir(parents=True)
        with closing(sqlite3.connect(db_path)) as db:
            db.execute('''CREATE TABLE conversation_summaries(conversation_id, title, workspace_uris,
                last_modified_time, status, not_fully_idle, source, app_data_dir, nesting_depth,
                parent_conversation_id, killed, battle_id)''')
            db.execute('''INSERT INTO conversation_summaries VALUES (?, 'Test', '', '2026-10-01 10:00:00',
                'CASCADE_RUN_STATUS_IDLE', 0, '', 'antigravity', 0, '', 0, '')''', (base.RAW,))
            db.commit()

    async def test_snap_runtime_same_revision(self):
        resolver = IdentityResolver(self.paths, Proc(self.paths.proc_root), StubClaude(self.paths), lambda _: None)
        def root(revision):
            return Path('/snap/antigravity') / revision / 'opt/antigravity'
        write_proc(self.paths, 22, ppid=1, exe=root('96') / 'antigravity')
        write_proc(self.paths, 23, ppid=22, exe=root('96') / 'resources/bin/language_server')
        write_proc(self.paths, 24, ppid=23, exe='/bin/bash', environ={'ANTIGRAVITY_CONVERSATION_ID': base.RAW})
        self.assertEqual(resolver.resolve(24, 'receive').endpoint_id, base.TARGET)
        for rev in ('97', 'fake'):
            write_proc(self.paths, 22, ppid=1, exe=root(rev) / 'antigravity')
            with self.assertRaises(IdentityError):
                resolver.resolve(24, 'send')
        write_proc(self.paths, 23, ppid=22, exe=root('fake') / 'resources/bin/language_server')
        with self.assertRaises(IdentityError):
            resolver.resolve(24, 'send')

    async def test_renamed_app_binary(self):
        """Antigravity 2.43 (Snap revision 101) renamed its main program to antigravity-app."""
        resolver = IdentityResolver(self.paths, Proc(self.paths.proc_root), StubClaude(self.paths), lambda _: None)
        def root(revision):
            return Path('/snap/antigravity') / revision / 'opt/antigravity'
        write_proc(self.paths, 22, ppid=1, exe=root('101') / 'antigravity-app')
        write_proc(self.paths, 23, ppid=22, exe=root('101') / 'resources/bin/language_server')
        write_proc(self.paths, 24, ppid=23, exe='/bin/bash', environ={'ANTIGRAVITY_CONVERSATION_ID': base.RAW})
        self.assertEqual(resolver.resolve(24, 'receive').endpoint_id, base.TARGET)
        # The app's own helper (same program, started by the language server) is still not a conversation.
        write_proc(self.paths, 25, ppid=23, exe=root('101') / 'antigravity-app')
        write_proc(self.paths, 26, ppid=25, exe='/bin/bash', environ={'ANTIGRAVITY_CONVERSATION_ID': base.RAW})
        with self.assertRaises(IdentityError) as error:
            resolver.resolve(26, 'send')
        self.assertIn('Antigravity helper', error.exception.text)
        for parent in (root('102') / 'antigravity-app', root('101') / 'other-app'):
            write_proc(self.paths, 22, ppid=1, exe=parent)
            with self.assertRaises(IdentityError):
                resolver.resolve(24, 'send')
        # The native package, should it adopt the same name.
        native = self.paths.antigravity_exe.parent
        write_proc(self.paths, 22, ppid=1, exe=native / 'antigravity-app')
        write_proc(self.paths, 23, ppid=22, exe=self.paths.antigravity_server)
        self.assertEqual(resolver.resolve(24, 'receive').endpoint_id, base.TARGET)
        write_proc(self.paths, 22, ppid=1, exe='/tmp/antigravity-app')
        with self.assertRaises(IdentityError):
            resolver.resolve(24, 'send')

    async def test_empty_index_is_inconclusive_but_missing_in_populated_index_counts(self):
        ag = AntigravityTransport(self.paths)
        with closing(sqlite3.connect(self.paths.antigravity_db)) as db:
            db.execute('DELETE FROM conversation_summaries')
            db.commit()
            self.assertFalse(ag.gone_for_good(base.TARGET))
            db.execute("INSERT INTO conversation_summaries(conversation_id,killed) VALUES ('another',0)")
            db.commit()
            self.assertTrue(ag.gone_for_good(base.TARGET))

    async def test_unreadable_index_is_retryable_unknown_session_is_refused(self):
        resolver = IdentityResolver(self.paths, Proc(self.paths.proc_root), StubClaude(self.paths), lambda _: None)
        write_proc(self.paths, 22, ppid=1, exe=self.paths.antigravity_exe)
        write_proc(self.paths, 23, ppid=22, exe=self.paths.antigravity_server)
        write_proc(self.paths, 24, ppid=23, exe='/bin/bash', environ={'ANTIGRAVITY_CONVERSATION_ID': base.RAW})
        path = self.paths.antigravity_db
        with closing(sqlite3.connect(path)) as db:
            db.execute('BEGIN EXCLUSIVE')
            with self.assertRaises(IdentityError) as error:
                await asyncio.to_thread(resolver.resolve, 24, 'receive')
            self.assertEqual(error.exception.exit, 5)
            self.assertIn('once more', error.exception.text)
            db.rollback()
            self.assertEqual(resolver.resolve(24, 'receive').endpoint_id, base.TARGET)
            db.execute("UPDATE conversation_summaries SET conversation_id = 'different'")
            db.commit()
            with self.assertRaises(IdentityError) as error:
                resolver.resolve(24, 'receive')
            self.assertEqual(error.exception.exit, 6)
        path.rename(path.with_suffix('.old'))
        with self.assertRaises(IdentityError) as error:
            resolver.resolve(24, 'receive')
        self.assertEqual(error.exception.exit, 5)

    async def test_positive_deletion_evidence_only(self):
        ag = AntigravityTransport(self.paths)
        target = base.TARGET
        self.assertFalse(ag.gone_for_good(target))
        with closing(sqlite3.connect(self.paths.antigravity_db)) as db:
            db.execute('BEGIN EXCLUSIVE')
            self.assertFalse(await asyncio.to_thread(ag.gone_for_good, target))
            db.execute('update conversation_summaries set killed=1 where conversation_id=?', (base.RAW,))
            db.commit()
            self.assertTrue(ag.gone_for_good(target))
            db.execute('delete from conversation_summaries where conversation_id=?', (base.RAW,))
            db.commit()
            self.assertFalse(ag.gone_for_good(target))
        self.paths.antigravity_db.rename(self.paths.antigravity_db.with_suffix('.bak'))
        self.assertFalse(ag.gone_for_good(target))

    async def test_journal_failure_before_socket_write(self):
        ag = AntigravityTransport(self.paths)
        self.paths.runtime_dir.mkdir(parents=True, exist_ok=True)
        payload = bytearray()
        async def capture(reader, writer):
            payload.extend(await reader.read())
            writer.close()
        def fail(info):
            raise OSError(errno.ENOSPC, 'disk full')
        server = await asyncio.start_unix_server(capture, self.paths.antigravity_socket)
        async with server, asyncio.timeout(3):
            with target_hook(fail):
                result = await ag.deliver(base.TARGET, SimpleNamespace(pair_id='abcd123',seq=1,kind='message'), 'content')
            await self.settle(10)
        self.assertFalse(payload)
        self.assertEqual((result.state, result.requeue), (S.FAILED, True))

    async def test_helper_startup_lock_stale_socket_and_unsafe_directory(self):
        root = self.paths.runtime_dir
        root.mkdir(mode=0o700, exist_ok=True, parents=True)
        root.chmod(0o700)
        path = self.paths.antigravity_socket
        with socket.socket(socket.AF_UNIX) as stale:
            stale.bind(str(path))

        async def launch():
            return await asyncio.create_subprocess_exec(
                sys.executable, '-I', str(Path(base.sidecar.__file__)),
                env={'ANTIGRAVITY_LS_ADDRESS': 'test', 'XDG_RUNTIME_DIR': str(root)},
                stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.DEVNULL)

        async def ping():
            for _ in range(100):
                try:
                    reader, writer = await asyncio.open_unix_connection(path)
                except OSError:
                    await asyncio.sleep(0.01)
                    continue
                writer.write(b'{}\n')
                try:
                    return await asyncio.wait_for(reader.readline(), 2)
                finally:
                    writer.close()
                    await writer.wait_closed()
            self.fail('helper never became ready')

        worker = await launch()
        try:
            self.assertEqual(await ping(), b'ready\n')
            self.assertEqual(path.stat().st_mode & 0o077, 0)
            other = await launch()
            self.assertNotEqual(await asyncio.wait_for(other.wait(), 3), 0)
            self.assertEqual(await ping(), b'ready\n')
        finally:
            if worker.returncode is None:
                worker.terminate()
            await worker.wait()
        root.chmod(0o755)
        unsafe = await launch()
        self.assertNotEqual(await asyncio.wait_for(unsafe.wait(), 3), 0)

    async def test_install_preserves_existing_configuration(self):
        cfg = self.paths.home / '.gemini/config/config.json'
        cfg.parent.mkdir(parents=True, exist_ok=True)
        cfg.write_text('{"plugins": {"existing": 1}}')
        install(self.paths.home)
        first = cfg.read_bytes()
        install(self.paths.home)
        self.assertEqual(first, cfg.read_bytes())
        self.assertTrue(json.loads(first)['sidecars']['spark-agent-relay']['enabled'])
        self.assertEqual(json.loads(first)['plugins'], {'existing':1})
