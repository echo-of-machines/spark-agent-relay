"""Relay 3.1 regressions using temporary stores, fake apps and synthetic metadata."""
import asyncio
from contextlib import closing
import json
import sqlite3
from unittest.mock import patch
import uuid

from spark_agent_relay.codex.transport import matches
from spark_agent_relay.model import CODEX_QUEUE_ACCEPTED, Caller, Delivery, MsgState, Readiness
from spark_agent_relay.monitor import Monitor, observe
from tests.fakes import inbox_policy
from tests.test_service import (CLAUDE, CLAUDE_ID, CLAUDE_2, CODEX, CODEX_ID, CODEX_2, CODEX_3,
                                ServiceCase, claude_session, codex_task)


class Picker(ServiceCase):
    async def test_last_partner_beats_folder_and_hidden_tasks_are_filtered(self):
        p = self.make_pair(codex_id=CODEX_2)
        self.store.end_pair(p.id, 'claude', '')
        self.codex.task_list.extend([codex_task(CODEX_2, cwd='/elsewhere'),
                                     codex_task(CODEX_3, sandbox='restricted'),
                                     codex_task(title='Unconfirmed', held=None)])
        first = await self.call(self.from_claude, 'suggest', query='unrelated')
        self.assertEqual(first, await self.call(self.from_claude, 'suggest', query='unrelated'))
        choices = first.data['choices']
        self.assertEqual([r['id'] for r in choices], [CODEX_2, CODEX_ID])
        self.assertTrue(choices[0]['recommended'])
        self.assertIn('previous partner', first.text)
        self.assertFalse(self.codex.sent)
        self.assertIsNone(self.live_pair())

    async def test_shortlist_omits_busy_id_and_has_a_more_path(self):
        self.make_pair(claude_id=CLAUDE_2)
        self.codex.task_list.extend(codex_task(title=f'Test {i}') for i in range(5))
        result = await self.call(self.from_claude, 'suggest')
        self.assertEqual(len(result.data['choices']), 3)
        self.assertTrue(result.data['more'])
        self.assertIn('paired elsewhere', result.text)
        self.assertNotIn(CODEX_ID, result.text)
        self.assertNotIn('id', result.data['unavailable'][0])

    async def test_continue_revalidates_pair(self):
        result = await self.pair()
        found = await self.call(self.from_claude, 'suggest')
        [item] = found.data['choices']
        self.assertEqual(item['action'], 'continue')
        self.assertIn('--ref ' + result.data['ref'], found.text)
        self.assertEqual(item['ref'], result.data['ref'])
        await self.call(self.from_claude, 'end')
        changed = await self.call(self.from_claude, 'pair', target=item['id'], ref=item['ref'], body='late')
        self.assertNotEqual(changed.exit, 0)
        self.assertIsNone(self.live_pair())

    async def test_claude_side_uses_unicode_and_inbox_policy(self):
        self.assertFalse(matches('翻譯', '123', 'English only'))
        self.assertTrue(matches('翻譯', '123', '文件翻譯'))
        self.discovery.sessions.append(claude_session(CLAUDE_2, title='翻譯'))
        found = await self.call(self.from_codex, 'suggest', query='翻譯')
        self.assertEqual(found.data['choices'][0]['id'], CLAUDE_2)
        self.discovery.policies[CLAUDE_2] = inbox_policy()
        found = await self.call(self.from_codex, 'suggest')
        self.assertNotIn(CLAUDE_2, found.text + json.dumps(found.data))
        self.assertIn('Unavailable · Claude "翻譯"', found.text)
        result = await self.pair(self.from_codex, CLAUDE_2)
        self.assertEqual(result.result, 'inbox_closed')

    async def test_no_unjustified_recommendation_or_automatic_selection(self):
        self.task.on_screen = False
        self.task.cwd = '/other'
        self.task.updated_at = 0
        result = await self.call(self.from_claude, 'suggest', query='unrelated')
        self.assertNotIn('recommended', result.data['choices'][0])
        self.assertIn('Wait for their choice', result.text)
        self.task.sandbox = 'restricted'
        self.assertEqual((await self.call(self.from_claude, 'suggest')).data['choices'], [])
        self.assertEqual((await self.pair()).result, 'sandboxed')
        self.assertFalse(self.store.pairs)


class Binding(ServiceCase):
    async def test_delayed_reply_cannot_cross_pairs_or_close_a_new_pair(self):
        first = await self.pair()
        old = first.data['ref']
        await self.call(self.from_claude, 'end', ref=old)
        self.discovery.sessions.append(claude_session(CLAUDE_2))
        second = await self.pair(self.from_codex, CLAUDE_2, body='new conversation')
        pair = self.live_pair(CODEX_ID)
        for ref in (old, '', pair.short_id, f'{pair.short_id}#999'):
            for op in ('send', 'end'):
                result = await self.call(self.from_codex, op, ref=ref, body='late')
                self.assertEqual(result.result, 'reference')
                self.assertNotIn(second.data['ref'], result.text)
        self.assertEqual(pair.state, 'active')
        self.assertEqual(len(self.messages(pair)), 1)
        self.assertEqual((await self.call(self.from_codex, 'status', ref=old)).result, 'reference')

    async def test_collision_is_redrawn_and_native_reply_is_not_guessed(self):
        first = await self.pair(self.from_codex, CLAUDE_ID)
        previous = self.live_pair()
        await self.call(self.from_codex, 'end', ref=first.data['ref'])
        self.codex.task_list.append(codex_task(CODEX_2))
        caller = Caller(CODEX, CODEX_2, 'other', 234)
        self.idle(CLAUDE)
        ids = [uuid.UUID(previous.id)] + [uuid.uuid4() for _ in range(12)]
        with patch('spark_agent_relay.service.uuid.uuid4', side_effect=ids):
            await self.pair(caller, CLAUDE_ID, req_id='next')
        current = self.live_pair()
        self.assertNotEqual(current.short_id, previous.short_id)
        await self.service.on_native_reply(self.me, 'delayed', 'answer to first partner')
        self.assertEqual(len(self.messages(current)), 1)
        self.assertIn('ambiguous native reply', self.notices(current)[0].body)

    async def test_pre_upgrade_header_only_for_its_own_pair(self):
        p = self.make_pair()
        self.assertFalse(p.requires_seq)
        res = await self.call(self.from_claude, 'send', ref=p.short_id, body='old conversation')
        self.assertEqual(res.result, 'delivered')
        self.assertIn(f'{p.short_id}#1', self.codex.sent[0][2])

    async def test_reply_correlation_and_status(self):
        res = await self.pair()
        await self.call(self.from_codex, 'send', ref=res.data['ref'], body='answer')
        status = await self.call(self.from_claude, 'status')
        self.assertEqual(status.data['message']['replies'], [{'seq': 2, 'state': 'delivered'}])


class Collection(ServiceCase):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        await self.pair(self.from_codex, target=CLAUDE_ID)
        self.codex.status[CODEX_ID] = Readiness.BUSY
        self.assertEqual((await self.send()).result, 'waiting')
        self.codex.status[CODEX_ID] = Readiness.CLOSED
        await self.settle(25)
        self.assertEqual(self.messages(self.live_pair())[-1].detail, 'closed')

    async def test_collect_during_reconnect_and_ack_in_order(self):
        await self.send(body='another message')
        self.codex.readiness_gate = asyncio.Event()
        self.idle(CODEX)
        await self.settle(20)
        first = await self.call(self.from_codex, 'receive')
        self.assertEqual(first.result, 'collected')
        self.codex.readiness_gate.set()
        await self.settle(25)
        self.assertEqual((await self.call(self.from_codex, 'receive', ack=2, ref='stale#2')).exit, 2)
        for seq in (2, 3):
            self.assertEqual((await self.call(self.from_codex, 'receive')).data['seq'], seq)
            self.assertEqual((await self.call(self.from_codex, 'receive', ack=seq)).result, 'acknowledged')
        await self.settle(25)
        self.assertFalse(self.codex.sent)

    async def test_dispatch_wins_the_race(self):
        self.codex.deliver_gate = asyncio.Event()
        self.idle(CODEX)
        await self.settle(20)
        self.assertEqual(self.messages(self.live_pair())[-1].state, MsgState.DISPATCHING)
        self.assertEqual((await self.call(self.from_codex, 'receive')).result, 'empty')
        self.codex.deliver_gate.set()
        await self.settle(25)
        self.assertEqual(len(self.codex.sent), 1)

    async def test_late_uncertainty_sends_one_warning_without_resending(self):
        self.codex.script = [Delivery(MsgState.UNCERTAIN, 'lost receipt')]
        self.idle()
        await self.settle(50)
        self.dispatcher.reconcile()
        await self.settle(25)
        [notice] = self.notices(self.live_pair())
        self.assertEqual(notice.notice_kind, 'uncertain')
        self.assertIn('Do not resend', notice.body)
        self.assertEqual(len(self.codex.sent), 1)


class Observations(ServiceCase):
    def setup_history(self, msg):
        home = self.paths.codex_home
        home.mkdir(parents=True, exist_ok=True)
        with closing(sqlite3.connect(home / 'thread_history_1.sqlite')) as db, db:
            db.executescript("""
                CREATE TABLE thread_items(thread_id,turn_id,item_type,item_json,rollout_ordinal);
                CREATE TABLE thread_turns(thread_id,turn_id,status);
                INSERT INTO thread_items VALUES ('unrelated',1,'userMessage','{}',0);
            """)
            db.execute("INSERT INTO thread_turns VALUES (?,1,'interrupted')", (CODEX_ID,))
            db.execute("INSERT INTO thread_items VALUES (?,1,'userMessage','{}',1)", (CODEX_ID,))
            db.execute("INSERT INTO thread_items VALUES (?,1,'userMessage',?,2)",
                       (CODEX_ID, json.dumps({'clientId': msg.uuid, 'content': 'private'})))

    async def test_nonfirst_item_failure_notifies_once_even_after_restart(self):
        self.codex.script = [Delivery(MsgState.DELIVERED, CODEX_QUEUE_ACCEPTED)]
        await self.pair()
        p = self.live_pair()
        self.setup_history(self.messages(p)[0])
        self.notes.clear()
        await self.service.tick()
        self.service.monitor = Monitor(self.paths, self.store, self.clock, self.service._notify_desktop)
        await self.service.tick()
        self.assertEqual(len(self.notes), 1)
        self.assertIn('interrupted', self.notes[0][1])
        result = await self.call(self.from_claude, 'status')
        self.assertEqual(result.data['message']['turn'], 'interrupted')
        self.assertNotIn('private', repr(result))
        self.assertFalse(self.notices(p))
        self.assertIn('interrupted', self.service.snapshot()['pairs'][0]['attention'])

    async def test_missing_history_unknown_and_confirmed_queue_stall(self):
        self.assertEqual(observe(self.paths.codex_home, CODEX_ID, {'x': 'id'}), {})
        self.codex.script = [Delivery(MsgState.DELIVERED, CODEX_QUEUE_ACCEPTED, info={'queue_id': 'id'})]
        await self.pair()
        self.paths.codex_home.mkdir(parents=True, exist_ok=True)
        with closing(sqlite3.connect(self.paths.codex_home / 'queue_1.sqlite')) as db, db:
            db.execute('CREATE TABLE queued_items(thread_id,id)')
            db.execute("INSERT INTO queued_items VALUES (?, 'id')", (CODEX_ID,))
        self.notes.clear()
        await self.service.tick()
        self.assertFalse(self.notes)
        self.clock.t += 601
        await self.service.tick()
        self.assertIn('queue', self.notes[0][1])

    async def test_waiting_for_input_is_distinct_from_busy(self):
        self.claude.status[CLAUDE_ID] = Readiness.WAITING_INPUT
        await self.pair(self.from_codex, CLAUDE_ID)
        self.notes.clear()
        self.clock.t += 61
        await self.service.tick()
        await self.service.tick()
        self.assertEqual(len(self.notes), 1)
        self.assertIn('waiting', self.notes[0][1])
        self.idle()
        await self.settle()
        await self.service.tick()
        self.assertFalse(self.service.monitor.alerts)
