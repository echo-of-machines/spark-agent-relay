"""Claude sessions whose inbox would not accept: pairing, suggest, find and held messages, over the real service."""
import json
from unittest.mock import patch

from spark_agent_relay import texts
from spark_agent_relay.config import EXIT_NOT_DELIVERED, EXIT_OK
from spark_agent_relay.model import Caller, Delivery, MsgState
from spark_agent_relay.service import RelayService
from tests.fakes import claude_session, codex_task, inbox_policy
from tests.test_antigravity import AG, TARGET, App
from tests.test_service import CLAUDE_ID, CODEX, CODEX_2, CODEX_ID, ServiceCase

SECTION = 'Cannot receive relay messages right now (not choices; tell the user why):'
S = MsgState


class InboxCase(ServiceCase):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.ag = App()
        self.dispatcher.transports[AG] = self.ag
        self.service = RelayService(self.paths, self.store, self.dispatcher, self.discovery, self.codex,
                                    clock=self.clock, notifier=lambda title, body: self.notes.append((title, body)))
        self.from_ag = Caller(AG, TARGET, 'Check', 123)
        self.claude.turn_on_delivery = self.codex.turn_on_delivery = False

    def block(self, ident=CLAUDE_ID, policy=None):
        self.discovery.policies[ident] = policy or inbox_policy()

    def add(self, title, policy=None, **kw):
        session = claude_session(title=title, **kw)
        self.discovery.sessions.append(session)
        if policy:
            self.block(session.host_session_id, policy)
        return session.host_session_id

    def assert_nothing_written(self):
        self.assertEqual((self.store.pairs, self.store.messages), ({}, {}))
        self.assertFalse(self.claude.sent + self.codex.sent + self.ag.sent + self.notes)
        self.assertFalse(self.paths.shared_tmp_root.exists())
        self.assertEqual(list(self.paths.journal_dir.glob('*.jsonl')), [])


class PairingTests(InboxCase):
    async def test_a_blocked_target_is_refused_from_both_apps(self):
        self.block()
        for caller in (self.from_codex, self.from_ag):
            with self.subTest(caller.side):
                result = await self.pair(caller, CLAUDE_ID)
                self.assertEqual((result.exit, result.result), (EXIT_NOT_DELIVERED, 'inbox_closed'))
                self.assertEqual(result.text, texts.claude_inbox_closed('Claude login work', inbox_policy()))
        self.assert_nothing_written()

    async def test_a_blocked_caller_cannot_start_a_link_with_either_app(self):
        self.block()
        for target in (CODEX_ID, TARGET):
            with self.subTest(target):
                result = await self.pair(target=target)
                self.assertEqual((result.exit, result.result), (EXIT_NOT_DELIVERED, 'inbox_closed'))
                self.assertEqual(result.text, texts.claude_inbox_closed('', inbox_policy(), 'caller'))
        self.assert_nothing_written()

    async def test_a_blocked_caller_hears_about_itself_before_the_target(self):
        self.block()
        self.task.sandbox = 'restricted'
        self.assertEqual((await self.pair()).result, 'inbox_closed')

    async def test_a_caller_that_cannot_be_checked_is_refused(self):
        def check(result):
            self.assertEqual((result.exit, result.result, result.text),
                             (EXIT_NOT_DELIVERED, 'unreachable', texts.caller_unverified()))
        for name in ('session', 'inbox_policy'):
            for error in (OSError('x'), ValueError('x')):
                with self.subTest(name=name, error=error), patch.object(self.discovery, name, side_effect=error):
                    check(await self.pair())
        self.discovery.sessions.clear()
        check(await self.pair())
        self.assert_nothing_written()

    async def test_the_callers_policy_is_read_after_the_last_wait(self):
        tasks = self.codex.tasks

        async def slow(*args, **kw):
            self.block()                                   # the mode changes while the target is looked up
            return await tasks(*args, **kw)
        with patch.object(self.codex, 'tasks', slow):
            self.assertEqual((await self.pair()).result, 'inbox_closed')
        self.assert_nothing_written()

    async def test_a_blocked_caller_still_uses_an_existing_link(self):
        ref = (await self.pair()).data['ref']
        self.block()
        for result in (await self.call(self.from_claude, 'send', ref=ref, body='more'),
                       await self.call(self.from_claude, 'send', ref=ref, body='a new topic', new=True),
                       await self.pair(body='once more')):
            self.assertEqual(result.exit, EXIT_OK, result.text)
        self.assertEqual(len(self.store.pairs), 1)
        self.assertEqual(len(self.messages(self.live_pair())), 4)

    async def test_a_blocked_claude_partner_can_answer_a_link_it_did_not_start(self):
        ref = (await self.pair(self.from_codex, CLAUDE_ID)).data['ref']
        self.block()
        self.assertEqual((await self.call(self.from_claude, 'send', ref=ref, body=ref)).exit, EXIT_OK)
        # The existing link's target check stays, and says only that nothing was sent.
        again = await self.pair(self.from_codex, CLAUDE_ID, body='again')
        self.assertEqual(again.result, 'inbox_closed')
        self.assertNotIn('No link', again.text)
        self.assertEqual(self.live_pair().state, 'active')

    async def test_a_change_after_listing_is_caught_at_pair(self):
        for op in ('suggest', 'find'):
            self.assertIn(CLAUDE_ID, (await self.call(self.from_codex, op, app='claude')).text)
        self.block()
        self.assertEqual((await self.pair(self.from_codex, CLAUDE_ID)).result, 'inbox_closed')
        self.assert_nothing_written()


class SuggestTests(InboxCase):
    def check_rows(self, result, ids):
        rows = [r for r in result.data['unavailable'] if 'advice' in r]
        for row in rows:
            self.assertEqual(row['action'], 'unavailable')
            self.assertFalse({'id', 'ref', 'recommended'} & set(row))
            self.assertEqual(result.text.count(f'"{row["title"]}"'), 1)
            self.assertEqual(result.text.count(f'"{row["title"]}" · {row["folder"]} · {row["reason"]}'), 1)
            self.assertEqual(result.text.count(row['advice']), 1)
        for ident in ids:
            self.assertNotIn(ident, result.text + json.dumps(result.data))
        return rows

    async def test_mixed_listing_keeps_every_selectable_slot(self):
        blocked = [self.add('login fix', inbox_policy()), self.add('login two', inbox_policy('refuse', 'policy'))]
        for i in range(2):
            self.add(f'Open {i}')
        result = await self.call(self.from_codex, 'suggest', app='claude', query='login')
        self.assertEqual([c['title'] for c in result.data['choices']][0], 'Claude login work')
        self.assertEqual(len(result.data['choices']), 3)
        self.assertEqual(result.data['more_blocked'], 0)
        rows = self.check_rows(result, blocked)
        self.assertCountEqual([r['reason'] for r in rows],
                              [texts.inbox_reason(inbox_policy()), 'set to refuse relay messages by managed policy'])
        step = result.text.rsplit('NEXT: ', 1)[1]
        self.assertTrue(step.startswith(texts.BLOCKED_NEXT))
        self.assertIn('Wait for their choice', step)

    async def test_all_blocked_with_no_score_are_capped_and_counted(self):
        self.discovery.sessions.clear()
        ids = [self.add(f'Zebra {i}', inbox_policy(), cwd='/elsewhere') for i in range(5)]
        result = await self.call(self.from_codex, 'suggest', app='claude', query='unrelated')
        self.assertEqual(result.data['choices'], [])
        self.assertEqual(len(self.check_rows(result, ids)), 3)
        self.assertEqual(result.data['more_blocked'], 2)
        self.assertIn('2 more Claude sessions also cannot receive', result.text)
        self.assertTrue(result.text.endswith('NEXT: ' + texts.BLOCKED_NEXT))

    async def test_blocked_sessions_show_when_another_app_has_choices(self):
        self.block()
        self.me.cwd = '/elsewhere'
        result = await self.call(self.from_ag, 'suggest', query='unrelated')
        self.assertEqual([c['app'] for c in result.data['choices']], ['codex'])
        self.assertEqual(len(self.check_rows(result, [CLAUDE_ID])), 1)

    async def test_a_partner_that_lost_eligibility_is_listed_once_with_the_reason(self):
        for first_reply in (False, True):
            with self.subTest(first_reply=first_reply):
                if first_reply:
                    ref = f'{self.live_pair().short_id}#1'
                    await self.call(self.from_claude, 'send', ref=ref, body='answer')
                else:
                    await self.pair(self.from_codex, CLAUDE_ID)
                self.block()
                result = await self.call(self.from_codex, 'suggest', app='claude')
                self.assertEqual(result.data['choices'], [])
                [row] = self.check_rows(result, [CLAUDE_ID])
                self.assertEqual(row['reason'], texts.inbox_reason(inbox_policy()))
                self.assertEqual(result.data['unavailable'], [row])

    async def test_a_blocked_caller_is_told_first(self):
        await self.pair()
        self.codex.task_list.append(codex_task(CODEX_2, title='Other'))
        self.block()
        for op in ('suggest', 'find'):
            with self.subTest(op):
                result = await self.call(self.from_claude, op)
                lines = result.text.splitlines()
                self.assertTrue(lines[0].startswith('This Claude session cannot start a new link right now · may hold replies'))
                self.assertIn('start the link from a Claude session that asks for permission', lines[1])
                self.assertEqual(lines[-1], 'NEXT: ' + texts.CALLER_NEXT)
                self.assertEqual(result.text.count('settings.json'), 1)
                self.assertIn(CODEX_ID, result.text)
        data = (await self.call(self.from_claude, 'suggest')).data
        self.assertEqual(data['caller_blocked'], {'reason': texts.inbox_reason(inbox_policy(), 'caller'),
                                                  'advice': texts.inbox_advice(inbox_policy(), 'caller')})
        self.assertIn('ref', next(c for c in data['choices'] if c['app'] == 'codex' and c['action'] == 'continue'))

    async def test_no_caller_warning_when_it_is_eligible_not_claude_or_unreadable(self):
        self.assertNotIn('caller_blocked', (await self.call(self.from_claude, 'suggest')).data)
        self.block()
        self.assertNotIn('caller_blocked', (await self.call(self.from_codex, 'suggest')).data)
        with patch.object(self.discovery, 'inbox_policy', side_effect=OSError('x')):
            for op in ('suggest', 'find'):
                result = await self.call(self.from_claude, op)
                self.assertEqual(result.exit, EXIT_OK)
                self.assertNotIn('cannot start', result.text)


class FindTests(InboxCase):
    async def test_blocked_rows_have_their_own_section_and_no_id(self):
        ids = [self.add('Docs', inbox_policy(), cwd='/home/demo/docs'), self.add('Notes', inbox_policy())]
        result = await self.call(self.from_codex, 'find', app='claude')
        self.assertEqual(result.data, {'reachable': 1, 'closed': 0, 'blocked': 2})
        reason = texts.inbox_reason(inbox_policy())
        self.assertEqual(result.text.splitlines()[:-1], [
            'Claude sessions you can reach (1):',
            f'1. "Claude login work" · id {CLAUDE_ID} · folder ~/work/app · not paired',
            SECTION, f'- "Docs" · folder ~/docs · {reason}', f'- "Notes" · folder ~/work/app · {reason}',
            texts.inbox_advice(inbox_policy())])
        for ident in ids:
            self.assertNotIn(ident, result.text)
        step = result.text.rsplit('NEXT: ', 1)[1]
        self.assertTrue(step.startswith(texts.BLOCKED_NEXT))
        self.assertIn('if the user named one in this request', step)

    async def test_a_query_matching_only_a_blocked_session_offers_nothing_else(self):
        ident = self.add('Payroll', inbox_policy('hold', 'user'))
        for caller in (self.from_codex, self.from_ag):
            for query in ('payroll', ident):
                with self.subTest(caller=caller.side, query=query):
                    result = await self.call(caller, 'find', query=query)
                    self.assertEqual(result.data, {'reachable': 0, 'closed': 0, 'blocked': 1})
                    self.assertEqual(result.text.splitlines(), [
                        SECTION, '- "Payroll" · folder ~/work/app · set to hold relay messages by user settings',
                        texts.inbox_advice(inbox_policy('hold', 'user')), 'NEXT: ' + texts.BLOCKED_NEXT])

    async def test_every_session_blocked(self):
        self.block()
        result = await self.call(self.from_codex, 'find', app='claude')
        self.assertEqual(result.data['reachable'], 0)
        self.assertTrue(result.text.startswith('No Claude session is reachable right now.\n' + SECTION))
        self.assertTrue(result.text.endswith('NEXT: ' + texts.BLOCKED_NEXT))

    async def test_the_next_line_covers_blocked_rows_beside_another_apps_rows(self):
        self.block()
        result = await self.call(self.from_ag, 'find')
        self.assertEqual(result.data, {'reachable': 1, 'closed': 0, 'blocked': 1})
        self.assertEqual(result.text.count('NEXT: '), 1)
        self.assertIn('NEXT: ' + texts.BLOCKED_NEXT, result.text)
        self.assertNotIn(CLAUDE_ID, result.text)


class HeldTests(InboxCase):
    async def held_reply(self):
        """Codex's reply (#2) on a link Claude started is held."""
        ref = (await self.pair()).data['ref']
        self.claude.script = [Delivery(S.HELD, "Claude's inbox is holding it for approval")]
        result = await self.call(self.from_codex, 'send', ref=ref, body='answer')
        self.assertEqual((result.exit, result.result), (EXIT_NOT_DELIVERED, 'held'))
        self.assertIn(texts.held(2), result.text)
        return self.messages(self.live_pair())[1]

    async def test_a_held_reply_is_shown_as_awaiting_approval_then_delivered(self):
        msg = await self.held_reply()
        pair = self.live_pair()
        await self.service.monitor.check(pair)
        self.assertEqual(self.service.monitor.alerts[pair.id],
                         'Claude inbox approval pending. Check the Claude session. Do not resend.')
        self.claude.receipt(msg.id, S.DELIVERED)
        await self.settle()
        self.assertIs(msg.state, S.DELIVERED)
        self.assertEqual((self.claude.sent_ids(), pair.state, self.notices(pair)), ([msg.id], 'active', []))

    async def test_a_held_reply_that_expires_keeps_the_link_and_is_not_sent_again(self):
        msg = await self.held_reply()
        pair = self.live_pair()
        self.claude.receipt(msg.id, S.EXPIRED)
        await self.settle()
        self.assertIs(msg.state, S.EXPIRED)
        self.assertEqual((self.claude.sent_ids(), pair.state), ([msg.id], 'active'))
        [notice] = self.notices(pair)
        self.assertEqual((notice.notice_kind, notice.recipient), ('not_delivered', CODEX))
