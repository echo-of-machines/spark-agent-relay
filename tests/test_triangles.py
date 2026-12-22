"""Admission, real service and persisted state for two and three direct links."""
import asyncio
import itertools
import json
import unittest
import uuid

from spark_session_relay import rules
from spark_session_relay.dispatch import Dispatcher
from spark_session_relay.model import Caller, Endpoint, MsgState, Pair, Readiness, Side
from spark_session_relay.service import RelayService
from spark_session_relay.store import Store, StoreCorrupt
from tests.fakes import claude_session, new_pair
from tests.test_antigravity import AG, TARGET, App
from tests.test_service import CLAUDE, CLAUDE_2, CLAUDE_ID, CODEX, CODEX_ID, ServiceCase


class Admission(unittest.TestCase):
    def test_six_endpoints(self):
        endpoints = [Endpoint(side, prefix + str(i), '', '') for side, prefix in
                     ((AG, 'ag:'), (CLAUDE, 'local_'), (CODEX, 'codex')) for i in range(2)]
        edges = [(a, b) for a, b in itertools.combinations(endpoints, 2) if a.side != b.side]
        pairs = [Pair(str(uuid.uuid4()), 1, a.side, **{a.side.value: a, b.side.value: b}) for a, b in edges]

        # Independent oracle: walk from each vertex and count reachable sessions per app.
        def valid(indices):
            for start in endpoints:
                seen, todo = {}, [start]
                while todo:
                    item = todo.pop()
                    if item.side in seen:
                        if seen[item.side] != item:
                            return False
                        continue
                    seen[item.side] = item
                    for i in indices:
                        a, b = edges[i]
                        if a == item or b == item:
                            todo.append(b if a == item else a)
            return True

        graphs = adds = drops = 0
        for mask in range(1 << len(edges)):
            ids = {i for i in range(len(edges)) if mask >> i & 1}
            graph = [pairs[i] for i in ids]
            if not valid(ids):
                with self.assertRaises(ValueError):
                    rules.Teams(graph)
                continue
            teams = rules.Teams(graph)
            graphs += 1
            for i, (a, b) in enumerate(edges):
                if i in ids:
                    smaller = rules.Teams([pairs[j] for j in ids - {i}])
                    self.assertNotIn((a.id, b.id), smaller.direct)
                    self.assertIn(smaller.check_pair(a.side, a.id, b.id, 2), ('new', 'teammate'))
                    drops += 1
                else:
                    adds += 1
                for x, y in ((a, b), (b, a)):
                    if valid(ids | {i}):
                        action = teams.check_pair(x.side, x.id, y.id, 2)
                        self.assertEqual(action == 'existing', i in ids)
                    else:
                        with self.assertRaises(rules.RuleError):
                            teams.check_pair(x.side, x.id, y.id, 2)
        self.assertEqual((graphs, adds, drops), (243, 2148, 768))


class Triangle(ServiceCase):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.ag = App()
        self.dispatcher.transports[AG] = self.ag
        self.from_ag = Caller(AG, TARGET, 'Check', 123)
        self.claude.turn_on_delivery = self.codex.turn_on_delivery = False
        self.setup_service()

    def setup_service(self):
        self.service = RelayService(self.paths, self.store, self.dispatcher, self.discovery, self.codex,
                                    clock=self.clock, notifier=lambda title, body: self.notes.append((title, body)))

    async def run_op(self, caller, op, **args):
        result = await self.service.handle(caller, op, args, str(uuid.uuid4()))
        self.assertEqual(result.exit, 0, result.text)
        return result

    async def star(self):
        left = await self.run_op(self.from_codex, 'pair', target=CLAUDE_ID, body='alpha-secret', more=True)
        self.assertIn('other authorized send', left.text)
        right = await self.run_op(self.from_codex, 'pair', target=TARGET, body='beta-secret')
        return left.data['ref'], right.data['ref']

    async def complete(self):
        left, right = await self.star()
        await self.run_op(self.from_ag, 'receive', ref=right)
        self.discovery.sessions.append(claude_session(CLAUDE_2, title='Check', cwd='/work'))
        rank = await self.run_op(self.from_ag, 'suggest', app='claude')
        [row] = rank.data['choices']
        self.assertEqual((row['id'], row['action'], row['recommended']), (CLAUDE_ID, 'pair', True))
        self.assertIn('team', row['reasons'][0])
        search = await self.run_op(self.from_ag, 'find', app='claude')
        self.assertIn('teammate', search.text)
        self.assertIn('unavailable', search.text)
        other = await self.run_op(self.from_ag, 'pair', target=CLAUDE_ID, body='gamma-secret')
        return left, right, other.data['ref']

    async def test_all_six_directions_then_disconnect_and_replay(self):
        left, right, other = await self.complete()
        for caller in (self.from_claude, self.from_ag, self.from_codex):
            for op in ('status', 'whoami'):
                rows = (await self.run_op(caller, op)).data['links']
                self.assertCountEqual([r['app'] for r in rows], [s.value for s in Side if s != caller.side])
                self.assertTrue(all(r['outstanding'][0]['seq'] == 1 for r in rows))
        snapshot = self.service.snapshot()
        self.assertEqual([row['team'] for row in snapshot['pairs']], [1, 1, 1])
        for secret in ('-secret', CLAUDE_ID, TARGET, CODEX_ID):
            self.assertNotIn(secret, json.dumps(snapshot))
        for caller, ref in ((self.from_claude, left), (self.from_ag, right), (self.from_claude, other)):
            await self.run_op(caller, 'send', ref=ref, body='answer to ' + ref)
        self.assertEqual([r[2].splitlines()[-1] for r in self.codex.sent],
                         ['answer to ' + left, 'answer to ' + right])
        self.assertEqual(len(self.claude.sent), 2)
        self.assertEqual(len(self.ag.sent), 2)
        last = await self.run_op(self.from_ag, 'receive', ref=other[:4] + '#2')
        self.assertIn('answer to ' + other, last.data['message'])
        reopen = Store(self.paths)
        reopen.open()
        self.assertEqual(len(reopen.teams().direct), 6)
        for pair in reopen.pairs.values():
            self.assertFalse(reopen.outstanding(pair))
            a, b = reopen.messages_for(pair.id)
            self.assertTrue(a.expects_reply)
            self.assertEqual(b.about_id, a.id)
            log = reopen.journal_path(pair.id).read_text()
            self.assertNotIn('-secret', log)
            self.assertEqual('team_link_created' in log, pair.short_id != left[:4])
        await self.run_op(self.from_codex, 'end', ref=left)
        reopen.open()
        self.assertEqual(len(reopen.teams().direct), 4)
        await self.run_op(self.from_codex, 'send', ref=right, new=True, body='follow up')
        await self.run_op(self.from_ag, 'end', ref=other)
        self.assertEqual(len(self.store.active_pairs_for(TARGET)), 1)

    async def test_new_question_is_not_an_answer_and_alert_is_cleared_by_reply(self):
        left, right = await self.star()
        await self.run_op(self.from_ag, 'receive', ref=right)
        await self.run_op(self.from_ag, 'send', ref=right, body='unrelated', new=True)
        await self.run_op(self.from_claude, 'send', ref=left, body='review')
        status = (await self.run_op(self.from_codex, 'status')).data['links']
        self.assertEqual({row['app']: len(row['outstanding']) for row in status}, {'claude': 0, 'antigravity': 2})
        self.clock.t += 601
        pair = self.store.teams().direct[CODEX_ID, TARGET]
        await self.service.monitor.check(pair)
        self.assertIn(right, self.service.monitor.alerts[pair.id])
        await self.run_op(self.from_ag, 'send', ref=right, body='actual answer')
        await self.run_op(self.from_codex, 'send', ref=right[:4]+'#2', body='other answer')
        await self.run_op(self.from_ag, 'receive', ref=right[:4]+'#4')
        await self.service.monitor.check(pair)
        self.assertNotIn(pair.id, self.service.monitor.alerts)
        self.assertFalse(self.store.outstanding(pair))

    async def test_delete_middle_releases_both_peers_and_preserves_third(self):
        await self.complete()
        self.codex.gone.add(CODEX_ID)
        await self.service.tick()
        await self.service.tick()
        self.assertFalse(self.store.active_pairs_for(CODEX_ID))
        self.assertEqual(len(self.store.teams().direct), 2)
        self.assertCountEqual([m.recipient for m in self.store.messages.values() if m.kind == 'notice'],
                              [CLAUDE, AG])

    async def test_concurrent_individually_valid_links_cannot_merge_two_claudes(self):
        await self.run_op(self.from_codex, 'pair', target=TARGET, body='first')
        self.discovery.sessions.append(claude_session(CLAUDE_2, title='Other', cwd='/work'))
        results = await asyncio.gather(
            self.service.handle(self.from_codex, 'pair', dict(target=CLAUDE_ID, body='A'), str(uuid.uuid4())),
            self.service.handle(self.from_ag, 'pair', dict(target=CLAUDE_2, body='B'), str(uuid.uuid4())))
        self.assertCountEqual([r.result for r in results], ['delivered', 'busy_elsewhere'])
        self.assertEqual(len(self.claude.sent), 1)
        self.assertEqual(len(self.store.teams().direct), 4)

    async def test_restart_keeps_delivered_link_and_reports_lost_first_message_once(self):
        self.ag.status[TARGET] = Readiness.BUSY
        left, right = await self.star()
        await self.dispatcher.stop()
        self.store = Store(self.paths, clock=self.clock)
        self.store.open()
        self.dispatcher = Dispatcher(self.store, {CLAUDE: self.claude, CODEX: self.codex, AG: self.ag},
                                     sleep=self.clock.sleep, paused=self.paths.pause_flag.exists)
        self.setup_service()
        self.dispatcher.recover()
        await self.settle(30)
        [live] = self.store.active_pairs_for(CODEX_ID)
        self.assertEqual(live.short_id, left[:4])
        self.assertEqual(self.messages(live)[0].state, MsgState.DELIVERED)
        self.assertFalse(self.ag.sent)
        self.assertEqual(len(self.codex.sent), 1)
        self.assertIn(right[:4], self.codex.sent[0][2])

    async def test_codex_filter_cannot_steal_or_fall_back_from_a_different_claim(self):
        left, right = await self.star()
        await self.run_op(self.from_ag, 'receive', ref=right)
        self.codex.status[CODEX_ID] = Readiness.CLOSED
        await self.run_op(self.from_claude, 'send', ref=left, body='for left only')
        await self.run_op(self.from_ag, 'send', ref=right, body='for right only')
        read = await self.run_op(self.from_codex, 'receive', ref=right)
        self.assertIn('for right only', read.text)
        for ref in (left, 'xxxx#1'):
            error = await self.call(self.from_codex, 'receive', ref=ref)
            self.assertNotEqual(error.exit, 0)
            self.assertNotIn('for left only', error.text)
        self.assertEqual((await self.run_op(self.from_codex, 'receive')).data, read.data)
        await self.run_op(self.from_codex, 'receive', ack=2, ref=right[:4]+'#2')
        self.assertIn('for left only', (await self.run_op(self.from_codex, 'receive')).text)

    async def test_invalid_combination_is_refused_on_create_and_reopen(self):
        await self.star()
        invalid = new_pair(claude_id=CLAUDE_2, codex_id=CODEX_ID)
        with self.assertRaises(ValueError):
            self.store.create_pair(invalid, None)
        self.assertFalse(self.store.journal_path(invalid.id).exists())
        # Simulate restoring an unrelated journal from a separate machine.
        invalid.codex.id = 'another'
        self.store.create_pair(invalid, None)
        path = self.store.journal_path(invalid.id)
        content = json.loads(path.read_text())
        content['pair']['codex']['id'] = CODEX_ID
        path.write_text(json.dumps(content) + '\n')
        with self.assertRaisesRegex(StoreCorrupt, 'invalid active links'):
            Store(self.paths).open()

    async def test_restart_before_first_message_releases_the_unused_slot(self):
        await self.run_op(self.from_codex, 'pair', target=CLAUDE_ID, body='keep')
        self.service._create(self.from_codex, Endpoint(AG, TARGET, 'Check', ''), None)
        self.assertEqual(len(self.store.active_pairs_for(CODEX_ID)), 2)
        self.dispatcher.recover()
        self.assertEqual(len(self.store.active_pairs_for(CODEX_ID)), 1)
        self.assertFalse(self.store.active_pairs_for(TARGET))

    async def test_status_keeps_identity_and_open_request_after_second_link_ends(self):
        left, right, other = await self.complete()
        await self.run_op(self.from_ag, 'end', ref=other)
        result = await self.run_op(self.from_claude, 'status')
        self.assertIn('You are Claude session "Claude login work".', result.text)
        self.assertIn('Awaiting Claude reply to #1.', result.text)
        self.assertEqual(result.data['pair'], left[:4])
        self.assertEqual(result.data['outstanding'][0]['seq'], 1)
        await self.run_op(self.from_claude, 'send', ref=left, body='done')
        self.assertNotIn('Awaiting', (await self.run_op(self.from_claude, 'status')).text)

    async def test_ended_reference_explains_only_a_valid_header(self):
        left, right, other = await self.complete()
        await self.run_op(self.from_ag, 'end', ref=other, reason='untrusted reason')
        for op in ('send', 'status', 'end'):
            result = await self.call(self.from_claude, op, ref=other, body='stale')
            self.assertEqual((result.exit, result.result), (2, 'reference'))
            self.assertIn('ended by your partner', result.text)
            self.assertNotIn('untrusted reason', result.text)
            self.assertNotIn(left[:4], result.text)
        own = await self.call(self.from_ag, 'status', ref=other)
        self.assertIn('ended by you', own.text)
        for caller, ref in ((self.from_codex, other), (self.from_claude, other[:4]+'#999')):
            refused = await self.call(caller, 'status', ref=ref)
            self.assertIn('Missing or stale', refused.text)
        self.assertEqual(len(self.store.active_pairs_for(CODEX_ID)), 2)

    async def test_unpaired_candidate_blocked_by_team_has_accurate_reason(self):
        await self.star()
        self.discovery.sessions.append(claude_session(CLAUDE_2, title='Other review', cwd='/work'))
        result = await self.run_op(self.from_ag, 'suggest', app='claude', query='review')
        [blocked] = result.data['unavailable']
        self.assertIn('same app', blocked['reason'])
        self.assertNotIn('paired elsewhere', blocked['reason'])
