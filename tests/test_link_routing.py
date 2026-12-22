"""Routing and competing writes, independent of the admission policy."""
import asyncio
import uuid

from spark_session_relay.model import Caller, Delivery, Endpoint, MsgState as S, Pair, Readiness
from tests.fakes import new_message
from tests.test_antigravity import AG, TARGET, App
from tests.test_service import CLAUDE, CODEX, ServiceCase


class LinkRouting(ServiceCase):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.ag = App()
        self.dispatcher.transports[AG] = self.ag
        self.from_ag = Caller(AG, TARGET, 'Testing', 123)
        self.first = self.make_pair()
        self.codex.turn_on_delivery = self.claude.turn_on_delivery = False

    def link(self, side, initiator=AG):
        return self.store.create_pair(Pair(
            id=str(uuid.uuid4()), created_at=self.clock() + 1, initiator=initiator, requires_seq=True,
            antigravity=Endpoint(AG, TARGET, 'Testing', ''), **{side.value: self.first.endpoint(side)}), None)

    def post(self, pair, sender):
        msg = self.store.accept(new_message(pair, sender, pair.id))
        self.dispatcher.submit(msg.id)
        return msg

    async def test_two_number_ones_route_independently(self):
        second = self.link(CODEX)
        self.post(self.first, CLAUDE)
        self.post(second, AG)
        await self.settle(30)
        self.assertEqual(len(self.codex.sent), 2)
        self.assertIsNone(self.store.active_pair_for(self.task.thread_id))
        for pair in (self.first, second):
            ref = pair.short_id + '#1'
            self.assertEqual((await self.call(self.from_codex, 'status', ref=ref)).data['pair'], pair.short_id)
            reply = await self.call(self.from_codex, 'send', ref=ref, body='same response')
            self.assertEqual(reply.exit, 0)
            self.assertEqual(self.messages(pair)[1].about_id, self.messages(pair)[0].id)
        self.assertEqual([len(app.sent) for app in (self.claude, self.ag)], [1, 1])
        for op in ('send', 'end'):
            for ref in ('', 'xxxx#1'):
                r = await self.call(self.from_codex, op, ref=ref, body='wrong')
                self.assertEqual(r.result, 'reference')
        self.assertEqual((await self.call(self.from_codex, 'end', ref=self.first.short_id+'#1')).exit, 0)
        self.assertEqual(second.state, 'active')
        self.assertEqual((await self.call(self.from_codex, 'send', ref=self.first.short_id+'#1',
                                          body='late')).result, 'reference')

    async def test_ambiguous_claude_native_reply_never_guesses(self):
        self.link(CLAUDE)
        await self.service.on_native_reply(self.me, 'one', 'private response')
        await self.settle(30)
        self.assertFalse(self.ag.sent or self.codex.sent)
        [(_, _, notice)] = self.claude.sent
        self.assertIn('ambiguous native reply', notice)
        self.assertNotIn('pair ', notice)
        self.assertNotIn('private response', notice)

    async def test_codex_ack_is_per_link_and_claim_sticks(self):
        second = self.link(CODEX)
        self.codex.status[self.task.thread_id] = Readiness.CLOSED
        oldest = self.post(second, AG)
        self.clock.t += 1
        other = self.post(self.first, CLAUDE)
        await self.settle(30)
        for _ in range(2):
            read = await self.call(self.from_codex, 'receive')
            self.assertEqual(read.data['pair'], second.short_id)
            wrong = await self.call(self.from_codex, 'receive', ack=1, ref=self.first.short_id+'#1')
            self.assertNotEqual(wrong.exit, 0)
        ok = await self.call(self.from_codex, 'receive', ack=1, ref=second.short_id+'#1')
        self.assertEqual(ok.exit, 0)
        self.assertEqual((oldest.state, other.state), (S.DELIVERED, S.QUEUED))
        self.assertEqual((await self.call(self.from_codex, 'receive')).data['pair'], self.first.short_id)

    async def test_two_incoming_codex_writes_do_not_overlap(self):
        await self.competing(CODEX, CLAUDE, self.codex)

    async def test_two_incoming_claude_writes_do_not_overlap(self):
        await self.competing(CLAUDE, CODEX, self.claude)

    async def competing(self, dest, origin, transport):
        second = self.link(dest)
        transport.deliver_gate = asyncio.Event()
        self.post(self.first, origin)
        self.post(second, AG)
        await self.settle(40)
        self.assertEqual(len(transport.sent), 1)
        transport.deliver_gate.set()
        await self.settle(40)
        self.assertEqual(len(transport.sent), 2)

    async def test_ag_collection_barrier_survives_stale_idle_and_uncertainty(self):
        a, b = self.link(CODEX, CODEX), self.link(CLAUDE, CLAUDE)
        self.ag.script[0] = Delivery(S.UNCERTAIN)
        self.post(a, CODEX)
        await self.settle(20)
        waiting = self.post(b, CLAUDE)
        await self.settle(20)
        self.assertEqual(len(self.ag.sent), 1)
        self.assertIs(waiting.state, S.QUEUED)
        self.assertNotEqual((await self.call(self.from_ag, 'receive', ref=b.short_id+'#1')).exit, 0)
        self.assertEqual((await self.call(self.from_ag, 'receive', ref=a.short_id+'#1')).exit, 0)
        await self.settle(20)
        self.assertEqual(len(self.ag.sent), 2)
        self.assertIs(waiting.state, S.DISPATCHED)
