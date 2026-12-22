"""Tests for spark_session_relay.dispatch: in-memory queues, the fail-open idle wait, outcomes, late receipts,
notices, the first-message rule and restart recovery.

Everything runs on a FakeClock (sleep moves virtual time on and yields once) with scripted
FakeTransports, so nothing really waits and nothing touches a socket. A restart is simulated
with a new Store and Dispatcher on the same journal files.
"""
import asyncio
import errno
import tempfile
import unittest
from unittest import mock

import spark_session_relay.store as store_module
from spark_session_relay import envelope
from spark_session_relay.config import CLAUDE_POLL_S, CODEX_POLL_MAX_S, CODEX_POLL_MIN_S, READINESS_TIMEOUT_S
from spark_session_relay.dispatch import PAIR_ENDED, PAUSED, RESTARTED, RESTARTED_MID_WRITE, SEND_ERROR, Dispatcher
from spark_session_relay.model import Delivery, MsgState, Readiness, Side
from spark_session_relay.store import Store, read_events
from spark_session_relay.transports import journal_target
from tests.fakes import FakeClock, FakeTransport, new_message, new_pair, test_paths

CLAUDE, CODEX = Side.CLAUDE, Side.CODEX
IDLE, BUSY, CLOSED, UNKNOWN = Readiness.IDLE, Readiness.BUSY, Readiness.CLOSED, Readiness.UNKNOWN
S = MsgState


class DispatchCase(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.paths = test_paths(self._tmp.name)
        self.clock = FakeClock()
        self.claude, self.codex = FakeTransport(CLAUDE), FakeTransport(CODEX)
        self.claude.turn_on_delivery = self.codex.turn_on_delivery = True
        self.changes = 0
        self.first_failed = []
        self.dispatchers = []
        self.store = self.open_store()
        self.pair = self.store.create_pair(new_pair(), None)
        self.d = self.new_dispatcher(self.store)

    async def asyncTearDown(self):
        for dispatcher in self.dispatchers:
            await dispatcher.stop()
        self._tmp.cleanup()

    # -- helpers ---------------------------------------------------------------------------------
    def open_store(self):
        store = Store(self.paths, clock=self.clock)
        store.open()
        return store

    def new_dispatcher(self, store, **kw):
        dispatcher = Dispatcher(store, {CLAUDE: self.claude, CODEX: self.codex}, sleep=self.clock.sleep,
                                notify=self.count_change, **kw)
        dispatcher.on_first_failed = self.first_failed.append
        self.dispatchers.append(dispatcher)
        return dispatcher

    async def restart(self):
        """Stop the running dispatcher, then rebuild Store + Dispatcher from the journal and recover."""
        await self.d.stop()
        store = self.open_store()
        self.d = self.new_dispatcher(store)
        self.d.recover()
        return store

    def count_change(self):
        self.changes += 1

    def accept(self, sender=CLAUDE, body=None, pair=None, store=None):
        pair = pair or self.pair
        msg = new_message(pair, sender) if body is None else new_message(pair, sender, body)
        return (store or self.store).accept(msg)

    def send(self, sender=CLAUDE, body=None, pair=None, reported=False):
        msg = self.accept(sender, body, pair)
        if reported:
            self.store.mark_reported(msg.id)
        self.d.submit(msg.id)
        return msg

    async def delivered(self, sender=CLAUDE, pair=None):
        """A message delivered, and the recipient idle again (its turn ended)."""
        msg = self.send(sender, pair=pair)
        await self.until(lambda: msg.state is S.DELIVERED, 'delivery')
        self.set_status((pair or self.pair).other(sender), IDLE, pair)
        return msg

    def set_status(self, side, readiness, pair=None):
        transport = self.claude if side is CLAUDE else self.codex
        transport.status[(pair or self.pair).endpoint(side).id] = readiness

    async def until(self, condition, what='the condition', rounds=50000):
        for _ in range(rounds):
            if condition():
                return
            await asyncio.sleep(0)
        self.fail(f'{what} never happened')

    async def run_for(self, rounds=300):
        for _ in range(rounds):
            await asyncio.sleep(0)

    def notices(self, kind=None, to=None, store=None):
        store = store or self.store
        return [m for m in store.messages_for(self.pair.id) if m.kind == 'notice'
                and (kind is None or m.notice_kind == kind) and (to is None or m.recipient is to)]

    def journal_states(self, msg, store=None):
        store = store or self.store
        return [(e['state'], e['detail']) for e in read_events(store.journal_path(msg.pair_id))
                if e['ev'] == 'msg_state' and e['id'] == msg.id]

    def agent_sends(self, transport, store=None):
        store = store or self.store
        return [i for i in transport.sent_ids() if store.messages[i].kind == 'message']


class OrderingTests(DispatchCase):
    async def test_delivers_the_title_line_and_the_text_exactly_to_an_idle_recipient(self):
        body = 'Please look at the login bug in auth.py.\n\n  Keep this indentation and «these» characters.'
        msg = self.send(CLAUDE, body)
        await self.until(lambda: msg.state is S.DELIVERED, 'delivery')
        [(endpoint, msg_id, text)] = self.codex.sent
        self.assertEqual((endpoint, msg_id), (self.pair.codex.id, msg.id))
        self.assertEqual(text, envelope.title(CLAUDE, 'Claude task', self.pair, msg.created_at, msg.seq) + '\n' + body)
        self.assertEqual(text, envelope.message_text(self.pair, msg, 'Claude task'))
        self.assertEqual(self.journal_states(msg), [('dispatching', ''), ('delivered', '')])
        self.assertEqual(self.claude.sent, [])

    async def test_strict_seq_order_within_a_direction(self):
        self.codex.turn_on_delivery = False
        self.set_status(CODEX, BUSY)
        msgs = [self.send(CLAUDE, f'Message number {i}.') for i in range(3)]
        await self.until(lambda: all(m.state is S.QUEUED for m in msgs), 'all queued')
        await self.run_for()
        self.assertEqual(self.codex.sent, [])
        self.set_status(CODEX, IDLE)
        await self.until(lambda: all(m.state is S.DELIVERED for m in msgs), 'all delivered')
        self.assertEqual(self.agent_sends(self.codex), [m.id for m in msgs])

    async def test_a_message_behind_a_queued_one_is_queued_at_once(self):
        self.set_status(CODEX, BUSY)
        first = self.send(CLAUDE)
        await self.until(lambda: first.state is S.QUEUED, 'first queued')
        second = self.send(CLAUDE)
        self.assertIs(second.state, S.QUEUED)
        self.assertEqual(self.journal_states(second), [('queued', 'busy')])

    async def test_a_requeued_head_keeps_its_place(self):
        self.codex.turn_on_delivery = False
        self.codex.deliver_gate = asyncio.Event()
        self.codex.script = [Delivery(S.FAILED, 'the task became busy; nothing was sent', requeue=True)]
        older = self.send(CLAUDE)
        await self.until(lambda: older.state is S.DISPATCHING, 'write of the older message')
        newer = self.send(CLAUDE)
        self.codex.deliver_gate.set()
        await self.until(lambda: older.state is S.DELIVERED and newer.state is S.DELIVERED, 'both delivered')
        self.assertEqual(self.agent_sends(self.codex), [older.id, older.id, newer.id])

    async def test_a_busy_direction_never_delays_the_other(self):
        self.set_status(CODEX, BUSY)
        to_codex = self.send(CLAUDE)
        to_claude = self.send(CODEX)
        await self.until(lambda: to_claude.state is S.DELIVERED, 'delivery to Claude')
        self.assertIs(to_codex.state, S.QUEUED)
        self.assertEqual(self.codex.sent, [])

    async def test_a_slow_write_never_delays_the_other_direction(self):
        self.codex.deliver_gate = asyncio.Event()
        to_codex = self.send(CLAUDE)
        await self.until(lambda: to_codex.state is S.DISPATCHING, 'write to Codex started')
        to_claude = self.send(CODEX)
        await self.until(lambda: to_claude.state is S.DELIVERED, 'delivery to Claude')
        self.assertIs(to_codex.state, S.DISPATCHING)
        self.codex.deliver_gate.set()
        await self.until(lambda: to_codex.state is S.DELIVERED, 'delivery to Codex')

    async def test_submitting_twice_delivers_once(self):
        msg = self.send(CLAUDE)
        self.d.submit(msg.id)
        await self.until(lambda: msg.state is S.DELIVERED, 'delivery')
        self.d.submit(msg.id)
        await self.run_for()
        self.assertEqual(self.agent_sends(self.codex), [msg.id])


class IdleWaitTests(DispatchCase):
    async def test_busy_and_closed_wait_and_are_journaled_queued_once(self):
        msgs = {}
        for readiness in (BUSY, CLOSED):
            pair = self.store.create_pair(new_pair(claude_id=f'local_{readiness.value}',
                                                   codex_id=f'thread-{readiness.value}'), None)
            self.set_status(CODEX, readiness, pair)
            msgs[readiness] = self.send(CLAUDE, pair=pair)
        await self.until(lambda: len(self.codex.readiness_calls) >= 20, 'twenty readiness checks')
        for readiness, msg in msgs.items():
            self.assertIs(msg.state, S.QUEUED)
            self.assertEqual(self.journal_states(msg), [('queued', readiness.value)])
        self.assertEqual(self.codex.sent, [])

    async def test_unknown_readiness_delivers_anyway(self):
        self.set_status(CODEX, UNKNOWN)
        msg = self.send(CLAUDE)
        await self.until(lambda: msg.state is S.DELIVERED, 'delivered (fail-open)')
        self.assertEqual(self.journal_states(msg), [('dispatching', ''), ('delivered', '')])

    async def test_a_readiness_error_delivers_anyway_and_logs_no_details(self):
        self.set_status(CODEX, OSError('ipc broke at /secret/path'))
        with self.assertLogs('spark_session_relay.dispatch', 'INFO') as logs:
            msg = self.send(CLAUDE)
            await self.until(lambda: msg.state is S.DELIVERED, 'delivered (fail-open)')
        self.assertIn('(OSError)', logs.output[0])
        self.assertNotIn('/secret/path', '\n'.join(logs.output))

    async def test_a_hung_readiness_check_delivers_anyway_after_the_bound(self):
        self.assertEqual(self.d.readiness_timeout, READINESS_TIMEOUT_S)
        self.d.readiness_timeout = 0.05
        self.codex.readiness_gate = asyncio.Event()           # never set: Codex stops answering
        msg = self.send(CLAUDE)
        for _ in range(300):                                  # asyncio.wait_for runs on the loop's real clock
            if msg.state is S.DELIVERED:
                break
            await asyncio.sleep(0.01)
        self.assertIs(msg.state, S.DELIVERED)
        self.codex.readiness_gate.set()

    async def test_a_closed_partner_keeps_the_message_until_it_reopens(self):
        self.set_status(CODEX, CLOSED)
        msg = self.send(CLAUDE, reported=True)
        start = self.clock.t
        await self.until(lambda: self.clock.t - start > 48 * 3600, 'two days of polling')
        self.assertIs(msg.state, S.QUEUED)
        self.assertEqual(self.notices(), [])                  # no time-based notices or endings
        self.set_status(CODEX, IDLE)
        await self.until(lambda: msg.state is S.DELIVERED, 'delivered once reopened')

    async def test_codex_polling_backs_off_to_the_maximum(self):
        self.set_status(CODEX, BUSY)
        self.send(CLAUDE)
        await self.until(lambda: len(self.codex.readiness_calls) >= 7, 'seven checks')
        self.assertEqual(self.clock.slept[:6], [CODEX_POLL_MIN_S, 10.0, 20.0, CODEX_POLL_MAX_S,
                                                CODEX_POLL_MAX_S, CODEX_POLL_MAX_S])

    async def test_claude_is_polled_every_second(self):
        self.set_status(CLAUDE, BUSY)
        self.send(CODEX)
        await self.until(lambda: len(self.claude.readiness_calls) >= 5, 'five checks')
        self.assertEqual(self.clock.slept[:4], [CLAUDE_POLL_S] * 4)

    async def test_requeue_goes_back_to_waiting_then_retries(self):
        self.codex.script = [Delivery(S.FAILED, 'the task became busy; nothing was sent', requeue=True)]
        msg = self.send(CLAUDE)
        await self.until(lambda: msg.state is S.DELIVERED, 'delivery')
        self.assertEqual(self.journal_states(msg), [('dispatching', ''),
                                                    ('queued', 'the task became busy; nothing was sent'),
                                                    ('dispatching', ''), ('delivered', '')])
        self.assertEqual(self.agent_sends(self.codex), [msg.id, msg.id])
        self.assertEqual(self.clock.slept[0], CODEX_POLL_MIN_S)     # waited before the second try


class PauseTests(DispatchCase):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.paused = True
        await self.d.stop()
        self.d = self.new_dispatcher(self.store, paused=lambda: self.paused)

    async def test_nothing_is_written_or_checked_while_paused(self):
        msg = self.send(CLAUDE)
        await self.until(lambda: msg.state is S.QUEUED, 'queued')
        await self.run_for()
        self.assertEqual(self.journal_states(msg), [('queued', PAUSED)])
        self.assertEqual((self.codex.sent, self.codex.readiness_calls), ([], []))
        self.paused = False
        await self.until(lambda: msg.state is S.DELIVERED, 'delivered after resume')

    async def test_a_pause_during_the_idle_check_holds_the_write(self):
        self.paused = False
        self.codex.readiness_gate = asyncio.Event()
        msg = self.send(CLAUDE)
        await self.until(lambda: self.codex.readiness_calls, 'idle check started')
        self.paused = True
        self.codex.readiness_gate.set()
        await self.until(lambda: msg.state is S.QUEUED, 'queued')
        self.assertEqual(self.codex.sent, [])

    async def test_a_pause_check_that_fails_counts_as_paused(self):
        def broken():
            raise OSError('cannot stat')
        await self.d.stop()
        self.d = self.new_dispatcher(self.store, paused=broken)
        with self.assertLogs('spark_session_relay.dispatch', 'WARNING'):
            msg = self.send(CLAUDE)
            await self.until(lambda: msg.state is S.QUEUED, 'queued')
        self.assertEqual(self.codex.sent, [])


class OutcomeTests(DispatchCase):
    async def test_held_and_uncertain_are_journaled_and_never_written_again(self):
        self.claude.script = [Delivery(S.HELD, "Claude's inbox is holding it for approval", info={'pid': 4242})]
        self.codex.script = [Delivery(S.UNCERTAIN, 'Codex did not acknowledge the turn')]
        held, uncertain = self.send(CODEX), self.send(CLAUDE)
        await self.until(lambda: held.state is S.HELD and uncertain.state is S.UNCERTAIN, 'both settled')
        await self.run_for()
        self.assertEqual(self.agent_sends(self.claude) + self.agent_sends(self.codex), [held.id, uncertain.id])
        info = [e['info'] for e in read_events(self.store.journal_path(self.pair.id))
                if e['ev'] == 'msg_state' and e['id'] == held.id and e['state'] == 'held']
        self.assertEqual(info, [{'pid': 4242}])

    async def test_a_deliver_error_is_uncertain_and_never_written_again(self):
        self.codex.script = [RuntimeError('socket broke mid-write')]
        with self.assertLogs('spark_session_relay.dispatch', 'ERROR') as logs:
            msg = self.send(CLAUDE)
            await self.until(lambda: msg.state is S.UNCERTAIN, 'uncertain')
        await self.run_for()
        self.assertEqual((msg.detail, self.agent_sends(self.codex)), (SEND_ERROR, [msg.id]))
        self.assertNotIn('socket broke', '\n'.join(logs.output))

    async def test_an_unexpected_state_counts_as_uncertain(self):
        self.codex.script = [Delivery(S.DISPATCHED, 'written')]
        msg = self.send(CLAUDE)
        await self.until(lambda: msg.state is S.UNCERTAIN, 'uncertain')

    async def test_an_unreported_failure_gets_no_notice(self):
        self.codex.script = [Delivery(S.FAILED, 'protocol mismatch suspected')]
        msg = self.send(CLAUDE)
        await self.until(lambda: msg.state is S.FAILED, 'failed')
        await self.run_for()
        self.assertEqual((self.notices(), self.first_failed), ([], []))     # the waiting CLI reports it

    async def test_a_reported_message_that_fails_later_gets_one_notice(self):
        await self.delivered(CLAUDE)                          # the first message
        self.set_status(CODEX, BUSY)
        msg = self.send(CLAUDE, reported=True)                # the CLI already said 'waiting'
        await self.until(lambda: msg.state is S.QUEUED, 'queued')
        self.codex.script = [Delivery(S.FAILED, 'Codex refused the turn: invalid-request')]
        self.set_status(CODEX, IDLE)
        await self.until(lambda: msg.state is S.FAILED, 'failed')
        [notice] = self.notices('not_delivered', CLAUDE)
        self.assertEqual((notice.sender, notice.about_id), (None, msg.id))
        await self.until(lambda: notice.state is S.DELIVERED, 'notice delivered')
        self.assertEqual(self.claude.text_of(notice.id),
                         f'From Spark Session Relay [notice · pair {self.pair.short_id}]: Your message #2 to Codex task '
                         '"Codex task" was not delivered (Codex refused the turn: invalid-request). Tell the user, '
                         'or try once more later.')

    async def test_a_failed_notice_gets_no_notice_about_it(self):
        self.claude.script = [Delivery(S.REFUSED, 'the Claude session refused it')]
        notice = self.d.notice(self.pair.id, CLAUDE, 'ended', by='codex', reason='done')
        await self.until(lambda: notice.state is S.REFUSED, 'refused')
        await self.run_for()
        self.assertEqual(self.notices(), [notice])


class LateReceiptTests(DispatchCase):
    async def test_the_dispatcher_takes_the_transports_receipts(self):
        self.assertEqual((self.claude.on_receipt, self.codex.on_receipt), (self.d.on_receipt, self.d.on_receipt))

    async def test_held_then_delivered_needs_no_notice(self):
        self.claude.script = [Delivery(S.HELD, "Claude's inbox is holding it for approval")]
        msg = self.send(CODEX, reported=True)
        await self.until(lambda: msg.state is S.HELD, 'held')
        self.claude.receipt(msg.id, S.DELIVERED)
        self.assertIs(msg.state, S.DELIVERED)
        self.assertEqual(self.notices(), [])

    async def test_a_late_refusal_of_a_delivered_message_tells_the_sender(self):
        await self.delivered(CODEX)
        msg = self.send(CODEX, reported=True)
        await self.until(lambda: msg.state is S.DELIVERED, 'delivered')
        self.claude.receipt(msg.id, S.EXPIRED)
        self.assertEqual(self.journal_states(msg)[-1], ('expired', 'the Claude inbox reported it expired'))
        [notice] = self.notices('not_delivered', CODEX)
        await self.until(lambda: notice.state is S.DELIVERED, 'notice delivered')
        self.assertIn('Your message #2 to Claude session "Claude task" was not delivered (the Claude inbox reported '
                      'it expired).', self.codex.text_of(notice.id))

    async def test_a_late_held_receipt_is_journaled(self):
        msg = self.send(CODEX, reported=True)
        await self.until(lambda: msg.state is S.DELIVERED, 'delivered')
        self.claude.receipt(msg.id, S.HELD)
        self.assertEqual(self.journal_states(msg)[-1], ('held', "Claude's inbox is holding it for approval"))

    async def test_receipts_for_other_states_or_unknown_messages_are_ignored(self):
        self.codex.script = [Delivery(S.UNCERTAIN, 'no reply')]
        msg = self.send(CLAUDE, reported=True)
        await self.until(lambda: msg.state is S.UNCERTAIN, 'uncertain')
        [notice] = self.notices('uncertain', CLAUDE)
        await self.until(lambda: notice.state is S.DELIVERED, 'uncertainty notice delivered')
        events = len(read_events(self.store.journal_path(self.pair.id)))
        self.d.on_receipt(msg.id, S.EXPIRED)
        self.d.on_receipt('no-such-message', S.EXPIRED)
        delivered = self.send(CLAUDE)
        await self.until(lambda: delivered.state is S.DELIVERED, 'delivered')
        self.d.on_receipt(delivered.id, S.DELIVERED)          # the same state again
        self.assertIs(msg.state, S.UNCERTAIN)
        self.assertEqual([e['ev'] for e in read_events(self.store.journal_path(self.pair.id))[events:]],
                         ['msg_accepted', 'msg_state', 'msg_target', 'msg_state'])


class FirstMessageTests(DispatchCase):
    """The starter's first message that never reached the partner ends the pair (the service does it)."""

    async def first_failing_later(self):
        self.claude.script = [Delivery(S.HELD, "Claude's inbox is holding it for approval")]
        pair = self.store.create_pair(new_pair(initiator=CODEX, claude_id='local_c9', codex_id='thread-9'), None)
        msg = self.send(CODEX, pair=pair, reported=True)
        await self.until(lambda: msg.state is S.HELD, 'held')
        return pair, msg

    async def test_a_late_failure_of_the_lone_first_message_calls_on_first_failed_instead_of_a_notice(self):
        pair, msg = await self.first_failing_later()
        self.claude.receipt(msg.id, S.EXPIRED)
        self.assertEqual(self.first_failed, [msg])
        self.assertEqual([m for m in self.store.messages_for(pair.id) if m.kind == 'notice'], [])

    async def test_without_a_handler_the_starter_still_gets_a_notice(self):
        self.d.on_first_failed = None
        pair, msg = await self.first_failing_later()
        self.claude.receipt(msg.id, S.EXPIRED)
        self.assertEqual([m.notice_kind for m in self.store.messages_for(pair.id) if m.kind == 'notice'],
                         ['not_delivered'])

    async def test_a_failing_handler_is_logged_and_the_starter_gets_a_notice(self):
        def broken(msg):
            raise OSError('disk full')
        self.d.on_first_failed = broken
        pair, msg = await self.first_failing_later()
        with self.assertLogs('spark_session_relay.dispatch', 'ERROR'):
            self.claude.receipt(msg.id, S.EXPIRED)
        self.assertEqual([m.notice_kind for m in self.store.messages_for(pair.id) if m.kind == 'notice'],
                         ['not_delivered'])

    async def test_a_later_message_failing_is_a_plain_notice(self):
        first = self.send(CLAUDE)
        await self.until(lambda: first.state is S.DELIVERED, 'first delivered')
        self.codex.script = [Delivery(S.FAILED, 'Codex refused the turn: invalid-request')]
        self.set_status(CODEX, IDLE)
        second = self.send(CLAUDE, reported=True)
        await self.until(lambda: second.state is S.FAILED, 'second failed')
        self.assertEqual(self.first_failed, [])
        self.assertEqual(len(self.notices('not_delivered', CLAUDE)), 1)


class WaitFirstTests(DispatchCase):
    async def test_returns_delivered(self):
        msg = self.send(CLAUDE)
        self.assertIs(await self.d.wait_first(msg.id, 5), S.DELIVERED)

    async def test_returns_queued_after_the_first_not_idle_check(self):
        self.set_status(CODEX, CLOSED)
        msg = self.send(CLAUDE)
        self.assertIs(await self.d.wait_first(msg.id, 5), S.QUEUED)

    async def test_returns_held_uncertain_and_failed(self):
        self.claude.script = [Delivery(S.HELD, 'holding')]
        self.codex.script = [Delivery(S.UNCERTAIN, 'no reply'), Delivery(S.FAILED, 'protocol mismatch suspected')]
        held = self.send(CODEX)
        self.assertIs(await self.d.wait_first(held.id, 5), S.HELD)
        uncertain = self.send(CLAUDE)
        self.assertIs(await self.d.wait_first(uncertain.id, 5), S.UNCERTAIN)
        failed = self.send(CLAUDE)
        self.assertIs(await self.d.wait_first(failed.id, 5), S.FAILED)

    async def test_no_queued_before_a_readiness_check_answers(self):
        self.codex.readiness_gate = asyncio.Event()
        msg = self.send(CLAUDE)
        self.assertIs(await self.d.wait_first(msg.id, 0.05), S.ACCEPTED)
        self.codex.readiness_gate.set()

    async def test_timeout_returns_the_current_state(self):
        self.codex.deliver_gate = asyncio.Event()
        msg = self.send(CLAUDE)
        self.assertIs(await self.d.wait_first(msg.id, 0.05), S.DISPATCHING)
        self.codex.deliver_gate.set()
        self.assertIs(await self.d.wait_first(msg.id, 5), S.DELIVERED)

    async def test_returns_at_once_for_a_message_already_past_its_first_state(self):
        msg = self.send(CLAUDE)
        await self.until(lambda: msg.state is S.DELIVERED, 'delivery')
        self.assertIs(await self.d.wait_first(msg.id, 0), S.DELIVERED)

    async def test_returns_the_latest_state_if_it_moved_on_before_the_caller_resumed(self):
        self.set_status(CODEX, BUSY)
        first = self.send(CLAUDE)
        await self.until(lambda: first.state is S.QUEUED, 'first queued')
        second = self.accept(CLAUDE)
        waiter = asyncio.create_task(self.d.wait_first(second.id, 5))
        await self.run_for(5)
        self.d.submit(second.id)                 # resolves the waiter with QUEUED ...
        self.d.cancel_pair(self.pair.id)         # ... and the pair ends before the caller runs again
        self.assertIs(await waiter, S.CANCELLED)

    async def test_concurrent_waiters_all_resolve(self):
        self.set_status(CODEX, BUSY)
        msg = self.send(CLAUDE)
        results = await asyncio.gather(self.d.wait_first(msg.id, 5), self.d.wait_first(msg.id, 5))
        self.assertEqual(results, [S.QUEUED, S.QUEUED])


class NoticeTests(DispatchCase):
    async def test_a_notice_is_one_titled_line_built_when_accepted(self):
        notice = self.d.notice(self.pair.id, CODEX, 'ended', by='claude', reason='fix agreed')
        self.assertEqual((notice.kind, notice.sender, notice.recipient, notice.notice_kind),
                         ('notice', None, CODEX, 'ended'))
        await self.until(lambda: notice.state is S.DELIVERED, 'notice delivered')
        expected = envelope.notice_text(self.pair, 'ended', by='claude', reason='fix agreed')
        self.assertEqual(self.codex.text_of(notice.id), expected)
        self.assertEqual(expected, f'From Spark Session Relay [notice · pair {self.pair.short_id}]: Claude session "Claude task" '
                                   'ended the conversation: «fix agreed».')

    async def test_notices_are_delivered_on_an_ended_pair(self):
        self.store.end_pair(self.pair.id, 'user', '')
        notice = self.d.notice(self.pair.id, CLAUDE, 'ended')
        await self.until(lambda: notice.state is S.DELIVERED, 'notice delivered')
        self.assertEqual(self.claude.text_of(notice.id),
                         f'From Spark Session Relay [notice · pair {self.pair.short_id}]: The user ended the conversation.')

    async def test_an_unknown_notice_kind_is_refused_before_anything_is_journaled(self):
        with self.assertRaises(ValueError):
            self.d.notice(self.pair.id, CODEX, 'nudge')
        self.assertEqual(self.notices(), [])

    async def test_no_text_reaches_the_journal(self):
        secret = 'The deploy key is in vault slot 7; do not repeat it.'
        self.codex.turn_on_delivery = False
        msg = self.send(CLAUDE, secret, reported=True)
        await self.until(lambda: msg.state is S.DELIVERED, 'delivered')
        self.claude.script = [Delivery(S.REFUSED, 'the Claude session refused it')]
        reply = self.send(CODEX, 'Understood «quoted words» here.', reported=True)
        await self.until(lambda: reply.state is S.REFUSED, 'refused')
        notice = self.d.notice(self.pair.id, CODEX, 'ended', by='claude', reason='secret reason words')
        await self.until(lambda: notice.state is S.DELIVERED, 'notice delivered')
        raw = b''.join(p.read_bytes() for p in self.paths.journal_dir.iterdir())
        for text in (secret, 'quoted words', 'secret reason words', 'From Spark Session Relay', 'not delivered'):
            self.assertNotIn(text.encode(), raw)


class CancelPairTests(DispatchCase):
    async def test_cancels_waiting_messages_and_returns_them_without_notices(self):
        self.set_status(CODEX, BUSY)
        first, second = self.send(CLAUDE, reported=True), self.send(CLAUDE)
        reply = self.send(CODEX)
        await self.until(lambda: first.state is S.QUEUED and reply.state is S.DELIVERED, 'queued + delivered')
        self.store.end_pair(self.pair.id, 'user', '')
        cancelled = self.d.cancel_pair(self.pair.id)
        self.assertEqual([m.id for m in cancelled], [first.id, second.id])
        self.assertEqual(self.journal_states(first)[-1], ('cancelled', PAIR_ENDED))
        self.set_status(CODEX, IDLE)
        await self.run_for()
        self.assertEqual((self.codex.sent, self.notices()), ([], []))
        self.assertFalse(self.d.has_queued(self.pair.id, CODEX))

    async def test_waiting_notices_still_go_out(self):
        self.set_status(CODEX, BUSY)
        msg = self.send(CLAUDE)
        await self.until(lambda: msg.state is S.QUEUED, 'queued')
        self.store.end_pair(self.pair.id, 'claude', 'done')
        self.assertEqual(self.d.cancel_pair(self.pair.id), [msg])
        notice = self.d.notice(self.pair.id, CODEX, 'ended')
        self.set_status(CODEX, IDLE)
        await self.until(lambda: notice.state is S.DELIVERED, 'notice delivered')
        self.assertEqual(self.codex.sent_ids(), [notice.id])

    async def test_a_write_in_flight_is_not_cancelled(self):
        self.codex.deliver_gate = asyncio.Event()
        msg = self.send(CLAUDE)
        await self.until(lambda: msg.state is S.DISPATCHING, 'write started')
        self.assertEqual(self.d.cancel_pair(self.pair.id), [])
        self.codex.deliver_gate.set()
        await self.until(lambda: msg.state is S.DELIVERED, 'delivered')

    async def test_a_write_in_flight_that_comes_back_requeued_on_an_ended_pair_is_cancelled(self):
        await self.delivered(CLAUDE)
        self.codex.deliver_gate = asyncio.Event()
        self.codex.script = [Delivery(S.FAILED, 'the task became busy; nothing was sent', requeue=True)]
        msg = self.send(CLAUDE, reported=True)
        await self.until(lambda: msg.state is S.DISPATCHING, 'write started')
        self.store.end_pair(self.pair.id, 'claude', 'done')
        self.assertEqual(self.d.cancel_pair(self.pair.id), [])
        self.codex.deliver_gate.set()
        await self.until(lambda: msg.state is S.CANCELLED, 'cancelled after the requeue')
        self.assertEqual(self.agent_sends(self.codex)[-1:], [msg.id])
        self.assertEqual(len(self.notices('not_delivered', CLAUDE)), 1)     # it was reported 'waiting'

    async def test_messages_of_an_ended_pair_are_never_delivered(self):
        self.set_status(CODEX, BUSY)
        msg = self.send(CLAUDE)
        await self.until(lambda: msg.state is S.QUEUED, 'queued')
        self.store.end_pair(self.pair.id, 'user', '')        # the service has not called cancel_pair yet
        self.set_status(CODEX, IDLE)
        await self.until(lambda: msg.state is S.CANCELLED, 'cancelled')
        self.assertEqual(self.codex.sent, [])


class RecoveryTests(DispatchCase):
    """After a restart nothing that was waiting is sent; each sender is told once."""

    async def test_waiting_messages_are_not_delivered_and_their_senders_told(self):
        first = await self.delivered(CLAUDE)                  # delivered before the restart
        self.set_status(CODEX, BUSY)
        accepted, queued = self.accept(CLAUDE), self.send(CLAUDE)
        await self.until(lambda: queued.state is S.QUEUED, 'queued')
        store = await self.restart()
        self.claude.turn_on_delivery = False
        for msg in (accepted, queued):
            self.assertEqual((store.messages[msg.id].state, store.messages[msg.id].detail), (S.FAILED, RESTARTED))
            self.assertTrue(store.messages[msg.id].reported)
        notices = self.notices('restart', CLAUDE, store=store)
        self.assertEqual([n.about_id for n in notices], [accepted.id, queued.id])
        await self.until(lambda: all(n.state is S.DELIVERED for n in notices), 'notices delivered')
        self.assertEqual(self.claude.text_of(notices[0].id),
                         f'From Spark Session Relay [notice · pair {self.pair.short_id}]: Your message #2 to Codex task '
                         '"Codex task" was not delivered because Spark Session Relay restarted. Send it again if still needed.')
        self.set_status(CODEX, IDLE)
        await self.run_for()
        self.assertEqual(self.agent_sends(self.codex, store), [first.id])
        self.assertEqual(self.first_failed, [])

    async def test_a_write_cut_off_mid_way_is_uncertain(self):
        await self.delivered(CODEX)
        self.claude.deliver_gate = asyncio.Event()
        msg = self.send(CODEX)
        await self.until(lambda: msg.state is S.DISPATCHING, 'write started')
        store = await self.restart()
        self.assertEqual((store.messages[msg.id].state, store.messages[msg.id].detail),
                         (S.UNCERTAIN, RESTARTED_MID_WRITE))
        [notice] = self.notices('restart', CODEX, store=store)
        self.claude.deliver_gate.set()
        await self.until(lambda: notice.state is S.DELIVERED, 'notice delivered')
        self.assertEqual(self.codex.text_of(notice.id),
                         f'From Spark Session Relay [notice · pair {self.pair.short_id}]: Your message #2 to Claude session '
                         '"Claude task" may or may not have arrived (Spark Session Relay restarted while sending). Ask your '
                         'partner before resending.')

    async def test_a_lost_first_message_ends_the_pair_through_on_first_failed(self):
        self.set_status(CODEX, BUSY)
        first = self.send(CLAUDE)
        await self.until(lambda: first.state is S.QUEUED, 'queued')
        store = await self.restart()
        self.assertEqual([m.id for m in self.first_failed], [first.id])
        self.assertEqual(self.notices(store=store), [])

    async def test_ended_notice_reconstructed_exactly_once(self):
        self.set_status(CODEX, BUSY)
        self.store.end_pair(self.pair.id, 'claude', 'review finished')
        notice = self.d.notice(self.pair.id, CODEX, 'ended')
        await self.until(lambda: notice.state is S.QUEUED)
        self.set_status(CODEX, IDLE)
        store = await self.restart()
        await self.until(lambda: store.messages[notice.id].state is S.DELIVERED)
        self.assertEqual(self.codex.text_of(notice.id), notice.body)
        await self.restart()
        await self.run_for()
        self.assertEqual(self.codex.sent_ids(), [notice.id])

    async def test_unverifiable_notices_are_dropped_quietly(self):
        self.set_status(CODEX, BUSY)
        notice = self.d.notice(self.pair.id, CODEX, 'ended')
        await self.until(lambda: notice.state is S.QUEUED, 'notice queued')
        store = await self.restart()
        self.assertEqual((store.messages[notice.id].state, store.messages[notice.id].detail), (S.FAILED, RESTARTED))
        self.assertEqual(self.notices(store=store), [store.messages[notice.id]])

    async def test_settled_messages_are_left_alone_and_a_second_restart_repeats_nothing(self):
        self.claude.script = [Delivery(S.HELD, 'holding')]
        held = self.send(CODEX)
        self.set_status(CODEX, BUSY)
        queued = self.send(CLAUDE)
        await self.until(lambda: held.state is S.HELD and queued.state is S.QUEUED, 'held + queued')
        store = await self.restart()
        self.assertIs(store.messages[held.id].state, S.HELD)
        [notice] = self.notices('restart', store=store)
        await self.until(lambda: notice.state is S.DELIVERED, 'restart notice delivered')
        events = len(read_events(store.journal_path(self.pair.id)))
        store = await self.restart()
        self.assertEqual(len(read_events(store.journal_path(self.pair.id))), events)
        self.assertEqual(len(self.notices('restart', store=store)), 1)
        msg = self.accept(CLAUDE, store=store)
        self.assertEqual(msg.seq, 4)                         # seq numbers are never reused


class LifecycleTests(DispatchCase):
    def dispatcher_tasks(self):
        return [t for t in asyncio.all_tasks()
                if not t.done() and t.get_coro().__qualname__.startswith('Dispatcher.')]

    async def test_stop_cancels_every_worker(self):
        self.set_status(CODEX, BUSY)
        queued = self.send(CLAUDE)
        other = self.store.create_pair(new_pair(claude_id='local_c2', codex_id='thread-2'), None)
        self.set_status(CLAUDE, BUSY, pair=other)
        also = self.send(CODEX, pair=other)
        await self.until(lambda: queued.state is S.QUEUED and also.state is S.QUEUED, 'two waiting workers')
        self.assertEqual(len(self.dispatcher_tasks()), 2)
        await self.d.stop()
        self.assertEqual(self.dispatcher_tasks(), [])
        self.d.submit(queued.id)
        self.d.reconcile()
        self.assertEqual(self.dispatcher_tasks(), [])
        await self.d.stop()                                  # idempotent

    async def test_stop_mid_write_leaves_dispatching_for_recovery(self):
        self.codex.deliver_gate = asyncio.Event()
        msg = self.send(CLAUDE)
        await self.until(lambda: msg.state is S.DISPATCHING, 'write started')
        await self.d.stop()
        self.assertIs(msg.state, S.DISPATCHING)
        self.codex.deliver_gate.set()

    async def test_stop_releases_waiting_callers(self):
        self.codex.readiness_gate = asyncio.Event()
        msg = self.send(CLAUDE)
        waiter = asyncio.create_task(self.d.wait_first(msg.id, 30))
        await self.run_for(20)
        await self.d.stop()
        self.assertIs(await asyncio.wait_for(waiter, 1), S.ACCEPTED)     # released, not timed out

    async def test_has_queued_covers_messages_not_yet_written(self):
        self.codex.deliver_gate = asyncio.Event()
        msg = self.send(CLAUDE)
        self.assertTrue(self.d.has_queued(self.pair.id, CODEX))
        await self.until(lambda: msg.state is S.DISPATCHING, 'write started')
        self.assertTrue(self.d.has_queued(self.pair.id, CODEX))
        self.assertFalse(self.d.has_queued(self.pair.id, CLAUDE))
        self.codex.deliver_gate.set()
        await self.until(lambda: msg.state is S.DELIVERED, 'delivered')
        self.assertFalse(self.d.has_queued(self.pair.id, CODEX))
        self.set_status(CODEX, BUSY)
        self.d.notice(self.pair.id, CODEX, 'ended')
        self.assertFalse(self.d.has_queued(self.pair.id, CODEX))   # notices are not agent messages

    async def test_notify_is_called_on_changes(self):
        msg = self.send(CLAUDE)
        await self.until(lambda: msg.state is S.DELIVERED, 'delivered')
        self.assertGreaterEqual(self.changes, 2)


class DiskFull:
    """Every journal append fails with ENOSPC while `on` is True (patches the real Store write path)."""

    def __init__(self):
        self.on = False
        self.failures = 0
        self.real = store_module._write_all

    def __call__(self, fd, data):
        if self.on:
            self.failures += 1
            raise OSError(errno.ENOSPC, 'No space left on device')
        return self.real(fd, data)


class WorkerSurvivalTests(DispatchCase):
    """A failed journal write never strands a queue, and never causes a second write."""

    def setUp(self):
        self.disk = DiskFull()
        patcher = mock.patch.object(store_module, '_write_all', self.disk)
        patcher.start()
        self.addCleanup(patcher.stop)

    async def test_a_failed_dispatching_write_is_retried_once_the_disk_has_room(self):
        self.set_status(CODEX, BUSY)
        msg = self.send(CLAUDE)
        await self.until(lambda: msg.state is S.QUEUED, 'queued')
        with self.assertLogs('spark_session_relay.dispatch', 'ERROR'):
            self.disk.on = True                               # the disk fills up
            self.set_status(CODEX, IDLE)
            await self.until(lambda: self.disk.failures >= 2, 'the write attempt failing, then retried')
        self.assertIs(msg.state, S.QUEUED)
        self.assertEqual(self.codex.sent, [])                 # journal first: nothing was written
        self.disk.on = False
        await self.until(lambda: msg.state is S.DELIVERED, 'delivered without another send')
        self.assertEqual(self.agent_sends(self.codex), [msg.id])

    async def test_a_lost_outcome_is_journaled_later_and_never_written_again(self):
        orig = self.codex.deliver

        async def deliver(endpoint, m, text):
            result = await orig(endpoint, m, text)
            self.disk.on = True                               # the disk fills during the write
            return result
        self.codex.deliver = deliver
        with self.assertLogs('spark_session_relay.dispatch', 'ERROR'):
            msg = self.send(CLAUDE)
            await self.until(lambda: self.disk.failures >= 2, 'the outcome write failing, then retried')
        self.assertIs(msg.state, S.DISPATCHING)
        self.d.reconcile()                                    # a write still in progress is left alone
        self.codex.deliver = orig
        self.disk.on = False
        await self.until(lambda: msg.state is S.DELIVERED, 'outcome journaled')
        self.assertEqual(self.agent_sends(self.codex), [msg.id])
        self.assertEqual([s for s, _ in self.journal_states(msg)], ['dispatching', 'delivered'])

    async def test_a_later_message_waits_for_the_head_and_follows_it(self):
        self.set_status(CODEX, BUSY)
        first, second = self.send(CLAUDE), self.send(CLAUDE)
        await self.until(lambda: second.state is S.QUEUED, 'both queued')
        with self.assertLogs('spark_session_relay.dispatch', 'ERROR'):
            self.disk.on = True
            self.codex.turn_on_delivery = False
            self.set_status(CODEX, IDLE)
            await self.until(lambda: self.disk.failures >= 2, 'failing writes')
        self.disk.on = False
        await self.until(lambda: second.state is S.DELIVERED, 'both delivered')
        self.assertEqual(self.agent_sends(self.codex), [first.id, second.id])

    async def test_a_broken_outcome_is_uncertain_and_the_queue_moves_on(self):
        self.codex.turn_on_delivery = False
        self.codex.script = [None]                            # a transport bug: not a Delivery
        with self.assertLogs('spark_session_relay.dispatch', 'ERROR'):
            first, second = self.send(CLAUDE), self.send(CLAUDE)
            await self.until(lambda: first.state is S.UNCERTAIN and second.state is S.DELIVERED, 'both settled')
        self.assertEqual(self.agent_sends(self.codex), [first.id, second.id])   # first never sent again

    async def test_reconcile_restarts_delivery_and_settles_orphaned_writes(self):
        waiting = self.accept(CLAUDE)                         # journaled, but its submit was lost
        lost = self.accept(CODEX)
        self.store.set_state(lost.id, S.DISPATCHING, info={'target': self.pair.claude.id})
        await self.run_for()
        self.assertEqual((waiting.state, lost.state), (S.ACCEPTED, S.DISPATCHING))
        self.d.reconcile()
        await self.until(lambda: waiting.state is S.DELIVERED, 'delivered')
        self.assertEqual((lost.state, lost.detail), (S.UNCERTAIN, SEND_ERROR))
        self.assertEqual((self.agent_sends(self.codex), self.claude.sent), ([waiting.id], []))
        self.d.reconcile()                                    # nothing left to do
        await self.run_for()
        self.assertEqual(self.agent_sends(self.codex), [waiting.id])


class TargetJournalTests(DispatchCase):
    """A transport journals its exact target right before it writes."""

    async def test_the_target_is_journaled_between_dispatching_and_the_outcome(self):
        msg = self.send(CODEX)
        await self.until(lambda: msg.state is S.DELIVERED, 'delivered')
        events = [(e['ev'], e.get('info')) for e in read_events(self.store.journal_path(self.pair.id))
                  if e.get('id') == msg.id]
        self.assertEqual(events, [('msg_state', {'target': 'local_c1'}), ('msg_target', {'endpoint': 'local_c1'}),
                                  ('msg_state', {})])

    async def test_a_target_that_cannot_be_journaled_is_not_written(self):
        real = self.store.set_target
        calls = []

        def fails_once(msg_id, info):
            calls.append(msg_id)
            if len(calls) == 1:
                raise OSError(errno.ENOSPC, 'No space left on device')
            return real(msg_id, info)
        self.store.set_target = fails_once
        msg = self.send(CODEX)
        await self.until(lambda: msg.state is S.DELIVERED, 'delivered on the second try')
        self.assertEqual(self.agent_sends(self.claude), [msg.id])
        self.assertEqual([s for s, _ in self.journal_states(msg)], ['dispatching', 'queued', 'dispatching', 'delivered'])

    async def test_journal_target_outside_a_write_does_nothing(self):
        journal_target({'pid': 1})


class RelayInvariantTests(DispatchCase):
    """Every write goes to a member of the message's own pair (an ended pair gets notices
    only), and each transport only writes to its own side."""

    async def test_every_write_goes_to_a_member_of_the_messages_pair(self):
        other = self.store.create_pair(new_pair(claude_id='local_c2', codex_id='thread-2'), None)
        writes = []                                   # (transport side, endpoint, msg id, pair state at the write)
        live = {'store': self.store}

        def record_writes(transport):
            deliver = transport.deliver

            async def recording(endpoint, msg, text):
                writes.append((transport.side, endpoint, msg.id, live['store'].pairs[msg.pair_id].state))
                return await deliver(endpoint, msg, text)
            transport.deliver = recording

        record_writes(self.claude)
        record_writes(self.codex)
        firsts = [self.send(CLAUDE), self.send(CLAUDE, pair=other)]
        await self.until(lambda: all(m.state is S.DELIVERED for m in firsts), 'first messages delivered')
        replies = [self.send(CODEX), self.send(CODEX, pair=other)]
        await self.until(lambda: all(m.state is S.DELIVERED for m in replies), 'replies delivered')
        # The other pair ends with a message still queued: it is never written, the end notice is.
        self.set_status(CODEX, BUSY, pair=other)
        queued = self.send(CLAUDE, pair=other)
        await self.until(lambda: queued.state is S.QUEUED, 'queued')
        self.store.end_pair(other.id, 'claude', 'done')
        self.set_status(CODEX, IDLE, pair=other)
        await self.until(lambda: queued.state is S.CANCELLED, 'cancelled')
        ended = self.d.notice(other.id, CODEX, 'ended')
        await self.until(lambda: ended.state is S.DELIVERED, 'end notice delivered')
        # A message waiting across a restart is not written again; its sender's notice is.
        self.set_status(CODEX, BUSY)
        waiting = self.send(CLAUDE)
        await self.until(lambda: waiting.state is S.QUEUED, 'queued before the restart')
        store = await self.restart()
        live['store'] = store
        self.set_status(CLAUDE, IDLE)
        [restart] = [m for m in store.messages_for(self.pair.id) if m.notice_kind == 'restart']
        await self.until(lambda: restart.state is S.DELIVERED, 'restart notice delivered')

        self.assertEqual(len(writes), 6)
        for side, endpoint, msg_id, pair_state in writes:
            msg = store.messages[msg_id]
            pair = store.pairs[msg.pair_id]
            self.assertIs(side, msg.recipient)
            self.assertEqual(endpoint, pair.endpoint(msg.recipient).id)
            if pair_state == 'ended':
                self.assertEqual(msg.kind, 'notice')
        self.assertNotIn(queued.id, [w[2] for w in writes])
        self.assertNotIn(waiting.id, [w[2] for w in writes])
        self.assertEqual({(side, endpoint) for side, endpoint, _id, _state in writes},
                         {(CLAUDE, 'local_c1'), (CODEX, 'thread-1'), (CLAUDE, 'local_c2'), (CODEX, 'thread-2')})


if __name__ == '__main__':
    unittest.main()
