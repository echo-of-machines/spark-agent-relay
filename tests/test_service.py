"""Tests for spark_session_relay.service: every spark-session-relay operation, native replies, the board snapshot and tick().

The real Store, rules, envelope and Dispatcher run on a FakeClock; the transports and the
Claude discovery are fakes, so nothing touches a socket or /proc.
"""
import asyncio
import os
import shutil
import stat
import tempfile
import unittest
import uuid
from unittest import mock

from spark_session_relay import envelope
from spark_session_relay.config import (BODY_MAX_BYTES, DUP_WINDOW_S, EXIT_NOT_ALLOWED, EXIT_NOT_DELIVERED, EXIT_OK, EXIT_RULES,
                            EXIT_UNAVAILABLE, EXIT_UNCERTAIN, READINESS_TIMEOUT_S, VERSION)
from spark_session_relay.dispatch import RESTARTED, Dispatcher
from spark_session_relay.model import Caller, Delivery, Endpoint, MsgState, Pair, Readiness, Side
from spark_session_relay.service import CODEX_REFRESH_TICKS, GONE, RelayService, Result
from spark_session_relay.store import Store
from tests.fakes import (FakeClaudeDiscovery, FakeClaudeTransport, FakeClock, FakeCodexTransport, claude_session,
                         codex_task, new_message, saved_claude_session, test_paths)

CLAUDE, CODEX = Side.CLAUDE, Side.CODEX
S = MsgState
CLAUDE_ID = 'local_6f1c2d3e-4a5b-4c6d-8e7f-001122334455'
CLAUDE_2 = 'local_77aa88bb-4a5b-4c6d-8e7f-001122334455'
CODEX_ID = '019a3b2c-4d5e-7f60-8a9b-0c1d2e3f4a5b'
CODEX_2 = '019a3b2c-9999-7f60-8a9b-0c1d2e3f4a5b'           # shares the 8-character prefix of CODEX_ID
CODEX_3 = '02bb0000-1111-7f60-8a9b-0c1d2e3f4a5b'
LONG = 'Please review the login fix in auth.py and tell me whether the token refresh is right.'
REPLY = 'The refresh is right, but the expiry check is off by one second; see line 42 of auth.py.'


class ServiceCase(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.paths = test_paths(self._tmp.name)
        self.clock = FakeClock()
        self.store = Store(self.paths, clock=self.clock)
        self.store.open()
        self.claude, self.codex = FakeClaudeTransport(), FakeCodexTransport()
        self.claude.turn_on_delivery = self.codex.turn_on_delivery = True
        self.discovery = FakeClaudeDiscovery()
        self.dispatcher = Dispatcher(self.store, {CLAUDE: self.claude, CODEX: self.codex}, sleep=self.clock.sleep,
                                     paused=self.paths.pause_flag.exists)
        self.notes = []
        self.service = RelayService(self.paths, self.store, self.dispatcher, self.discovery, self.codex,
                                    clock=self.clock, notifier=lambda title, body: self.notes.append((title, body)))
        self.me = claude_session(CLAUDE_ID, title='Claude login work', cwd='/home/demo/work/app')
        self.discovery.sessions.append(self.me)
        self.task = codex_task(CODEX_ID, title='Fix login bug', cwd='/home/demo/work/app', on_screen=True)
        self.codex.task_list.append(self.task)
        self.from_claude = Caller(CLAUDE, CLAUDE_ID, 'Claude login work', 1111)
        self.from_codex = Caller(CODEX, CODEX_ID, 'Fix login bug', 2222)
        self.admin = Caller(None, None, 'admin', 3333)

    async def asyncTearDown(self):
        await self.dispatcher.stop()
        self._tmp.cleanup()

    # -- helpers ---------------------------------------------------------------------------------
    async def call(self, caller, op, req_id=None, **args) -> Result:
        pair = self.live_pair(caller.endpoint_id) if caller.side else None
        if pair and 'ref' not in args and (op in ('send', 'end') or args.get('ack') or
                                           (op == 'pair' and args.get('target') == pair.endpoint(pair.other(caller.side)).id)):
            seq = args.get('ack') or 1
            args['ref'] = f'{pair.short_id}#{seq}'
        result = await self.service.handle(caller, op, args, req_id or str(uuid.uuid4()))
        self.assertIsInstance(result, Result)
        self.assertTrue(result.text.splitlines()[-1].startswith('NEXT: '), result.text)
        return result

    async def pair(self, caller=None, target=CODEX_ID, body=LONG, req_id=None):
        return await self.call(caller or self.from_claude, 'pair', req_id, target=target, body=body)

    async def send(self, caller=None, body=REPLY, req_id=None):
        return await self.call(caller or self.from_claude, 'send', req_id, body=body)

    def live_pair(self, endpoint_id=CLAUDE_ID) -> Pair:
        return self.store.active_pair_for(endpoint_id)

    def messages(self, pair, kind='message'):
        return [m for m in self.store.messages_for(pair.id) if m.kind == kind]

    def notices(self, pair, to=None):
        return [m for m in self.messages(pair, 'notice') if to is None or m.recipient is to]

    def idle(self, *sides):
        for side in sides or (CLAUDE, CODEX):
            (self.claude if side is CLAUDE else self.codex).status.clear()

    async def settle(self, rounds=300):
        for _ in range(rounds):
            await self.clock.sleep(0)

    def make_pair(self, *, claude_id=CLAUDE_ID, codex_id=CODEX_ID, claude_title='Claude login work',
                  codex_title='Fix login bug') -> Pair:
        pair = Pair(id=str(uuid.uuid4()), created_at=self.clock(), initiator=CLAUDE,
                    claude=Endpoint(CLAUDE, claude_id, claude_title, '/home/demo/work/app'),
                    codex=Endpoint(CODEX, codex_id, codex_title, '/home/demo/work/app'))
        return self.store.create_pair(pair, None)


# ---- pair ---------------------------------------------------------------------------------------

class PairTests(ServiceCase):
    async def test_pair_creates_the_pair_and_delivers_the_first_message(self):
        result = await self.pair()
        self.assertEqual((result.exit, result.result), (EXIT_OK, 'delivered'))
        pair = self.live_pair()
        self.assertEqual((pair.initiator, pair.state), (CLAUDE, 'active'))
        self.assertEqual((pair.claude.id, pair.claude.title, pair.codex.id, pair.codex.title),
                         (CLAUDE_ID, 'Claude login work', CODEX_ID, 'Fix login bug'))
        [msg] = self.messages(pair)
        self.assertEqual((msg.seq, msg.sender, msg.state, msg.reported), (1, CLAUDE, S.DELIVERED, True))
        [(endpoint, _msg_id, text)] = self.codex.sent
        self.assertEqual(endpoint, CODEX_ID)
        self.assertEqual(text, envelope.title(CLAUDE, 'Claude login work', pair, msg.created_at, msg.seq) + '\n' + LONG)
        folder = self.paths.shared_tmp_root / pair.id
        self.assertEqual(result.text,
                         f'Paired with Codex task "Fix login bug" (pair {pair.short_id}). Large content goes in a '
                         f'file under {folder}/; send its path. Use --ref {pair.short_id}#1 for follow-ups.\n'
                         'Message #1 delivered to Codex task "Fix login bug".\n'
                         'NEXT: end your turn; the reply arrives as a new message.')
        self.assertEqual(result.data, {'pair': pair.short_id, 'seq': 1, 'state': 'delivered', 'ref': f'{pair.short_id}#1'})

    async def test_pair_makes_the_private_shared_folder_and_notifies_user_with_titles_only(self):
        await self.pair()
        pair = self.live_pair()
        folder = self.paths.shared_tmp_root / pair.id
        self.assertTrue(folder.is_dir())
        self.assertEqual(stat.S_IMODE(folder.stat().st_mode), 0o700)
        [(title, body)] = self.notes
        self.assertEqual(title, 'Spark Session Relay: new conversation')
        self.assertEqual(body, 'Claude "Claude login work" ↔ Codex "Fix login bug"')

    async def test_two_racing_pair_requests_for_one_target_make_one_pair(self):
        self.discovery.sessions.append(claude_session(CLAUDE_2, title='Rival session', pid=4300))
        rival = Caller(CLAUDE, CLAUDE_2, 'Rival session', 1112)
        self.codex.tasks_gate = asyncio.Event()
        first = asyncio.ensure_future(self.pair())
        second = asyncio.ensure_future(self.pair(rival, body=REPLY))
        await self.settle(50)                     # both are inside pair(): one holds the lock, one waits for it
        self.assertEqual(len(self.codex.tasks_calls), 1)
        self.codex.tasks_gate.set()
        results = sorted([(r.exit, r.result) for r in await asyncio.gather(first, second)])
        self.assertEqual(results, [(EXIT_OK, 'delivered'), (EXIT_RULES, 'busy_elsewhere')])
        self.assertEqual(len(self.store.pairs), 1)

    async def test_a_symlinked_shared_root_is_not_followed_or_named(self):
        elsewhere = self.paths.home / 'elsewhere'
        elsewhere.mkdir()
        self.paths.shared_tmp_root.symlink_to(elsewhere)
        with self.assertLogs('spark_session_relay.service', 'WARNING'):
            result = await self.pair()
        self.assertEqual(result.exit, EXIT_OK)
        self.assertEqual(list(elsewhere.iterdir()), [])
        self.assertNotIn('Large content', result.text)

    async def test_an_existing_folder_is_made_private_again(self):
        root = self.paths.shared_tmp_root
        root.mkdir()
        os.chmod(root, 0o775)
        await self.pair()
        folder = root / self.live_pair().id
        os.chmod(folder, 0o775)
        self.assertEqual(self.service.ensure_shared_folder(self.live_pair().id), folder)
        self.assertEqual((stat.S_IMODE(root.stat().st_mode), stat.S_IMODE(folder.stat().st_mode)), (0o700, 0o700))

    async def test_a_broken_notifier_never_breaks_pairing(self):
        def boom(title, body):
            raise OSError('notify-send missing')
        self.service.notifier = boom
        with self.assertLogs('spark_session_relay.service', 'WARNING') as logs:
            result = await self.pair()
        self.assertEqual(result.exit, EXIT_OK)
        self.assertEqual(logs.output, ['WARNING:spark_session_relay.service:desktop notification failed: OSError'])

    async def test_target_may_be_a_unique_prefix_of_eight_characters(self):
        self.codex.task_list.append(codex_task(CODEX_3, title='Other task'))
        result = await self.pair(target=CODEX_ID[:8])
        self.assertEqual(result.exit, EXIT_OK)
        self.assertEqual(self.live_pair().codex.id, CODEX_ID)

    async def test_an_ambiguous_prefix_is_refused(self):
        self.codex.task_list.append(codex_task(CODEX_2, title='Second login task'))
        result = await self.pair(target=CODEX_ID[:8])
        self.assertEqual((result.exit, result.result), (EXIT_RULES, 'ambiguous'))
        self.assertIn('matches 2 Codex tasks', result.text)
        self.assertIsNone(self.live_pair())

    async def test_a_short_title_or_unknown_target_is_refused(self):
        result = await self.pair(target=CODEX_ID[:7])
        self.assertEqual((result.exit, result.result), (EXIT_RULES, 'usage'))
        self.assertIn('at least its first 8 characters', result.text)
        result = await self.pair(target='0fffffff-0000-0000-0000-000000000000')
        self.assertEqual((result.exit, result.result), (EXIT_NOT_DELIVERED, 'unreachable'))
        self.assertIn('NEXT: run spark-session-relay find', result.text)
        result = await self.call(self.from_claude, 'pair', target='', body=LONG)
        self.assertEqual((result.exit, result.result), (EXIT_RULES, 'usage'))

    async def test_a_target_on_the_callers_own_side_is_refused(self):
        self.assertEqual((await self.pair(target=CLAUDE_2)).result, 'same_side')
        self.assertEqual((await self.pair(target=CLAUDE_ID)).result, 'same_side')
        self.assertEqual((await self.pair(self.from_codex, target=CODEX_3)).result, 'same_side')
        # A Codex caller's row number, title or id without local_ is looked up, not called the same side.
        for target, code in (('1', 'usage'), ('Claude login work', 'unreachable'), (CLAUDE_ID[6:14], 'unreachable')):
            with self.subTest(target=target):
                self.assertEqual((await self.pair(self.from_codex, target=target)).result, code)
        self.assertEqual(self.store.pairs, {})

    async def test_a_codex_target_must_be_full_access_and_open(self):
        for change, code, exit_code, words in (
                ({'sandbox': 'restricted'}, 'sandboxed', EXIT_RULES, 'not full access'),
                ({'held': False}, 'unreachable', EXIT_NOT_DELIVERED, 'not open in the Codex window'),
                ({'held': None}, 'unknown', EXIT_NOT_DELIVERED, 'Codex did not answer in time')):
            with self.subTest(code):
                self.codex.task_list[:] = [codex_task(CODEX_ID, title='Fix login bug', **change)]
                result = await self.pair()
                self.assertEqual((result.exit, result.result), (exit_code, code))
                self.assertIn(words, result.text)
        self.assertEqual(self.store.pairs, {})

    async def test_codex_pairs_with_a_claude_session_whose_inbox_accepts(self):
        result = await self.pair(self.from_codex, target=CLAUDE_ID, body=REPLY)
        self.assertEqual(result.result, 'delivered')
        pair = self.live_pair()
        self.assertEqual(pair.initiator, CODEX)
        self.assertEqual(self.claude.sent[0][0], CLAUDE_ID)

    async def test_a_claude_session_whose_inbox_does_not_accept_is_refused_with_the_reason(self):
        self.discovery.policies[CLAUDE_ID] = {'value': 'hold', 'source': 'default',
                                              'reason': 'crossSessionInbound is not set'}
        result = await self.pair(self.from_codex, target=CLAUDE_ID, body=REPLY)
        self.assertEqual((result.exit, result.result), (EXIT_NOT_DELIVERED, 'inbox_closed'))
        self.assertIn('cannot receive relay messages: crossSessionInbound is not set.', result.text)
        self.assertIn('never change it yourself', result.text)
        self.assertEqual(self.store.pairs, {})

    async def test_a_closed_claude_session_is_unreachable(self):
        result = await self.pair(self.from_codex, target=CLAUDE_2, body=REPLY)
        self.assertEqual((result.exit, result.result), (EXIT_NOT_DELIVERED, 'unreachable'))

    async def test_paused_empty_and_too_large_first_messages_create_nothing(self):
        result = await self.pair(body='   ')
        self.assertEqual(result.result, 'empty')
        result = await self.pair(body='x' * (BODY_MAX_BYTES + 1))
        self.assertEqual((result.exit, result.result), (EXIT_RULES, 'too_large'))
        self.assertIn('nothing was paired or sent', result.text)
        self.paths.pause_flag.touch()
        self.assertEqual((await self.pair()).result, 'paused')
        self.assertEqual((self.store.pairs, self.codex.tasks_calls, self.notes), ({}, [], []))

    async def test_one_partner_at_a_time(self):
        await self.pair()
        self.discovery.sessions.append(claude_session(CLAUDE_2, title='Rival session', pid=4300))
        rival = Caller(CLAUDE, CLAUDE_2, 'Rival session', 1112)
        result = await self.pair(rival)
        self.assertEqual((result.exit, result.result), (EXIT_RULES, 'busy_elsewhere'))
        self.assertIn('Claude login work', result.text)
        self.codex.task_list.append(codex_task(CODEX_3, title='Other task'))
        result = await self.pair(target=CODEX_3)
        self.assertEqual((result.exit, result.result), (EXIT_RULES, 'busy_elsewhere'))
        self.assertEqual(len(self.store.pairs), 1)

    async def test_pairing_again_with_the_current_partner_just_sends(self):
        await self.pair()
        pair = self.live_pair()
        self.idle(CODEX)
        result = await self.pair(body=REPLY)
        self.assertEqual(result.result, 'delivered')
        self.assertTrue(result.text.startswith(f'Already paired with Codex task "Fix login bug" (pair {pair.short_id}); '
                                               'this was sent there.\nMessage #2 delivered'))
        self.assertEqual(len(self.store.pairs), 1)

    async def test_a_waiting_first_message_keeps_the_pair(self):
        self.codex.status[CODEX_ID] = Readiness.BUSY
        result = await self.pair()
        self.assertEqual((result.exit, result.result), (EXIT_OK, 'waiting'))
        self.assertIn('Codex task "Fix login bug" is busy (or closed)', result.text)
        self.assertEqual(self.live_pair().state, 'active')

    async def test_a_first_message_not_delivered_ends_the_pair_and_tells_only_the_starter(self):
        self.codex.script = [Delivery(S.FAILED, 'protocol mismatch suspected')]
        result = await self.pair()
        self.assertEqual((result.exit, result.result), (EXIT_NOT_DELIVERED, 'not_delivered'))
        pair = next(iter(self.store.pairs.values()))
        self.assertEqual(result.text, f'Not paired: your first message #1 to Codex task "Fix login bug" was not '
                                      f'delivered (protocol mismatch suspected), so the pair was ended.\n'
                                      'NEXT: tell the user, or try once more later.')
        self.assertEqual((pair.state, pair.ended_by), ('ended', 'relay'))
        self.assertEqual(self.notices(pair), [])                  # the CLI told the starter; the target never heard
        self.assertIsNone(self.live_pair())

    async def test_a_first_message_failing_later_ends_the_pair_with_one_note_to_the_starter(self):
        self.codex.status[CODEX_ID] = Readiness.BUSY
        await self.pair()
        pair = self.live_pair()
        self.codex.script = [Delivery(S.FAILED, 'Codex refused the turn: invalid-request')]
        self.idle(CODEX)
        await self.settle()
        self.assertEqual((pair.state, pair.ended_by), ('ended', 'relay'))
        [notice] = self.notices(pair)
        self.assertEqual(notice.recipient, CLAUDE)
        self.assertEqual(self.claude.text_of(notice.id),
                         f'From Spark Session Relay [notice · pair {pair.short_id}]: Spark Session Relay ended the conversation: your first '
                         'message #1 was not delivered (Codex refused the turn: invalid-request).')
        self.assertEqual([n[0] for n in self.notes], ['Spark Session Relay: new conversation', 'Spark Session Relay: conversation ended'])
        self.discovery.sessions.append(claude_session(CLAUDE_2, title='Rival session', pid=4300))
        rival = Caller(CLAUDE, CLAUDE_2, 'Rival session', 1112)
        self.assertEqual((await self.pair(rival)).result, 'delivered')     # the target is free again at once

    async def test_a_repeated_req_id_returns_the_original_result_without_a_second_pair(self):
        first = await self.pair(req_id='r-1')
        again = await self.pair(req_id='r-1')
        self.assertEqual((again.exit, again.result, again.text), (first.exit, first.result, first.text))
        self.assertEqual((len(self.store.pairs), len(self.codex.sent)), (1, 1))


class NativeQueuePairTests(ServiceCase):
    async def test_queueable_task_can_pair_and_sender_sees_queue_acceptance(self):
        from spark_session_relay.model import CODEX_QUEUE_ACCEPTED

        self.task.held = False
        self.task.queueable = True
        self.codex.script = [Delivery(S.DELIVERED, CODEX_QUEUE_ACCEPTED)]
        result = await self.pair()
        self.assertEqual(result.exit, EXIT_OK)
        self.assertIn('accepted by', result.text)
        self.assertIn('queue', result.text)
        status = await self.call(self.from_claude, 'status')
        self.assertIn('accepted by the Codex queue', status.text)


# ---- send ---------------------------------------------------------------------------------------

class SendTests(ServiceCase):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        await self.pair()
        self.p = self.live_pair()

    async def test_the_partner_replies_and_it_is_delivered(self):
        result = await self.send(self.from_codex)
        self.assertEqual(result.text, 'Message #2 delivered to Claude session "Claude login work".\n'
                                      'NEXT: end your turn; the reply arrives as a new message.')
        [(endpoint, msg_id, text)] = self.claude.sent
        self.assertEqual(endpoint, CLAUDE_ID)
        self.assertEqual(text.split('\n', 1), [envelope.title(CODEX, 'Fix login bug', self.p,
                                                              self.store.messages[msg_id].created_at, 2), REPLY])

    async def test_each_first_outcome_maps_to_its_exit_code(self):
        self.idle(CODEX)
        cases = ((Delivery(S.HELD, 'holding'), EXIT_NOT_DELIVERED, 'held'),
                 (Delivery(S.UNCERTAIN, 'no reply'), EXIT_UNCERTAIN, 'uncertain'),
                 (Delivery(S.REFUSED, 'the Claude session refused it'), EXIT_NOT_DELIVERED, 'not_delivered'),
                 (Delivery(S.FAILED, 'Codex refused the turn: x'), EXIT_NOT_DELIVERED, 'not_delivered'),
                 (Delivery(S.DELIVERED), EXIT_OK, 'delivered'))
        for n, (delivery, exit_code, code) in enumerate(cases):
            with self.subTest(code):
                self.codex.script = [delivery]
                self.idle(CODEX)
                result = await self.send(body=f'{REPLY} ({n})')
                self.assertEqual((result.exit, result.result), (exit_code, code))
                if delivery.state is S.FAILED:
                    self.assertIn('was not delivered (Codex refused the turn: x)', result.text)

    async def test_a_busy_partner_means_waiting(self):
        result = await self.send(body=REPLY)                  # Codex is still in the turn the first message began
        self.assertEqual((result.exit, result.result, result.data['state']), (EXIT_OK, 'waiting', 'queued'))

    async def test_the_cli_stops_waiting_while_the_write_is_in_progress(self):
        self.service.confirm_window, self.service.cli_wait_slack = 0.05, 0
        self.idle(CODEX)
        self.codex.deliver_gate = asyncio.Event()
        result = await self.send()
        self.assertEqual((result.exit, result.result, result.data['state']), (EXIT_OK, 'waiting', 'dispatching'))
        self.assertIn('still being delivered', result.text)
        self.codex.deliver_gate.set()

    async def test_refusals(self):
        self.assertEqual((await self.send(body='')).result, 'empty')
        result = await self.send(body='x' * (BODY_MAX_BYTES + 1))
        self.assertEqual(result.result, 'too_large')
        self.assertIn(f'/tmp/spark-session-relay/{self.p.id}/', result.text)
        self.paths.pause_flag.touch()
        self.assertEqual((await self.send()).result, 'paused')
        self.paths.pause_flag.unlink()
        stranger = Caller(CODEX, CODEX_3, 'Other task', 4444)
        self.assertEqual((await self.send(stranger)).result, 'not_paired')
        await self.call(self.from_claude, 'end')
        result = await self.send(self.from_codex)
        self.assertEqual((result.exit, result.result), (EXIT_RULES, 'pair_ended'))

    async def test_an_exact_repeat_within_five_minutes_is_not_sent(self):
        self.idle(CODEX)
        first = await self.send()
        self.idle(CODEX)
        self.clock.t += 120
        again = await self.send()
        self.assertEqual((again.exit, again.result, again.data['duplicate']), (EXIT_OK, 'delivered', True))
        self.assertTrue(again.text.startswith('Not sent again: it repeats your message #2 from 2 min ago.\n'
                                              'Message #2 delivered'))
        self.assertEqual(len(self.messages(self.p)), 2)
        self.clock.t += DUP_WINDOW_S
        self.idle(CODEX)
        later = await self.send()
        self.assertEqual((later.result, later.data['seq']), ('delivered', 3))
        self.assertEqual(first.data['seq'], 2)

    async def test_a_repeat_of_a_message_that_was_not_delivered_is_sent(self):
        self.idle(CODEX)
        self.codex.script = [Delivery(S.FAILED, 'Codex refused the turn: x')]
        self.assertEqual((await self.send()).result, 'not_delivered')
        self.idle(CODEX)
        self.assertEqual((await self.send()).result, 'delivered')

    async def test_a_repeated_req_id_returns_the_messages_state_now(self):
        first = await self.send(req_id='r-9')
        self.assertEqual(first.result, 'waiting')
        self.idle(CODEX)
        await self.settle()
        again = await self.send(req_id='r-9')
        self.assertEqual(again.result, 'delivered')
        self.assertEqual(len(self.messages(self.p)), 2)

    async def test_a_req_id_from_another_caller_is_not_a_replay(self):
        await self.send(req_id='r-7')
        result = await self.send(self.from_codex, req_id='r-7')
        self.assertEqual(result.data['seq'], 3)

    async def test_a_replayed_refusal_is_not_evaluated_again(self):
        self.paths.pause_flag.touch()
        self.assertEqual((await self.send(req_id='r-5')).result, 'paused')
        self.paths.pause_flag.unlink()
        self.assertEqual((await self.send(req_id='r-5')).result, 'paused')


# ---- manual receipt -----------------------------------------------------------------------------

class ReceiveTests(ServiceCase):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        await self.pair(self.from_codex, target=CLAUDE_ID)
        self.pair_row = self.live_pair()
        self.codex.status[CODEX_ID] = Readiness.CLOSED

    async def test_paired_codex_collects_and_acknowledges_one_message(self):
        self.assertEqual((await self.send()).result, 'waiting')
        other = Caller(CODEX, CODEX_2, 'Other task', 5555)
        for caller in (other, self.from_claude):
            result = await self.call(caller, 'receive')
            self.assertNotIn(REPLY, result.text)
            self.assertNotEqual(result.exit, EXIT_OK)
        result = await self.call(self.from_codex, 'receive')
        self.assertEqual(result.result, 'collected')
        self.assertEqual(result.data['seq'], 2)
        self.assertIn(REPLY, result.text)
        self.assertEqual(self.messages(self.pair_row)[-1].state, S.QUEUED)
        again = await self.call(self.from_codex, 'receive')
        self.assertEqual(again, result)
        self.idle(CODEX)
        await self.settle()
        self.assertFalse(self.codex.sent)
        for _ in range(2):
            ack = await self.call(self.from_codex, 'receive', ack=2)
            self.assertEqual(ack.result, 'acknowledged')
        self.assertEqual((await self.call(self.from_codex, 'receive')).result, 'empty')
        self.assertEqual(self.messages(self.pair_row)[-1].state, S.DELIVERED)

    async def test_cannot_acknowledge_uncollected_message(self):
        await self.send()
        result = await self.call(self.from_codex, 'receive', ack=2)
        self.assertEqual(result.exit, EXIT_RULES)
        self.assertNotIn(REPLY, result.text)
        self.assertEqual(self.messages(self.pair_row)[-1].state, S.QUEUED)
        self.idle(CODEX)
        await self.settle()
        self.assertTrue(self.codex.sent)

    async def test_a_second_reply_stays_unclaimed_until_read(self):
        await self.send()
        await self.call(self.from_codex, 'receive')
        await self.send(body='One more reply')
        self.assertEqual((await self.call(self.from_codex, 'receive', ack=3)).exit, EXIT_RULES)
        self.assertEqual((await self.call(self.from_codex, 'receive')).data['seq'], 2)
        await self.call(self.from_codex, 'receive', ack=2)
        second = await self.call(self.from_codex, 'receive')
        self.assertEqual(second.data['seq'], 3)
        self.assertIn('One more reply', second.text)

    async def test_restart_restores_only_an_exact_copy_of_an_uncollected_reply(self):
        await self.send()
        msg_id = self.messages(self.pair_row)[-1].id
        await self.dispatcher.stop()
        reopened = Store(self.paths, clock=self.clock)
        reopened.open()
        self.dispatcher = Dispatcher(reopened, {CLAUDE: self.claude, CODEX: self.codex}, sleep=self.clock.sleep)
        with self.assertRaises(ValueError):
            self.dispatcher.restore_queued(msg_id, REPLY + ' changed')
        self.dispatcher.restore_queued(msg_id, REPLY)
        self.dispatcher.recover()
        msg, text = self.dispatcher.collect_codex(self.pair_row.id)
        self.assertEqual(msg.id, msg_id)
        self.assertIn(REPLY, text)
        with self.assertRaises(ValueError):
            self.dispatcher.restore_queued(msg_id, REPLY)
        self.assertTrue(self.dispatcher.acknowledge_codex(self.pair_row.id, 2))

    async def test_pause_blocks_collection(self):
        await self.send()
        self.paths.pause_flag.touch()
        result = await self.call(self.from_codex, 'receive')
        self.assertEqual(result.result, 'paused')
        self.assertNotIn(REPLY, result.text)


class EndTests(ServiceCase):
    async def test_end_drops_waiting_messages_and_tells_the_partner(self):
        await self.pair()
        pair = self.live_pair()
        await self.send(body=REPLY)                               # waits: Codex is busy with message #1
        self.claude.status[CLAUDE_ID] = Readiness.BUSY
        await self.send(self.from_codex, body='Codex has a question about the refresh token flow.')
        result = await self.call(self.from_claude, 'end', reason='fix agreed')
        self.assertEqual((result.exit, result.result), (EXIT_OK, 'ended'))
        self.assertEqual(result.text, f'Pair {pair.short_id} with Codex task "Fix login bug" has ended; your partner '
                                      'gets a one-line note.\n'
                                      "Dropped before delivery: yours #2; your partner's #3.\n"
                                      'NEXT: report the outcome to the user.')
        self.assertEqual(result.data, {'pair': pair.short_id, 'dropped': [2, 3]})
        self.assertEqual((pair.state, pair.ended_by, pair.end_reason), ('ended', 'claude', 'fix agreed'))
        [notice] = self.notices(pair)
        self.assertEqual(notice.recipient, CODEX)
        self.idle(CODEX)
        await self.settle()
        self.assertEqual(self.codex.text_of(notice.id),
                         f'From Spark Session Relay [notice · pair {pair.short_id}]: Claude session "Claude login work" ended the '
                         'conversation: «fix agreed».')
        self.assertEqual(self.notes[-1], ('Spark Session Relay: conversation ended',
                                          'Claude "Claude login work" ↔ Codex "Fix login bug" · ended by Claude'))

    async def test_either_side_may_end_and_ending_twice_is_harmless(self):
        await self.pair()
        result = await self.call(self.from_codex, 'end')
        self.assertEqual(result.result, 'ended')
        self.assertNotIn('Dropped', result.text)
        again = await self.call(self.from_claude, 'end')
        self.assertEqual((again.exit, again.result), (EXIT_OK, 'already_ended'))
        self.assertIn('ended by your partner', again.text)
        stranger = Caller(CODEX, CODEX_3, 'Other task', 4444)
        result = await self.call(stranger, 'end')
        self.assertEqual((result.exit, result.result), (EXIT_RULES, 'not_paired'))


# ---- whoami / status ----------------------------------------------------------------------------

class ReadTests(ServiceCase):
    async def test_whoami(self):
        result = await self.call(self.from_claude, 'whoami')
        self.assertEqual(result.text, 'You are Claude session "Claude login work". You are not in a pair.\n'
                                      'NEXT: run spark-session-relay find to choose a partner.')
        await self.pair()
        pair = self.live_pair()
        self.paths.pause_flag.touch()
        result = await self.call(self.from_codex, 'whoami')
        self.assertEqual(result.text.splitlines()[0], f'You are Codex task "Fix login bug". Partner: Claude session '
                                                      f'"Claude login work" (pair {pair.short_id}, started by your '
                                                      'partner).')
        self.assertIn(f'{self.paths.shared_tmp_root / pair.id}/', result.text)
        self.assertIn('Note: The user has paused Spark Session Relay.', result.text)
        self.assertEqual(result.data, {'side': 'codex', 'title': 'Fix login bug', 'pair': pair.short_id,
                                       'pair_state': 'active'})

    async def test_status_shows_the_partner_and_the_last_message(self):
        self.assertEqual((await self.call(self.from_claude, 'status')).result, 'not_paired')
        await self.pair()
        pair = self.live_pair()
        await self.send(body=REPLY)                               # waits behind Codex's turn
        result = await self.call(self.from_claude, 'status')
        self.assertEqual(result.text, 'You are Claude session "Claude login work". You have 1 direct partner.\n'
                                      f'Partner: Codex task "Fix login bug" (pair {pair.short_id}).\n'
                                      'Your last message #2: waiting for your partner to be free.\n'
                                      'Awaiting Codex reply to #1.\n'
                                      f'#2 · waiting {result.data["message"]["seconds"]}s (busy)\n'
                                      'NEXT: to wait for the reply, end your turn; it arrives as a new message.')
        self.assertEqual(result.data['message']['waiting'], 'busy')
        self.assertEqual(result.data['last'], 'queued')
        self.assertIn('You have not sent a message in this pair.', (await self.call(self.from_codex, 'status')).text)
        await self.call(self.from_codex, 'end')
        result = await self.call(self.from_claude, 'status')
        self.assertIn('has ended (ended by your partner)', result.text)
        self.assertIn('Your last message #2: not delivered (the pair ended before it was delivered).', result.text)


# ---- find ---------------------------------------------------------------------------------------

class FindTests(ServiceCase):
    async def test_claude_lists_reachable_codex_tasks_on_screen_first(self):
        self.codex.task_list.insert(0, codex_task(CODEX_3, title='Release notes', cwd='/home/demo/docs'))
        self.codex.task_list.append(codex_task(CODEX_2, title='Closed task', held=False))
        result = await self.call(self.from_claude, 'find')
        self.assertEqual(result.text.splitlines()[:3], [
            'Codex tasks you can reach (2):',
            f'1. "Fix login bug" · id {CODEX_ID} · folder ~/work/app · ON SCREEN now · not paired',
            f'2. "Release notes" · id {CODEX_3} · folder ~/docs · not paired'])
        self.assertIn('if the user named one in this request and exactly one matches, pair with it', result.text.splitlines()[-1])
        self.assertEqual(result.data, {'reachable': 2, 'closed': 0})

    async def test_codex_lists_claude_sessions_with_who_they_are_paired_with(self):
        self.discovery.sessions.append(claude_session(CLAUDE_2, title='Docs work', cwd='/home/demo/docs', pid=4300))
        await self.pair()
        result = await self.call(self.from_codex, 'find')
        self.assertIn(f'1. "Claude login work" · id {CLAUDE_ID} · folder ~/work/app · paired with you', result.text)
        self.assertIn(f'2. "Docs work" · id {CLAUDE_2} · folder ~/docs · not paired', result.text)
        self.codex.task_list.append(codex_task(CODEX_3, title='Release notes'))
        other = Caller(CODEX, CODEX_3, 'Release notes', 4444)
        result = await self.call(other, 'find')
        self.assertIn('paired with Codex task "Fix login bug"', result.text)

    async def test_zero_matches_still_lists_everything_reachable(self):
        result = await self.call(self.from_claude, 'find', query='payroll')
        self.assertTrue(result.text.startswith('Nothing reachable matches "payroll"; every Codex task you can reach '
                                               'is listed instead.'), result.text)
        self.assertIn('Fix login bug', result.text)
        self.codex.task_list.clear()
        result = await self.call(self.from_claude, 'find')
        self.assertIn('No Codex task is reachable right now.', result.text)
        self.assertIn('suggest they open a new Codex task in the Codex app', result.text)

    async def test_all_needs_a_query_and_adds_closed_matches(self):
        self.assertEqual((await self.call(self.from_claude, 'find', all=True)).result, 'usage')
        self.codex.task_list.append(codex_task(CODEX_2, title='Login cleanup', held=False))
        result = await self.call(self.from_claude, 'find', query='login', all=True)
        self.assertIn(f'- "Login cleanup" · id {CODEX_2} · folder ~/work/app · closed: the user must open it', result.text)
        self.discovery.saved.append(saved_claude_session('local_old', title='Old login work', cwd='/home/demo/old'))
        result = await self.call(self.from_codex, 'find', query='login', all=True)
        self.assertIn('- "Old login work" · id local_old · folder ~/old · closed: the user must open it', result.text)


# ---- admin --------------------------------------------------------------------------------------

class AdminTests(ServiceCase):
    async def test_list_end_and_end_all(self):
        await self.pair()
        pair = self.live_pair()
        listing = await self.call(self.admin, 'admin', action='list')
        self.assertEqual(listing.text.splitlines()[:3], [
            'Spark Session Relay is running.', 'Pairs (1):',
            f'{pair.short_id} · Claude "Claude login work" ↔ Codex "Fix login bug" · started by Claude · under 1 min ago'])
        result = await self.call(self.admin, 'admin', action='end', pair=pair.short_id)
        self.assertEqual((result.exit, result.result), (EXIT_OK, 'ended'))
        self.assertEqual((pair.ended_by, pair.end_reason), ('user', ''))
        self.assertEqual({n.recipient for n in self.notices(pair)}, {CLAUDE, CODEX})
        self.idle()
        await self.settle()
        self.assertTrue(self.claude.text_of(self.notices(pair, CLAUDE)[0].id).endswith('The user ended the conversation.'))
        self.assertEqual((await self.call(self.admin, 'admin', action='end', pair=pair.short_id)).result, 'already_ended')
        self.assertEqual((await self.call(self.admin, 'admin', action='list')).text.splitlines()[1], 'No pairs.')
        self.make_pair()
        result = await self.call(self.admin, 'admin', action='end-all')
        self.assertEqual((result.result, result.data), ('ended_all', {'ended': 1}))

    async def test_unknown_or_ambiguous_pair_codes_and_actions(self):
        self.assertEqual((await self.call(self.admin, 'admin', action='end', pair='zzzz')).result, 'no_pair')
        self.assertEqual((await self.call(self.admin, 'admin', action='end', pair='ab')).result, 'usage')
        self.assertEqual((await self.call(self.admin, 'admin', action='explode')).result, 'usage')
        for _ in range(17):                                       # 17 pairs share some first hex digit
            self.make_pair(claude_id=f'local_{uuid.uuid4()}', codex_id=str(uuid.uuid4()))
        digits = [p.id[0] for p in self.store.pairs.values()]
        shared = max(set(digits), key=digits.count)
        with mock.patch('spark_session_relay.service.PAIR_PREFIX_MIN', 1):
            self.assertEqual((await self.call(self.admin, 'admin', action='end', pair=shared)).result, 'ambiguous')

    async def test_pause_refuses_sends_and_holds_deliveries_until_resume(self):
        await self.pair()
        self.assertEqual((await self.call(self.admin, 'admin', action='pause')).result, 'paused')
        self.assertTrue(self.paths.pause_flag.exists())
        self.assertEqual((await self.send(self.from_codex)).result, 'paused')
        self.assertTrue(self.service.snapshot()['relay']['paused'])
        self.assertEqual((await self.call(self.admin, 'admin', action='resume')).result, 'resumed')
        self.assertFalse(self.paths.pause_flag.exists())
        self.assertEqual((await self.send(self.from_codex)).result, 'delivered')

    async def test_agents_may_list_but_not_pause_resume_or_end(self):
        await self.pair()
        pair = self.live_pair()
        stranger = Caller(None, None, 'admin', 4444, agent_like=True)     # under an unrecognised agent runtime
        for caller in (self.from_claude, self.from_codex, stranger):
            for action, extra in (('resume', {}), ('pause', {}), ('end', {'pair': pair.short_id}), ('end-all', {})):
                with self.subTest(caller=caller.title, action=action):
                    result = await self.call(caller, 'admin', action=action, **extra)
                    self.assertEqual((result.exit, result.result), (EXIT_NOT_ALLOWED, 'not_allowed'))
            listing = await self.call(caller, 'admin', action='list')
            self.assertEqual((listing.exit, listing.result), (EXIT_OK, 'list'))
            self.assertIn("the user's commands", listing.text.splitlines()[-1])
        self.assertEqual((pair.state, self.paths.pause_flag.exists()), ('active', False))
        self.assertEqual((await self.call(stranger, 'whoami')).result, 'not_allowed')


# ---- native SendMessage replies -----------------------------------------------------------------

class NativeReplyTests(ServiceCase):
    async def test_a_native_reply_is_forwarded_like_a_send(self):
        await self.pair()
        await self.service.on_native_reply(self.me, 'native-1', REPLY)
        pair = self.live_pair()
        reply = self.messages(pair)[-1]
        self.assertEqual((reply.sender, reply.body, reply.reported), (CLAUDE, REPLY, True))
        self.idle(CODEX)
        await self.settle()
        self.assertIs(reply.state, S.DELIVERED)
        await self.service.on_native_reply(self.me, 'native-1', REPLY + ' again')     # the same frame twice
        self.assertEqual(len(self.messages(pair)), 2)

    async def test_a_native_reply_repeating_a_recent_send_is_not_sent_twice(self):
        await self.pair()
        await self.send(body=REPLY)
        await self.service.on_native_reply(self.me, 'native-2', REPLY)
        self.assertEqual(len(self.messages(self.live_pair())), 2)

    async def test_a_refused_native_reply_gets_a_short_note(self):
        await self.pair()
        pair = self.live_pair()
        self.claude.turn_on_delivery = False
        await self.service.on_native_reply(self.me, 'native-3', '   ')
        await self.call(self.from_codex, 'end')
        await self.service.on_native_reply(self.me, 'native-4', REPLY)
        notes = [n for n in self.notices(pair, CLAUDE) if n.notice_kind == 'not_delivered']
        self.assertEqual(len(notes), 2)
        await self.settle()
        self.assertEqual(self.claude.text_of(notes[0].id),
                         f'From Spark Session Relay [notice · pair {pair.short_id}]: Your message to Codex task "Fix login bug" '
                         'was not delivered (it was empty). Tell the user, or try once more later.')
        self.assertIn('(the pair has ended)', self.claude.text_of(notes[1].id))

    async def test_a_native_reply_from_a_never_paired_session_is_dropped(self):
        with self.assertLogs('spark_session_relay.service', 'INFO'):
            await self.service.on_native_reply(self.me, 'native-5', REPLY)
        self.assertEqual(self.store.messages, {})


# ---- the entry point ----------------------------------------------------------------------------

class HandleTests(ServiceCase):
    async def test_usage_errors_name_the_installed_command(self):
        missing = await self.call(self.from_claude, 'pair', body=LONG)
        self.assertIn('spark-session-relay find', missing.text)
        short = await self.call(self.admin, 'admin', action='end', pair='a')
        self.assertIn('spark-session-relay admin list', short.text)

    async def test_unknown_op_and_bad_args(self):
        self.assertEqual((await self.call(self.from_claude, 'extend')).result, 'usage')
        self.assertEqual((await self.call(self.from_claude, 'history')).result, 'usage')
        result = await self.service.handle(self.from_claude, 'send', ['not', 'a', 'dict'], None)
        self.assertEqual((result.exit, result.result), (EXIT_RULES, 'usage'))
        result = await self.call(self.from_claude, 'send', body=42)
        self.assertEqual((result.exit, result.result), (EXIT_RULES, 'usage'))

    async def test_state_changes_call_on_change(self):
        changes = []
        self.service.on_change = lambda: changes.append(1)
        await self.call(self.from_claude, 'whoami')
        self.assertEqual(changes, [])
        await self.pair()
        self.assertEqual(len(changes), 1)
        await self.service.tick()
        self.assertEqual(len(changes), 2)

    async def test_agent_ops_need_an_agent_caller(self):
        result = await self.call(self.admin, 'send', body=LONG)
        self.assertEqual((result.exit, result.result), (EXIT_NOT_ALLOWED, 'not_allowed'))

    async def test_an_internal_error_is_exit_5_without_leaking_details(self):
        def boom(*args, **kwargs):
            raise RuntimeError('secret body text')
        self.discovery.live_sessions = boom
        with self.assertLogs('spark_session_relay.service', 'ERROR') as logs:
            result = await self.call(self.from_codex, 'find')
        self.assertEqual((result.exit, result.result), (EXIT_UNAVAILABLE, 'error'))
        self.assertNotIn('secret body text', result.text + '\n'.join(logs.output))


# ---- board snapshot -----------------------------------------------------------------------------

class SnapshotTests(ServiceCase):
    async def test_snapshot_has_exactly_the_board_schema_and_titles_only(self):
        self.discovery.sessions.append(claude_session(CLAUDE_2, title='Docs work', pid=4300))
        self.codex.task_list.append(codex_task(CODEX_3, title='Spare task'))
        await self.call(self.from_claude, 'find')                 # refreshes the board's Codex list
        await self.pair(body=LONG + ' /home/demo/secret')
        pair = self.live_pair()
        self.assertEqual(self.service.snapshot(), {
            'relay': {'version': VERSION, 'up_since': 1000.0, 'paused': False, 'degraded': None},
            'claude_inbox': {'configured': 'open', 'reason': '',
                             'scope_note': 'open for ALL Claude sessions (user setting)'},
            'codex': {'reachable': True, 'warning': None, 'queue_only': False},
            'pairs': [{'short': pair.short_id, 'claude': 'Claude login work', 'codex': 'Fix login bug',
                       'started_by': 'claude', 'since': 1000.0, 'attention': None, 'waiting_for': ['codex']}]})
        text = repr(self.service.snapshot())
        for secret in (pair.id, CLAUDE_ID, CODEX_ID, '/home', LONG, 'Docs work', 'Spare task'):
            self.assertNotIn(secret, text)

    async def test_standalone_link_clears_pending_reply_on_delivery(self):
        await self.pair()
        self.assertEqual(self.service.snapshot()['pairs'][0]['waiting_for'], ['codex'])
        await self.send(self.from_codex)
        self.assertFalse(self.service.snapshot()['pairs'][0].get('waiting_for'))

    async def test_unset_inbox_depends_on_the_session(self):
        self.discovery.policy = {'value': 'hold', 'source': 'default', 'reason': 'unspecified'}
        self.assertEqual(self.service.snapshot()['claude_inbox']['configured'], 'conditional')

    async def test_a_closed_or_unreadable_inbox_setting_and_a_codex_warning(self):
        self.discovery.policy = {'value': 'hold', 'source': 'user', 'reason': 'explicit hold'}
        self.codex.version['warning'] = 'Codex updated — next delivery re-verifies'
        snap = self.service.snapshot()
        self.assertEqual(snap['claude_inbox'], {'configured': 'closed', 'reason': 'explicit hold',
                                                'scope_note': ''})
        self.assertEqual(snap['codex'], {'reachable': True, 'queue_only': False, 'warning': 'Codex updated — next delivery re-verifies'})

        def broken(session):
            raise OSError('unreadable')
        self.discovery.inbox_policy = broken
        self.assertEqual(self.service.snapshot()['claude_inbox']['configured'], 'unknown')

    async def test_ended_pairs_leave_the_board(self):
        await self.pair()
        await self.call(self.from_claude, 'end')
        self.assertEqual(self.service.snapshot()['pairs'], [])


# ---- upkeep -------------------------------------------------------------------------------------

class TickTests(ServiceCase):
    async def test_a_member_gone_for_good_ends_the_pair_and_the_other_side_is_told(self):
        for gone, told in ((CLAUDE, CODEX), (CODEX, CLAUDE)):
            with self.subTest(gone=gone):
                pair = self.make_pair()
                (self.discovery if gone is CLAUDE else self.codex).gone.add(pair.endpoint(gone).id)
                await self.service.tick()
                self.assertEqual((pair.state, pair.ended_by, pair.end_reason), ('ended', 'relay', GONE))
                [notice] = self.notices(pair)
                self.assertIs(notice.recipient, told)
                self.discovery.gone.clear()
                self.codex.gone.clear()
        both = self.make_pair()
        self.discovery.gone.add(CLAUDE_ID)
        self.codex.gone.add(CODEX_ID)
        await self.service.tick()
        self.assertEqual((both.state, self.notices(both)), ('ended', []))

    async def test_nothing_ends_because_of_time_or_a_closed_member(self):
        await self.pair()
        pair = self.live_pair()
        self.discovery.sessions.clear()                           # The user closed the Claude session
        self.task.held = False                                    # and the Codex task
        self.clock.t += 30 * 86400
        for _ in range(3):
            await self.service.tick()
        self.assertEqual(pair.state, 'active')

    async def test_tick_resubmits_a_message_left_without_a_worker(self):
        pair = self.make_pair()
        msg = self.store.accept(new_message(pair, CLAUDE, LONG))      # journaled, but never submitted
        await self.service.tick()
        await self.settle()
        self.assertIs(msg.state, S.DELIVERED)

    async def test_tick_rebuilds_the_shared_folder_writes_the_cache_and_survives_errors(self):
        await self.pair()
        pair = self.live_pair()
        shutil.rmtree(self.paths.shared_tmp_root)                 # a reboot empties /tmp
        self.codex.tasks_error = OSError('ipc down')

        def broken(thread_id):
            raise RuntimeError('sqlite exploded')
        self.codex.gone_for_good = broken
        with self.assertLogs('spark_session_relay.service', 'WARNING') as logs:
            await self.service.tick()
        self.assertTrue((self.paths.shared_tmp_root / pair.id).is_dir())
        self.assertTrue(self.paths.cache_file.exists())
        self.assertIn('RuntimeError', '\n'.join(logs.output))
        self.assertEqual(pair.state, 'active')

    async def test_the_board_list_is_refreshed_every_few_ticks_or_for_a_new_viewer(self):
        def refreshes():
            return [c for c in self.codex.tasks_calls if c == (None, False)]
        viewers = [0]
        self.service.viewers = lambda: viewers[0]
        await self.service.tick()
        self.assertEqual(len(refreshes()), 1)
        for _ in range(CODEX_REFRESH_TICKS - 1):
            await self.service.tick()
        self.assertEqual(len(refreshes()), 1)
        await self.service.tick()
        self.assertEqual(len(refreshes()), 2)
        viewers[0] = 1                                            # a board tab connected
        await self.service.tick()
        self.assertEqual(len(refreshes()), 3)

    async def test_upkeep_finishes_when_codex_hangs(self):
        self.assertEqual(self.service.readiness_timeout, READINESS_TIMEOUT_S)
        self.service.readiness_timeout = 0.05
        self.codex.tasks_gate = asyncio.Event()                   # never set
        with self.assertLogs('spark_session_relay.service', 'WARNING') as logs:
            await asyncio.wait_for(self.service.tick(), 3)
        self.assertIn('TimeoutError', '\n'.join(logs.output))
        self.assertTrue(self.paths.cache_file.exists())


# ---- after a restart ----------------------------------------------------------------------------

class RestartTests(ServiceCase):
    async def restart(self):
        await self.dispatcher.stop()
        self.store = Store(self.paths, clock=self.clock)
        self.store.open()
        self.dispatcher = Dispatcher(self.store, {CLAUDE: self.claude, CODEX: self.codex}, sleep=self.clock.sleep)
        self.service = RelayService(self.paths, self.store, self.dispatcher, self.discovery, self.codex,
                                    clock=self.clock, notifier=lambda title, body: None)
        self.dispatcher.recover()

    async def test_a_repeat_is_still_caught_from_the_journaled_fingerprint(self):
        await self.pair()
        await self.restart()
        self.idle(CODEX)
        result = await self.send(body=LONG)
        self.assertEqual((result.result, result.data['duplicate'], result.data['seq']), ('delivered', True, 1))
        self.assertEqual(len(self.codex.sent), 1)

    async def test_a_first_message_lost_at_a_restart_ends_the_pair(self):
        self.codex.status[CODEX_ID] = Readiness.BUSY
        await self.pair()
        pair = self.live_pair()
        await self.restart()
        pair = self.store.pairs[pair.id]
        self.assertEqual((pair.state, pair.ended_by), ('ended', 'relay'))
        self.assertIn(RESTARTED, pair.end_reason)
        [notice] = self.notices(pair)
        self.assertIs(notice.recipient, CLAUDE)
        self.assertEqual(self.messages(pair)[0].body, '')         # the text was in memory only


if __name__ == '__main__':
    unittest.main()
