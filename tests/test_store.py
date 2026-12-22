"""Tests for spark_session_relay.store: journal files, the fold, and the Store (events only, never message text)."""
import dataclasses
import hashlib
import json
import os
import stat
import tempfile
import unittest
import uuid
from pathlib import Path

from spark_session_relay.config import DUP_WINDOW_S
from spark_session_relay.model import NOT_DELIVERED_STATES, Endpoint, Message, MsgState, Pair, Side
from spark_session_relay.store import (Store, StoreCorrupt, append_event, atomic_json_write, fold, message_from_json,
                           message_to_json, pair_from_json, pair_to_json, read_events)
from tests.fakes import test_paths


class Clock:
    def __init__(self, t=1000.0):
        self.t = t

    def __call__(self):
        return self.t


def mode(path):
    return stat.S_IMODE(os.stat(path).st_mode)


def make_pair(pid='p1', claude_id='local_c1', codex_id='thread-1', created_at=1000.0):
    return Pair(id=pid, created_at=created_at, initiator=Side.CLAUDE,
                claude=Endpoint(Side.CLAUDE, claude_id, 'Claude task', '/work/app'),
                codex=Endpoint(Side.CODEX, codex_id, 'Codex task', '/work/app'))


def make_msg(pair_id='p1', sender=Side.CLAUDE, body='a reasonably long message body', kind='message',
             req_id=None, recipient=None):
    return Message(id=str(uuid.uuid4()), uuid=str(uuid.uuid4()), pair_id=pair_id, seq=0, sender=sender,
                   recipient=recipient or make_pair().other(sender), kind=kind, body=body,
                   sha256=hashlib.sha256(body.encode()).hexdigest(), req_id=req_id, created_at=0.0)


def make_notice(pair_id='p1', to=Side.CLAUDE, kind='not_delivered', about=None):
    msg = make_msg(pair_id, None, body=f'From Spark Session Relay [notice · pair p1]: {kind}', kind='notice', recipient=to)
    msg.notice_kind, msg.about_id = kind, about
    return msg


def ev(t, name, **fields):
    return {'t': t, 'ev': name, **fields}


def created(pair, req_id=None):
    return ev(pair.created_at, 'pair_created', pair=pair_to_json(pair), req_id=req_id)


def accepted(msg, seq, t):
    msg.seq, msg.created_at = seq, t
    return ev(t, 'msg_accepted', msg=message_to_json(msg))


def state(msg, new, t, detail='', info=None):
    return ev(t, 'msg_state', id=msg.id, state=new.value, detail=detail, info=info or {})


def snapshot(store):
    return ({pid: pair_to_json(p) for pid, p in store.pairs.items()},
            {mid: message_to_json(m) for mid, m in store.messages.items()})


class TempDirCase(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.dir = Path(tmp.name)


class TestAtomicJsonWrite(TempDirCase):
    def test_writes_private_file_and_replaces_it(self):
        path = self.dir / 'snap.json'
        atomic_json_write(path, {'a': 1})
        atomic_json_write(path, {'b': [1, 2]})
        self.assertEqual(json.loads(path.read_text()), {'b': [1, 2]})
        self.assertEqual(mode(path), 0o600)
        self.assertEqual(os.listdir(self.dir), ['snap.json'])

    def test_failed_write_keeps_old_file_and_leaves_no_temp_file(self):
        path = self.dir / 'snap.json'
        atomic_json_write(path, {'a': 1})
        with self.assertRaises(TypeError):
            atomic_json_write(path, {'bad': object()})
        self.assertEqual(json.loads(path.read_text()), {'a': 1})
        self.assertEqual(os.listdir(self.dir), ['snap.json'])


class TestAppendAndRead(TempDirCase):
    def setUp(self):
        super().setUp()
        self.path = self.dir / 'p1.jsonl'
        self.e1 = ev(1.0, 'msg_reported', id='m1')
        self.e2 = ev(2.0, 'msg_reported', id='m2')

    def test_append_creates_private_newline_terminated_lines(self):
        append_event(self.path, self.e1)
        append_event(self.path, self.e2)
        data = self.path.read_bytes()
        self.assertTrue(data.endswith(b'\n'))
        self.assertEqual(data.count(b'\n'), 2)
        self.assertEqual(mode(self.path), 0o600)
        self.assertEqual(read_events(self.path), [self.e1, self.e2])

    def test_append_tightens_an_existing_loose_file(self):
        self.path.write_text('')
        os.chmod(self.path, 0o644)
        append_event(self.path, self.e1)
        self.assertEqual(mode(self.path), 0o600)

    def test_round_trip_keeps_unicode_and_lone_surrogates(self):
        event = ev(1.0, 'pair_ended', by='user', reason='hé \U0001F680 \udc80 "q" \n end')
        append_event(self.path, event)
        self.assertEqual(read_events(self.path), [event])

    def test_missing_file_reads_as_empty(self):
        self.assertEqual(read_events(self.dir / 'nope.jsonl'), [])

    def test_blank_lines_are_ignored(self):
        self.path.write_text('\n' + json.dumps(self.e1) + '\n  \n' + json.dumps(self.e2) + '\n\n')
        self.assertEqual(read_events(self.path), [self.e1, self.e2])

    def test_torn_last_line_is_skipped_and_counted_without_content(self):
        self.path.write_text(json.dumps(self.e1) + '\n{"t": 2.0, "ev": "msg_state", "detail": "SECRET-TEXT')
        with self.assertLogs('spark_session_relay.store', 'WARNING') as logs:
            self.assertEqual(read_events(self.path), [self.e1])
        output = '\n'.join(logs.output)
        self.assertIn('1 torn line', output)
        self.assertNotIn('SECRET-TEXT', output)

    def test_nul_padding_after_power_loss_is_a_torn_last_line(self):
        self.path.write_bytes(json.dumps(self.e1).encode() + b'\n' + b'\x00' * 64)
        with self.assertLogs('spark_session_relay.store', 'WARNING'):
            self.assertEqual(read_events(self.path), [self.e1])

    def test_malformed_middle_line_raises_store_corrupt_without_content(self):
        self.path.write_text(json.dumps(self.e1) + '\n{"SECRET-TEXT\n' + json.dumps(self.e2) + '\n')
        with self.assertRaises(StoreCorrupt) as cm:
            read_events(self.path)
        self.assertIn('p1.jsonl', cm.exception.reason)
        self.assertIn('line 2', cm.exception.reason)
        self.assertNotIn('SECRET-TEXT', cm.exception.reason)

    def test_non_object_middle_line_raises_store_corrupt(self):
        self.path.write_text(json.dumps(self.e1) + '\n[1, 2]\n' + json.dumps(self.e2) + '\n')
        with self.assertRaises(StoreCorrupt):
            read_events(self.path)

    def test_append_after_torn_line_moves_it_aside(self):
        fragment = b'{"t": 2.0, "ev": "msg_sta'
        self.path.write_bytes(json.dumps(self.e1).encode() + b'\n' + fragment)
        with self.assertLogs('spark_session_relay.store', 'WARNING') as logs:
            append_event(self.path, self.e2)
        self.assertNotIn('msg_sta', '\n'.join(logs.output))
        self.assertEqual(read_events(self.path), [self.e1, self.e2])   # no malformed middle line left
        torn = self.path.with_name('p1.jsonl.torn')
        self.assertEqual(torn.read_bytes(), fragment + b'\n')
        self.assertEqual(mode(torn), 0o600)

    def test_append_after_a_file_that_is_only_a_torn_line(self):
        self.path.write_bytes(b'{"t": 1.0, "ev": "pair_cre')
        with self.assertLogs('spark_session_relay.store', 'WARNING'):
            append_event(self.path, self.e2)
        self.assertEqual(read_events(self.path), [self.e2])

    def test_append_terminates_a_complete_record_missing_its_newline(self):
        self.path.write_text(json.dumps(self.e1))
        append_event(self.path, self.e2)
        self.assertEqual(read_events(self.path), [self.e1, self.e2])
        self.assertFalse(self.path.with_name('p1.jsonl.torn').exists())


class TestJsonCodec(unittest.TestCase):
    def test_pair_round_trip_is_json_native_and_exact(self):
        pair = make_pair()
        pair.state, pair.ended_at, pair.ended_by, pair.end_reason, pair.seq = 'ended', 5.0, 'user', 'done', 7
        data = pair_to_json(pair)
        self.assertEqual(json.loads(json.dumps(data)), data)
        self.assertEqual(data['initiator'], 'claude')
        self.assertEqual(data['codex']['side'], 'codex')
        self.assertEqual(pair_from_json(json.loads(json.dumps(data))), pair)

    def test_message_json_never_holds_the_text(self):
        msg = make_msg(body='SECRET-BODY-TEXT', req_id='r1')
        data = message_to_json(msg)
        self.assertNotIn('body', data)
        self.assertNotIn('SECRET-BODY-TEXT', json.dumps(data))
        self.assertEqual(data['sha256'], msg.sha256)

    def test_message_round_trip_comes_back_without_its_text(self):
        msg = make_msg(req_id='r1')
        msg.state, msg.detail, msg.reported, msg.state_at = MsgState.HELD, 'held', True, 3.5
        notice = make_notice(to=Side.CODEX, kind='restart', about=msg.id)
        for original in (msg, notice):
            data = message_to_json(original)
            self.assertEqual(json.loads(json.dumps(data)), data)
            self.assertEqual(message_from_json(json.loads(json.dumps(data))), dataclasses.replace(original, body=''))
        self.assertIsNone(message_to_json(notice)['sender'])
        self.assertEqual(message_to_json(msg)['state'], 'held')

    def test_message_from_json_ignores_unknown_keys_and_any_body(self):
        msg = make_msg()
        data = dict(message_to_json(msg), future_field=1, body='never read back')
        self.assertEqual(message_from_json(data), dataclasses.replace(msg, body=''))


class TestFold(unittest.TestCase):
    def test_no_events(self):
        self.assertEqual(fold([]), (None, {}))

    def test_seq_is_the_highest_assigned_and_bodies_are_empty(self):
        pair, a, n, b = make_pair(), make_msg(), make_notice(), make_msg(sender=Side.CODEX)
        folded, messages = fold([created(pair), accepted(a, 1, 1001.0), accepted(n, 2, 1002.0),
                                 accepted(b, 3, 1003.0)])
        self.assertEqual(folded.seq, 3)
        self.assertEqual(list(messages), [a.id, n.id, b.id])
        self.assertEqual({m.body for m in messages.values()}, {''})
        self.assertEqual(messages[n.id].notice_kind, 'not_delivered')

    def test_journaled_seq_is_ignored_at_creation(self):
        pair = make_pair()
        pair.seq = 9
        self.assertEqual(fold([created(pair)])[0].seq, 0)

    def test_state_detail_and_state_time(self):
        msg = make_msg()
        _, messages = fold([created(make_pair()), accepted(msg, 1, 1001.0),
                            state(msg, MsgState.REFUSED, 1002.5, 'inbox refused', {'turn_id': 't1'})])
        folded = messages[msg.id]
        self.assertEqual((folded.state, folded.detail, folded.state_at), (MsgState.REFUSED, 'inbox refused', 1002.5))

    def test_msg_target_records_nothing_in_memory(self):
        msg = make_msg()
        events = [created(make_pair()), accepted(msg, 1, 1001.0), state(msg, MsgState.DISPATCHING, 1002.0)]
        before = message_to_json(fold(events)[1][msg.id])
        after = fold(events + [ev(1003.0, 'msg_target', id=msg.id, info={'pid': 42})])[1][msg.id]
        self.assertEqual(message_to_json(after), before)

    def test_reported_flag(self):
        msg = make_msg()
        events = [created(make_pair()), accepted(msg, 1, 1001.0)]
        self.assertFalse(fold(events)[1][msg.id].reported)
        self.assertTrue(fold(events + [ev(1002.0, 'msg_reported', id=msg.id)])[1][msg.id].reported)

    def test_pair_ended(self):
        folded = fold([created(make_pair()), ev(1050.0, 'pair_ended', by='relay', reason='archived')])[0]
        self.assertEqual((folded.state, folded.ended_at, folded.ended_by, folded.end_reason),
                         ('ended', 1050.0, 'relay', 'archived'))

    def test_unknown_or_missing_event_type_raises(self):
        for bad in (ev(1001.0, 'msg_queued', id='x'), ev(1001.0, 'streak', value=1),
                    ev(1001.0, 'budget_extended', by='codex', n=20, budget=60),
                    ev(1001.0, 'pair_state', state='dormant', unreachable_since={}), {'t': 1001.0},
                    {'t': 1001.0, 'ev': 7}):
            with self.subTest(bad=bad):
                with self.assertRaises(StoreCorrupt) as cm:
                    fold([created(make_pair()), bad])
                self.assertIn('event 2', cm.exception.reason)

    def test_structural_errors_raise(self):
        pair, msg = make_pair(), make_msg()
        other = make_msg(pair_id='p2')
        good = [created(pair), accepted(msg, 1, 1001.0)]
        cases = {
            'event before pair_created': [ev(1.0, 'msg_reported', id=msg.id)],
            'state for an unknown message': [created(pair), state(make_msg(), MsgState.QUEUED, 2.0)],
            'second pair_created': [created(pair), created(pair)],
            'message accepted twice': good + [accepted(msg, 2, 1002.0)],
            'message of another pair': [created(pair), accepted(other, 1, 1001.0)],
            'missing field': good + [ev(1002.0, 'msg_state', state='queued')],
            'missing time': good + [{'ev': 'msg_reported', 'id': msg.id}],
            'bad message state': good + [ev(1002.0, 'msg_state', id=msg.id, state='lost', detail='', info={})],
            'info not an object': good + [ev(1002.0, 'msg_state', id=msg.id, state='queued', detail='', info=[1])],
            'target for an unknown message': good + [ev(1002.0, 'msg_target', id='nope', info={'pid': 1})],
            'target info not an object': good + [ev(1002.0, 'msg_target', id=msg.id, info=['pid'])],
            'event not an object': [created(pair), ['msg_reported']],
        }
        for name, events in cases.items():
            with self.subTest(name):
                with self.assertRaises(StoreCorrupt):
                    fold(events)


class StoreCase(TempDirCase):
    def setUp(self):
        super().setUp()
        self.paths = test_paths(self.dir)
        self.clock = Clock()
        self.store = self.reopen()

    def reopen(self):
        store = Store(self.paths, clock=self.clock)
        store.open()
        return store

    def lines(self, pair_id='p1'):
        return read_events(self.store.journal_path(pair_id))


class TestStoreWrites(StoreCase):
    def test_open_creates_private_dirs(self):
        for d in (self.paths.state_dir, self.paths.journal_dir, self.paths.logs_dir):
            self.assertEqual(mode(d), 0o700, d)

    def test_open_tightens_loose_dirs(self):
        os.chmod(self.paths.state_dir, 0o755)
        os.chmod(self.paths.journal_dir, 0o755)
        self.reopen()
        self.assertEqual(mode(self.paths.state_dir), 0o700)
        self.assertEqual(mode(self.paths.journal_dir), 0o700)

    def test_create_pair_journals_and_starts_seq_at_zero(self):
        pair = make_pair()
        pair.seq = 9
        result = self.store.create_pair(pair, 'req-1')
        self.assertIs(result, pair)
        self.assertIs(self.store.pairs['p1'], pair)
        self.assertEqual(pair.seq, 0)
        self.assertEqual(self.lines(), [ev(1000.0, 'pair_created', pair=pair_to_json(pair), req_id='req-1')])
        self.assertEqual(mode(self.store.journal_path('p1')), 0o600)

    def test_create_pair_rejects_duplicate_and_unsafe_ids(self):
        self.store.create_pair(make_pair(), None)
        with self.assertRaises(ValueError):
            self.store.create_pair(make_pair(), None)
        for bad in ('../evil', 'a/b', '', '.hidden'):
            with self.subTest(bad=bad):
                with self.assertRaises(ValueError):
                    self.store.journal_path(bad)
                with self.assertRaises(ValueError):
                    self.store.create_pair(make_pair(bad), None)
        self.assertFalse((self.paths.state_dir / 'evil.jsonl').exists())

    def test_accept_assigns_seq_and_time_and_keeps_the_text_in_memory_only(self):
        pair = self.store.create_pair(make_pair(), None)
        self.clock.t = 1005.0
        first = make_msg(body='first message text')
        result = self.store.accept(first)
        self.assertIs(result, first)
        self.assertIs(self.store.messages[first.id], first)
        self.assertEqual((first.seq, first.created_at, first.state, first.body),
                         (1, 1005.0, MsgState.ACCEPTED, 'first message text'))
        self.clock.t = 1010.0
        second = self.store.accept(make_msg(sender=Side.CODEX))
        self.assertEqual((second.seq, pair.seq), (2, 2))
        self.assertEqual(self.lines()[-1], ev(1010.0, 'msg_accepted', msg=message_to_json(second)))
        self.assertNotIn('body', self.lines()[-1]['msg'])

    def test_accept_rejects_unknown_pair_and_reused_id(self):
        with self.assertRaises(KeyError):
            self.store.accept(make_msg(pair_id='nope'))
        self.store.create_pair(make_pair(), None)
        msg = self.store.accept(make_msg())
        clone = make_msg()
        clone.id = msg.id
        with self.assertRaises(ValueError):
            self.store.accept(clone)
        self.assertEqual(self.store.pairs['p1'].seq, 1)

    def test_accept_notice_on_an_ended_pair(self):
        self.store.create_pair(make_pair(), None)
        self.store.end_pair('p1', 'claude', 'done')
        notice = self.store.accept(make_notice(to=Side.CODEX, kind='ended'))
        self.assertEqual(notice.seq, 1)

    def test_set_state_records_info_as_json(self):
        self.store.create_pair(make_pair(), None)
        msg = self.store.accept(make_msg())
        self.clock.t = 1020.0
        result = self.store.set_state(msg.id, MsgState.DELIVERED, 'written', {'turn_id': 't1', 'path': Path('/x')})
        self.assertIs(result, msg)
        self.assertEqual((msg.state, msg.detail, msg.state_at), (MsgState.DELIVERED, 'written', 1020.0))
        self.assertEqual(self.lines()[-1]['info'], {'turn_id': 't1', 'path': '/x'})
        self.store.set_state(msg.id, 'failed', None)                # plain strings are accepted too
        self.assertEqual((msg.state, msg.detail), (MsgState.FAILED, ''))

    def test_set_target_is_journaled_only_during_a_write(self):
        self.store.create_pair(make_pair(), None)
        msg = self.store.accept(make_msg(sender=Side.CODEX))
        with self.assertRaises(ValueError):
            self.store.set_target(msg.id, {'pid': 1})
        self.clock.t = 1010.0
        self.store.set_state(msg.id, MsgState.DISPATCHING)
        self.clock.t = 1011.0
        self.assertIs(self.store.set_target(msg.id, {'pid': 42, 'proc_start': '5000', 'socket': Path('/s')}), msg)
        self.assertEqual(self.lines()[-1], ev(1011.0, 'msg_target', id=msg.id,
                                              info={'pid': 42, 'proc_start': '5000', 'socket': '/s'}))
        self.assertEqual((msg.state, msg.state_at), (MsgState.DISPATCHING, 1010.0))     # not a new state
        self.assertIs(self.reopen().messages[msg.id].state, MsgState.DISPATCHING)

    def test_mark_reported_is_journaled_once(self):
        self.store.create_pair(make_pair(), None)
        msg = self.store.accept(make_msg())
        self.store.mark_reported(msg.id)
        self.store.mark_reported(msg.id)
        self.assertTrue(msg.reported)
        self.assertEqual([e['ev'] for e in self.lines()], ['pair_created', 'msg_accepted', 'msg_reported'])

    def test_end_pair_is_idempotent(self):
        pair = self.store.create_pair(make_pair(), None)
        self.clock.t = 1300.0
        self.assertIs(self.store.end_pair('p1', 'codex', 'done'), pair)
        self.clock.t = 1400.0
        self.store.end_pair('p1', 'user', 'admin')
        self.assertEqual((pair.state, pair.ended_at, pair.ended_by, pair.end_reason),
                         ('ended', 1300.0, 'codex', 'done'))
        self.assertEqual([e['ev'] for e in self.lines()], ['pair_created', 'pair_ended'])

    def test_event_lines_have_the_contract_shape(self):
        s = self.store
        s.create_pair(make_pair(), 'r1')
        msg = s.accept(make_msg())
        s.set_state(msg.id, MsgState.DISPATCHING, 'x', {'target': 't'})
        s.set_target(msg.id, {'pid': 1})
        s.mark_reported(msg.id)
        s.end_pair('p1', 'claude', 'done')
        self.assertEqual([(e['ev'], sorted(e)) for e in self.lines()], [
            ('pair_created', ['ev', 'pair', 'req_id', 't']),
            ('msg_accepted', ['ev', 'msg', 't']),
            ('msg_state', ['detail', 'ev', 'id', 'info', 'state', 't']),
            ('msg_target', ['ev', 'id', 'info', 't']),
            ('msg_reported', ['ev', 'id', 't']),
            ('pair_ended', ['by', 'ev', 'reason', 't']),
        ])
        self.assertEqual(self.lines()[2]['state'], 'dispatching')


class TestNoMessageText(StoreCase):
    """The event log holds events only; message text lives in memory and in each app's records."""

    MARKERS = ('ZEBRA-ALPHA', 'QUOKKA-BRAVO', 'OKAPI-CHARLIE')
    TEXTS = ('ZEBRA-ALPHA message text', 'QUOKKA-BRAVO reply\ntext', 'From Spark Session Relay [notice · pair p1]: OKAPI-CHARLIE')

    def test_no_text_reaches_any_file_and_a_reopened_store_has_empty_bodies(self):
        s = self.store
        s.create_pair(make_pair(), 'req-1')
        first = s.accept(make_msg(body=self.TEXTS[0], req_id='req-1'))
        reply = s.accept(make_msg(sender=Side.CODEX, body=self.TEXTS[1]))
        notice = make_notice(to=Side.CLAUDE, about=reply.id)
        notice.body = self.TEXTS[2]
        s.accept(notice)
        s.set_state(first.id, MsgState.DISPATCHING)
        s.set_target(first.id, {'pid': 42})
        s.set_state(first.id, MsgState.DELIVERED)
        s.mark_reported(first.id)
        s.set_state(reply.id, MsgState.REFUSED, 'inbox refused')
        s.end_pair('p1', 'claude', 'done')
        s.write_cache()
        self.assertEqual([m.body for m in s.messages_for('p1')], list(self.TEXTS))     # live: in memory
        files = [f for f in self.paths.state_dir.rglob('*') if f.is_file()]
        self.assertEqual({f.name for f in files}, {'p1.jsonl', 'pairs.json'})
        for f in files:
            data = f.read_bytes()
            for marker in self.MARKERS:
                self.assertNotIn(marker.encode(), data, f.name)
        reopened = self.reopen()
        self.assertEqual([m.body for m in reopened.messages_for('p1')], ['', '', ''])
        self.assertEqual([m.sha256 for m in reopened.messages_for('p1')], [first.sha256, reply.sha256, notice.sha256])
        self.assertEqual(reopened.messages[notice.id].about_id, reply.id)


class TestStoreRestart(StoreCase):
    def build_history(self):
        s = self.store
        s.create_pair(make_pair('p1'), 'req-pair')
        a = s.accept(make_msg(req_id='req-pair'))
        self.clock.t = 1010.0
        s.set_state(a.id, MsgState.QUEUED, 'partner busy')
        s.set_state(a.id, MsgState.DISPATCHING)
        s.set_target(a.id, {'pid': 42})
        s.mark_reported(a.id)
        s.set_state(a.id, MsgState.DELIVERED)
        self.clock.t = 1015.0
        b = s.accept(make_msg(sender=Side.CODEX, body='ok', req_id='req-b'))
        s.set_state(b.id, MsgState.REFUSED, 'inbox refused')
        s.accept(make_notice(to=Side.CODEX, kind='not_delivered', about=b.id))
        self.clock.t = 1030.0
        s.create_pair(make_pair('p2', 'local_c2', 'thread-2', created_at=1030.0), None)
        s.accept(make_msg(pair_id='p2'))
        s.end_pair('p2', 'user', 'admin end')
        return a, b

    def test_restart_rebuilds_identical_state_without_the_text(self):
        a, b = self.build_history()
        before = snapshot(self.store)
        reopened = self.reopen()
        self.assertEqual(snapshot(reopened), before)
        self.assertEqual({m.body for m in reopened.messages.values()}, {''})
        p1 = reopened.pairs['p1']
        self.assertEqual((p1.seq, p1.state), (3, 'active'))
        self.assertEqual(reopened.pairs['p2'].state, 'ended')
        self.assertTrue(reopened.messages[a.id].reported)
        self.assertEqual(reopened.find_req('req-pair').id, a.id)
        self.assertEqual(reopened.find_req('req-b').id, b.id)

    def test_seq_resumes_after_restart(self):
        self.build_history()
        reopened = self.reopen()
        self.assertEqual(reopened.accept(make_msg()).seq, 4)

    def test_torn_last_line_survives_restart_and_later_appends(self):
        self.store.create_pair(make_pair(), None)
        msg = self.store.accept(make_msg())
        with open(self.store.journal_path('p1'), 'ab') as f:
            f.write(b'{"t": 1001.0, "ev": "msg_state", "id": "')
        with self.assertLogs('spark_session_relay.store', 'WARNING') as logs:
            reopened = self.reopen()
            self.assertEqual(reopened.messages[msg.id].state, MsgState.ACCEPTED)
            reopened.set_state(msg.id, MsgState.QUEUED)
        self.assertTrue(any('p1.jsonl.torn' in line for line in logs.output))
        again = self.reopen()                       # must not see a malformed middle line now
        self.assertEqual(again.messages[msg.id].state, MsgState.QUEUED)

    def test_malformed_middle_line_makes_open_fail(self):
        self.store.create_pair(make_pair(), None)
        path = self.store.journal_path('p1')
        with open(path, 'a') as f:
            f.write('not json\n')
        self.store.accept(make_msg())
        with self.assertRaises(StoreCorrupt) as cm:
            self.reopen()
        self.assertIn('p1.jsonl', cm.exception.reason)

    def test_unknown_event_makes_open_fail(self):
        self.store.create_pair(make_pair(), None)
        append_event(self.store.journal_path('p1'), ev(1001.0, 'notice_pending', id='x'))
        with self.assertRaises(StoreCorrupt) as cm:
            self.reopen()
        self.assertIn('p1.jsonl', cm.exception.reason)
        self.assertIn('notice_pending', cm.exception.reason)

    def test_journal_holding_only_a_torn_pair_created_is_ignored(self):
        path = self.paths.journal_dir / 'p9.jsonl'
        path.write_bytes(b'{"t": 1.0, "ev": "pair_created", "pa')
        with self.assertLogs('spark_session_relay.store', 'WARNING') as logs:
            reopened = self.reopen()
        self.assertEqual(reopened.pairs, {})
        self.assertTrue(any('no complete pair_created' in line for line in logs.output))

    @unittest.skipIf(os.geteuid() == 0, 'root can read a mode-000 file')
    def test_unreadable_journal_makes_open_fail(self):
        self.store.create_pair(make_pair(), None)
        os.chmod(self.store.journal_path('p1'), 0)
        with self.assertRaises(StoreCorrupt) as cm:
            self.reopen()
        self.assertIn('unreadable', cm.exception.reason)

    def test_journal_name_must_match_its_pair(self):
        self.store.create_pair(make_pair(), None)
        os.rename(self.store.journal_path('p1'), self.paths.journal_dir / 'p2.jsonl')
        with self.assertRaises(StoreCorrupt):
            self.reopen()

    def test_stray_files_in_the_journal_dir_are_ignored(self):
        self.store.create_pair(make_pair(), None)
        (self.paths.journal_dir / '.p1.jsonl').write_text('junk')
        (self.paths.journal_dir / 'notes.txt').write_text('junk')
        self.assertEqual(list(self.reopen().pairs), ['p1'])

    def test_same_message_id_in_two_journals_is_corrupt(self):
        self.store.create_pair(make_pair('p1'), None)
        self.store.create_pair(make_pair('p2', 'local_c2', 'thread-2'), None)
        msg = self.store.accept(make_msg('p1'))
        twin = message_to_json(msg)
        twin['pair_id'] = 'p2'
        append_event(self.store.journal_path('p2'), ev(1001.0, 'msg_accepted', msg=twin))
        with self.assertRaises(StoreCorrupt):
            self.reopen()

    def test_open_twice_does_not_duplicate(self):
        self.build_history()
        before = snapshot(self.store)
        self.store.open()
        self.assertEqual(snapshot(self.store), before)
        self.assertEqual(len(self.store.messages_for('p1')), 3)


class TestStoreQueries(StoreCase):
    def test_active_pair_for(self):
        s = self.store
        self.assertIsNone(s.active_pair_for('local_c1'))
        p1 = s.create_pair(make_pair('p1'), None)
        self.assertIs(s.active_pair_for('local_c1'), p1)
        self.assertIs(s.active_pair_for('thread-1'), p1)
        s.end_pair('p1', 'claude', 'done')
        self.assertIsNone(s.active_pair_for('local_c1'))
        self.assertIsNone(s.active_pair_for('thread-1'))
        p2 = s.create_pair(make_pair('p2', created_at=2000.0), None)
        self.assertIs(s.active_pair_for('local_c1'), p2)
        self.assertIsNone(s.active_pair_for('someone-else'))

    def test_latest_pair_for(self):
        s = self.store
        self.assertIsNone(s.latest_pair_for('local_c1'))
        s.create_pair(make_pair('p1', created_at=1000.0), None)
        s.end_pair('p1', 'claude', 'done')
        p2 = s.create_pair(make_pair('p2', codex_id='thread-2', created_at=2000.0), None)
        s.end_pair('p2', 'relay', 'archived')
        s.create_pair(make_pair('p3', claude_id='local_c9', created_at=1500.0), None)
        self.assertIs(s.latest_pair_for('local_c1'), p2)
        self.assertEqual(s.latest_pair_for('thread-1').id, 'p3')
        self.assertIsNone(s.latest_pair_for('nobody'))

    def test_messages_for_in_seq_order(self):
        s = self.store
        s.create_pair(make_pair('p1'), None)
        s.create_pair(make_pair('p2', 'local_c2', 'thread-2'), None)
        for _ in range(3):
            s.accept(make_msg('p1'))
        s.accept(make_msg('p2'))
        self.assertEqual([m.seq for m in s.messages_for('p1')], [1, 2, 3])
        self.assertEqual([m.pair_id for m in s.messages_for('p2')], ['p2'])
        self.assertEqual(s.messages_for('nope'), [])

    def test_find_req(self):
        s = self.store
        pair = s.create_pair(make_pair(), 'req-1')
        self.assertIs(s.find_req('req-1'), pair)
        first = s.accept(make_msg(req_id='req-1'))
        self.assertIs(s.find_req('req-1'), first)          # the pair op's first message wins
        other = s.accept(make_msg(req_id='req-2'))
        self.assertIs(s.find_req('req-2'), other)
        s.create_pair(make_pair('p2', 'local_c2', 'thread-2'), 'req-3')
        for missing in ('nope', None, ''):
            self.assertIsNone(s.find_req(missing))
        reopened = self.reopen()
        self.assertEqual(reopened.find_req('req-1').id, first.id)
        self.assertEqual(reopened.find_req('req-3').id, 'p2')

    def test_find_duplicate(self):
        s = self.store
        s.create_pair(make_pair(), None)
        original = s.accept(make_msg(body='same body'))
        sha = original.sha256
        self.assertIs(s.find_duplicate('p1', Side.CLAUDE, sha, 1000.0 + DUP_WINDOW_S), original)
        self.assertIsNone(s.find_duplicate('p1', Side.CLAUDE, sha, 1000.0 + DUP_WINDOW_S + 0.01))
        self.assertIsNone(s.find_duplicate('p1', Side.CODEX, sha, 1001.0))
        self.assertIsNone(s.find_duplicate('p1', Side.CLAUDE, 'f' * 64, 1001.0))
        self.assertIsNone(s.find_duplicate('p2', Side.CLAUDE, sha, 1001.0))
        s.set_state(original.id, MsgState.DELIVERED)
        self.assertIs(s.find_duplicate('p1', Side.CLAUDE, sha, 1001.0), original)
        self.clock.t = 1100.0
        repeat = s.accept(make_msg(body='same body'))
        self.assertIs(s.find_duplicate('p1', Side.CLAUDE, sha, 1101.0), repeat)       # most recent
        s.set_state(repeat.id, MsgState.FAILED, 'gone')
        self.assertIs(s.find_duplicate('p1', Side.CLAUDE, sha, 1101.0), original)
        notice = s.accept(make_notice())
        self.assertIsNone(s.find_duplicate('p1', None, notice.sha256, 1101.0))
        self.assertEqual(self.reopen().find_duplicate('p1', Side.CLAUDE, sha, 1101.0).id, original.id)

    def test_not_delivered_states_are_never_duplicates(self):
        for new in NOT_DELIVERED_STATES:
            with self.subTest(state=new.value):
                s = self.store
                pid = f'p-{new.value}'
                s.create_pair(make_pair(pid, f'c-{new.value}', f't-{new.value}'), None)
                msg = s.accept(make_msg(pid, body='body'))
                s.set_state(msg.id, new)
                self.assertIsNone(s.find_duplicate(pid, Side.CLAUDE, msg.sha256, 1001.0))

    def test_write_cache(self):
        s = self.store
        s.create_pair(make_pair('p2', 'local_c2', 'thread-2', created_at=2000.0), None)
        s.create_pair(make_pair('p1'), None)
        s.accept(make_msg('p1', body='TOP SECRET BODY'))
        self.clock.t = 3000.0
        s.write_cache()
        text = self.paths.cache_file.read_text()
        data = json.loads(text)
        self.assertEqual(mode(self.paths.cache_file), 0o600)
        self.assertEqual(data['written_at'], 3000.0)
        self.assertEqual([p['id'] for p in data['pairs']], ['p1', 'p2'])
        self.assertEqual(data['pairs'][0]['seq'], 1)
        self.assertNotIn('TOP SECRET BODY', text)


if __name__ == '__main__':
    unittest.main()
