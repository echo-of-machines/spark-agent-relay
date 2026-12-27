"""Gate G2 script: engine mode against tests/fake_claude_engine.py, desktop mode against a fake
Desktop session, and the frame/receipt/transcript helpers. Hermetic: temp trees and sockets only."""
import json
import os
import shlex
import socket
import sys
import tempfile
import threading
import time
import unittest
import uuid
from pathlib import Path
from unittest import mock

from gates import g2_claude_accept_probe as g2
from gates.common import GateFailed
from spark_agent_relay.config import RECEIPT_WAIT_S
from tests.fakes import add_claude_session, append_transcript_row, make_file, test_paths, transcript_file

FAKE_ENGINE = Path(__file__).with_name('fake_claude_engine.py')


def is_uuid4(text):
    return len(text) == 36 and text.count('-') == 4 and uuid.UUID(text).version == 4


# Transcript rows as the engine writes them (spikes S3 and S8), for the gate's own delivery check.
def peer_row(msg_id, *, session_id='', content='relay text'):
    """S3: the user row an idle session writes for a delivered peer message (top-level origin)."""
    return {'type': 'user', 'message': {'role': 'user', 'content': content}, 'uuid': str(uuid.uuid4()),
            'sessionId': session_id, 'origin': {'kind': 'peer', 'from': 'uds:/r.sock', 'msg_id': msg_id}}


def absorbed_rows(msg_id, frame_uuid, *, session_id='', content='relay text'):
    """S8: a peer message taken into a running turn: a queued_command attachment, then a queue 'remove' row."""
    origin = {'kind': 'peer', 'from': 'uds:/r.sock', 'msg_id': msg_id}
    attachment = {'type': 'attachment', 'uuid': str(uuid.uuid4()), 'sessionId': session_id,
                  'attachment': {'type': 'queued_command', 'prompt': content, 'source_uuid': frame_uuid,
                                 'commandMode': 'prompt', 'origin': origin, 'isMeta': True}}
    remove = {'type': 'queue-operation', 'operation': 'remove', 'sessionId': session_id, 'content': content,
              'reason': 'absorbed_mid_turn', 'commandUuid': frame_uuid}
    return [attachment, remove]


def enqueue_row(content, *, session_id=''):
    """S8: the text-only row a session writes when it queues a peer message. Never a delivery."""
    return {'type': 'queue-operation', 'operation': 'enqueue', 'sessionId': session_id, 'content': content}


class TempTree(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.paths = test_paths(self.tmp.name)
        self.results = self.root / 'results'
        self.lines = []

    def saved(self):
        line = [x for x in self.lines if x.startswith('Saved: ')][-1]
        return Path(line.removeprefix('Saved: '))

    def set_user(self, value):
        make_file(self.paths.claude_user_settings, json.dumps({'model': 'opus', 'crossSessionInbound': value}))


# -- engine mode -------------------------------------------------------------------------------

class EngineMode(TempTree):
    def setUp(self):
        super().setUp()
        self.work = self.root / 'work'
        self.work.mkdir()
        self.exe = self.paths.claude_engine_root / '2.1.288' / 'abc123' / 'claude'
        make_file(self.exe, f'#!/bin/sh\nexec {shlex.quote(sys.executable)} {shlex.quote(str(FAKE_ENGINE))} "$@"\n')
        self.exe.chmod(0o755)
        self.paths.claude_sessions_dir.mkdir(parents=True)
        self.switches = {'G2_FAKE_HOME': str(self.paths.home), 'G2_FAKE_CC_SOCKS': str(self.paths.cc_socks_dir),
                         'G2_FAKE_HOT_RELOAD': '1', 'G2_FAKE_RELEASE': '0', 'G2_FAKE_IGNORE_USER': '0'}
        patcher = mock.patch.object(g2, 'task_tmp_roots', lambda: [self.root / 'claude-tmp'])
        patcher.start()
        self.addCleanup(patcher.stop)
        (self.root / 'claude-tmp').mkdir()
        self.prompts = []

    def gate(self, *argv, ask=None, **switches):
        with mock.patch.dict(os.environ, {**self.switches, **switches}):
            code = g2.main([*argv, '--results-dir', str(self.results), '--workdir', str(self.work),
                            '--start-timeout', '10', '--before-wait', '5', '--release-wait', '1',
                            '--after-wait', '5'],
                           paths=self.paths, ask=ask or self.no_prompt, out=self.lines.append)
        return code, json.loads(self.saved().read_text())

    def no_prompt(self, text):
        raise AssertionError(f'unexpected prompt: {text}')

    def user_adds_accept(self, text):
        self.prompts.append(text)
        self.set_user('accept')

    def assert_cleaned_up(self, rec):
        def listing(path):
            return sorted(p.name for p in path.iterdir()) if path.exists() else []
        claude = self.paths.home / '.claude'
        for path in (self.paths.claude_sessions_dir, self.paths.cc_socks_dir, self.work, claude / 'projects',
                     claude / 'session-env', self.root / 'claude-tmp'):
            self.assertEqual(listing(path), [], path)
        self.assertTrue(rec['reply_socket_removed'])
        for engine in rec['engines']:
            self.assertTrue(engine['workspace_removed'])
            self.assertEqual(engine['exit_code'], 0)

    def test_self_test_held_then_delivered_with_accept_flag(self):
        self.set_user('hold')
        code, rec = self.gate('--self-test')
        self.assertEqual(code, g2.EXIT_OK)
        self.assertEqual(rec['mode'], 'self-test')
        self.assertEqual(rec['engine']['path'], str(self.exe))
        self.assertIn('--setting-sources', rec['engine']['command_tail'])
        before, after = rec['before'], rec['after']
        self.assertEqual(before['outcome'], 'held')
        self.assertEqual(before['receipts'][0]['status'], 'held')
        self.assertTrue(before['receipts'][0]['relay_would_accept'])
        self.assertLess(before['receipts'][0]['t_s'], RECEIPT_WAIT_S)
        self.assertEqual(before['relay_would_report'], 'held')
        self.assertEqual(before['rows'], [])
        self.assertTrue(is_uuid4(before['msg_id']) and is_uuid4(before['uuid']))
        self.assertEqual(before['sent_text'], g2.gate_text('frame 1', 'PONG1'))
        self.assertEqual(after['outcome'], 'delivered')
        self.assertEqual(after['relay_would_report'], 'delivered')
        self.assertTrue(after['turn_done'])
        self.assertEqual(after['reply']['text'], 'PONG2')
        self.assertEqual(after['rows'][0]['type'], 'user')
        self.assertTrue(after['rows'][0]['delivered'])
        self.assertEqual(after['rows'][0]['id_keys'], ['origin.msg_id'])
        self.assertEqual(after['model_visible'], ['message.content', after['sent_text']])
        self.assertEqual([s['status'] for s in after['status_trace']][:1], ['idle'])
        self.assertTrue(rec['verdict'].startswith('PASS (self-test)'))
        self.assertIn('Frame 1, before: held (the relay would report held)', rec['summary'])
        self.assertEqual([e['label'][:8] for e in rec['engines']], ['engine 1', 'engine 2'])
        self.assertIn({'type': 'result', 'subtype': 'success', 'result': 'PONG2', 'is_error': False},
                      rec['engines'][1]['stdout'])
        self.assert_cleaned_up(rec)

    def test_user_hot_reload_releases_and_delivers(self):
        code, rec = self.gate(ask=self.user_adds_accept, G2_FAKE_RELEASE='1')
        self.assertEqual(code, g2.EXIT_OK)
        self.assertEqual(self.prompts, [g2.USER_PROMPT + ' '])
        self.assertEqual(rec['mode'], 'user')
        self.assertEqual(rec['user_policy_before']['value'], 'hold')
        self.assertEqual(rec['user_policy_after'], {'value': 'accept', 'source': 'user',
                                                    'reason': 'user settings set crossSessionInbound to accept',
                                                    'user_settings': True, 'mode': None})
        self.assertEqual(rec['before']['outcome'], 'held')
        self.assertTrue(rec['release']['released'])
        self.assertIn('delivered', [r['status'] for r in rec['release']['receipts_after_edit']])
        self.assertEqual(rec['after']['outcome'], 'delivered')
        self.assertNotIn('fresh', rec)
        self.assertEqual(len(rec['engines']), 1)
        self.assertIn('hot reload', rec['verdict'])
        self.assertIn('released too', rec['verdict'])
        self.assert_cleaned_up(rec)

    def test_user_no_hot_reload_falls_back_to_fresh_engine(self):
        code, rec = self.gate(ask=self.user_adds_accept, G2_FAKE_HOT_RELOAD='0')
        self.assertEqual(code, g2.EXIT_OK)
        self.assertFalse(rec['release']['released'])
        self.assertEqual(rec['after']['outcome'], 'held')
        self.assertEqual(rec['fresh']['outcome'], 'delivered')
        self.assertEqual(rec['fresh']['reply']['text'], 'PONG3')
        self.assertEqual(len(rec['engines']), 2)
        self.assertTrue(rec['verdict'].startswith('PASS (no hot reload)'))
        self.assertIn('reopens', rec['verdict'])
        self.assert_cleaned_up(rec)

    def test_user_user_setting_ignored_is_fail(self):
        code, rec = self.gate(ask=self.user_adds_accept, G2_FAKE_IGNORE_USER='1')
        self.assertEqual(code, g2.EXIT_OK)
        self.assertEqual(rec['fresh']['outcome'], 'held')
        self.assertTrue(rec['verdict'].startswith('FAIL: accept from user settings is not honoured'))
        self.assert_cleaned_up(rec)

    def test_refuses_when_accept_is_already_set(self):
        self.set_user('accept')
        code, rec = self.gate()
        self.assertEqual(code, g2.EXIT_REFUSED)
        self.assertIn('already in effect', rec['refused'])
        self.assertNotIn('engines', rec)
        self.assertEqual(list(self.paths.claude_sessions_dir.iterdir()), [])

    def test_closed_stdin_at_the_prompt_still_cleans_up(self):
        def eof(_text):
            raise EOFError
        code, rec = self.gate(ask=eof)
        self.assertEqual(code, g2.EXIT_FAILED)
        self.assertIn('EOFError', rec['error'])
        self.assert_cleaned_up(rec)

    def test_ctrl_c_at_the_prompt_still_cleans_up(self):
        def interrupt(_text):
            raise KeyboardInterrupt
        code, rec = self.gate(ask=interrupt)
        self.assertEqual(code, g2.EXIT_INTERRUPTED)
        self.assertTrue(rec['interrupted'])
        self.assert_cleaned_up(rec)

    def test_engine_that_never_binds_is_a_failure(self):
        make_file(self.exe, '#!/bin/sh\nexit 3\n')
        code, rec = self.gate('--self-test')
        self.assertEqual(code, g2.EXIT_FAILED)
        self.assertIn('exited with code 3', rec['error'])
        self.assertEqual(list(self.work.iterdir()), [])


class WaitForUser(unittest.TestCase):
    def test_reprompts_until_accept(self):
        values = iter([{'value': 'hold', 'reason': 'not set'}, {'value': 'accept', 'reason': 'set'}])
        prompts, lines = [], []
        result = g2.wait_for_user(prompts.append, lambda: next(values), lines.append)
        self.assertEqual(result['value'], 'accept')
        self.assertEqual(prompts, [g2.USER_PROMPT + ' '] * 2)
        self.assertTrue(lines[0].startswith('Not yet: not set.'))

    def test_gives_up(self):
        with self.assertRaises(GateFailed):
            g2.wait_for_user(lambda _: None, lambda: {'value': 'hold', 'reason': 'x'}, lambda _: None, tries=2)


# -- desktop mode --------------------------------------------------------------------------------

class DesktopMode(TempTree):
    def setUp(self):
        super().setUp()
        self.received = []

    def session(self, title='relay scratch', pid=None):
        info = add_claude_session(self.paths, pid=pid or os.getpid(), start='777', title=title)
        self.addCleanup(info['socket'].close)
        transcript_file(self.paths, info['session_id'])
        append_transcript_row(self.paths, info['session_id'], {'type': 'user', 'message': {'content': 'older'}})
        return info

    def engine(self, info, mode):
        """Accept one connection on the session socket and play the engine: deliver, hold or stay silent."""
        def run():
            info['socket'].settimeout(5)
            try:
                conn, _ = info['socket'].accept()
            except OSError:
                return
            with conn:
                data = b''
                while not data.endswith(b'\n'):
                    chunk = conn.recv(65536)
                    if not chunk:
                        break
                    data += chunk
                self.received.append(data)
                if not data:
                    return
                frame = json.loads(data)
                sid = info['session_id']
                if mode == 'deliver':
                    content = frame['message']['content']
                    row = peer_row(frame['msg_id'], session_id=sid, content=content)
                    row['rendered'] = [{'content': 'Another Claude session sent a message:\n' + content}]
                    append_transcript_row(self.paths, sid, row)
                    reply = {'role': 'assistant', 'content': [{'type': 'text', 'text': 'G2 OK'}],
                             'stop_reason': 'end_turn'}
                    append_transcript_row(self.paths, sid, {'type': 'assistant', 'message': reply})
                elif mode == 'hold':
                    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as r:
                        r.connect(frame['from'].removeprefix('uds:'))
                        r.sendall(json.dumps({'type': 'control', 'action': 'peer_message_status', 'status': 'held',
                                              'orig_msg_id': frame['msg_id'], 'reason': 'held for approval',
                                              'from': f'uds:{info["socket_path"]}'}).encode() + b'\n')
                time.sleep(0.3)
        thread = threading.Thread(target=run, daemon=True)
        thread.start()
        self.addCleanup(thread.join, 6)
        return thread

    def gate(self, host_id, *extra):
        code = g2.main(['desktop', '--host-session', host_id, '--results-dir', str(self.results),
                        '--idle-wait', '1', '--watch-wait', '3', *extra],
                       paths=self.paths, out=self.lines.append)
        return code, json.loads(self.saved().read_text())

    def test_delivers_and_saves_model_visible_text(self):
        self.set_user('accept')
        info = self.session()
        self.engine(info, 'deliver')
        code, rec = self.gate(info['host_id'])
        self.assertEqual(code, g2.EXIT_OK)
        frame = json.loads(self.received[0])
        self.assertEqual(set(frame), {'type', 'message', 'msg_id', 'uuid', 'session_id', 'from', 'priority'})
        self.assertTrue(is_uuid4(frame['msg_id']) and is_uuid4(frame['uuid']))
        self.assertEqual(frame['session_id'], info['session_id'])
        self.assertTrue(frame['from'].startswith(f'uds:{self.paths.cc_socks_dir}/spark-agent-relay-g2-'))
        self.assertEqual(frame['priority'], 'next')
        self.assertEqual(frame['message']['content'], g2.DESKTOP_TEXT)
        view = rec['frame']
        self.assertEqual(view['outcome'], 'delivered')
        self.assertEqual(view['relay_would_report'], 'delivered')
        self.assertEqual(len(view['rows']), 1)
        self.assertTrue(view['turn_done'])
        self.assertEqual(view['reply'], {'text': 'G2 OK', 'tools': [], 'end_turn': True})
        self.assertIn("(the relay would report delivered); reply: 'G2 OK', tools: []", rec['summary'][0])
        self.assertEqual(rec['model_visible']['source'], 'rendered')
        self.assertTrue(rec['model_visible']['text'].startswith(
            'Another Claude session sent a message:\n[Spark Agent Relay]'))
        text_file = self.saved().with_name(self.saved().stem + '-model-visible.txt')
        self.assertEqual(text_file.read_text(), rec['model_visible']['text'])
        self.assertTrue(self.saved().name.startswith('g2-desktop-'))
        self.assertTrue(rec['verdict'].startswith('PASS'))
        self.assertNotIn('WARNING', rec['verdict'])
        self.assertTrue(rec['reply_socket_removed'])
        self.assertEqual(rec['policy']['value'], 'accept')
        self.assertEqual(rec['transcript_path'], str(transcript_file(self.paths, info['session_id'])))

    def test_no_sign_of_delivery_warns_that_the_relay_would_say_delivered(self):
        self.set_user('accept')
        info = self.session()
        self.engine(info, 'silent')                        # reads the frame, writes nothing, sends no receipt
        code, rec = self.gate(info['host_id'], '--watch-wait', '1')
        self.assertEqual(code, g2.EXIT_OK)
        self.assertEqual(rec['frame']['outcome'], 'no answer')
        self.assertEqual(rec['frame']['relay_would_report'], 'delivered')
        self.assertTrue(rec['verdict'].startswith('NOT DELIVERED: no answer.'))
        self.assertIn("would have reported 'delivered'", rec['verdict'])

    def test_refuses_a_session_not_titled_scratch(self):
        self.set_user('accept')
        info = self.session(title='Scratch notes for the login bug')   # contains 'scratch'
        code, rec = self.gate(info['host_id'])
        self.assertEqual(code, g2.EXIT_REFUSED)
        self.assertIn("is not exactly 'relay scratch'", rec['refused'])
        info['socket'].settimeout(0.2)
        with self.assertRaises(TimeoutError):
            info['socket'].accept()

    def test_refuses_when_inbox_is_predicted_to_hold(self):
        info = self.session()
        code, rec = self.gate(info['host_id'])
        self.assertEqual(code, g2.EXIT_REFUSED)
        self.assertIn('--allow-hold', rec['refused'])
        self.assertEqual(rec['policy']['value'], 'hold')

    def test_allow_hold_records_the_hold_receipt(self):
        info = self.session()
        self.engine(info, 'hold')
        code, rec = self.gate(info['host_id'], '--allow-hold')
        self.assertEqual(code, g2.EXIT_OK)
        self.assertEqual(rec['frame']['outcome'], 'held')
        receipt = rec['frame']['receipts'][0]
        self.assertEqual(receipt['status'], 'held')
        self.assertEqual(receipt['mapped'], 'held')
        self.assertTrue(receipt['relay_would_accept'])
        self.assertEqual(rec['frame']['relay_would_report'], 'held')
        self.assertNotIn('model_visible', rec)
        self.assertTrue(rec['verdict'].startswith('HELD'))
        self.assertNotIn('WARNING', rec['verdict'])

    def test_unknown_session_lists_open_ones(self):
        self.session()
        code, rec = self.gate('local_00000000-0000-4000-8000-000000000000')
        self.assertEqual(code, g2.EXIT_FAILED)
        self.assertIn('"relay scratch"', rec['error'])

    def test_socket_of_another_process_gets_nothing(self):
        self.set_user('accept')
        info = self.session(pid=os.getpid() + 100000)       # the socket is ours, the record says another pid
        self.engine(info, 'deliver')
        code, rec = self.gate(info['host_id'])
        self.assertEqual(code, g2.EXIT_FAILED)
        self.assertIn('nothing sent', rec['error'])
        time.sleep(0.2)
        self.assertEqual(self.received, [b''])


# -- helpers ---------------------------------------------------------------------------------------

class Helpers(TempTree):
    def test_build_frame_shape_and_encoding(self):
        frame, line = g2.build_frame('sid-1', '/run/r.sock', 'café')
        self.assertTrue(is_uuid4(frame['msg_id']) and is_uuid4(frame['uuid']))
        self.assertNotEqual(frame['msg_id'], frame['uuid'])
        self.assertEqual(frame['message'], {'role': 'user', 'content': 'café'})
        self.assertEqual((frame['session_id'], frame['from'], frame['priority']),
                         ('sid-1', 'uds:/run/r.sock', 'next'))
        self.assertTrue(line.endswith(b'\n') and 'café'.encode() in line)
        with self.assertRaises(GateFailed):
            g2.build_frame('s', '/r', 'x' * (600 * 1024))

    def test_gate_texts(self):
        text = g2.gate_text('frame 1', 'PONG1')
        self.assertTrue(text.startswith('[Spark Agent Relay] gate G2 test (frame 1).'))
        self.assertIn('single word PONG1', text)
        self.assertIn('G2 OK', g2.DESKTOP_TEXT)
        for text in (text, g2.DESKTOP_TEXT):
            # Not a relay title line, so the spark-agent-relay skill in the scratch session does not answer it as one.
            self.assertFalse(text.lower().startswith('from spark agent relay'))

    def test_receipt_view_maps_refused_checks_sender_and_times_it(self):
        target = g2.Target(42, None, Path('/s/42.sock'), 'sid', lambda: 'idle')
        ok = {'t': 11.5, 'via': 'reply', 'peer_pid': 42, 'frame': {
              'type': 'control', 'action': 'peer_message_status', 'status': 'expired', 'status_detail': 'refused',
              'orig_msg_id': 'm', 'from': 'uds:/s/42.sock'}}
        view = g2.receipt_view(ok, target, since=10.0)
        self.assertEqual(view['mapped'], 'refused')
        self.assertEqual(view['t_s'], 1.5)
        self.assertTrue(view['relay_would_accept'])
        forged = dict(ok, peer_pid=43)
        self.assertFalse(g2.receipt_view(forged, target, since=10.0)['relay_would_accept'])
        other = {**ok, 'frame': {**ok['frame'], 'orig_msg_id': 'other'}}
        earlier = dict(ok, t=9.0)                                   # before the write: not this frame's
        self.assertEqual(len(g2.receipts_for([ok, other, forged, earlier], 'm', target, since=10.0)), 2)

    def test_relay_result_is_the_first_trusted_receipt_within_the_wait(self):
        def receipt(mapped, t_s, trusted=True):
            return {'mapped': mapped, 't_s': t_s, 'relay_would_accept': trusted}
        self.assertEqual(g2.relay_result([]), 'delivered')          # an accepted message gets no receipt
        self.assertEqual(g2.relay_result([receipt('held', 0.3), receipt('expired', 1.0)]), 'held')
        self.assertEqual(g2.relay_result([receipt('held', 0.3, trusted=False), receipt('refused', 1.0)]), 'refused')
        self.assertEqual(g2.relay_result([receipt('held', RECEIPT_WAIT_S + 0.5)]), 'delivered')   # too late
        self.assertEqual(g2.relay_result([receipt(None, 0.1)]), 'delivered')                       # ignored status

    def test_transcript_watch_delivery_rules(self):
        sid, msg, fu = 'sid-9', str(uuid.uuid4()), str(uuid.uuid4())
        path = append_transcript_row(self.paths, sid, peer_row(msg, session_id=sid))   # before the watch
        watch = g2.TranscriptWatch(self.paths.claude_projects_dir, sid)
        self.assertEqual(watch.rows_with(msg, fu), [])
        append_transcript_row(self.paths, sid, enqueue_row(f'text naming {msg}'))
        self.assertEqual([ok for _, _, ok in watch.rows_with(msg, fu)], [False])
        for row in absorbed_rows(msg, fu, session_id=sid):
            append_transcript_row(self.paths, sid, row)
        self.assertEqual([ok for _, _, ok in watch.rows_with(msg, fu)], [False, True, False])
        with open(path, 'a') as f:
            f.write(json.dumps(peer_row(msg)))                       # no newline yet: not read
        self.assertEqual(len(watch.rows_with(msg, fu)), 3)
        with open(path, 'a') as f:
            f.write('\n')
        self.assertEqual([ok for _, _, ok in watch.rows_with(msg, fu)], [False, True, False, True])

    def test_delivered_row(self):
        msg, fu = str(uuid.uuid4()), str(uuid.uuid4())
        self.assertTrue(g2.delivered_row(peer_row(msg), msg, fu))
        attachment, remove = absorbed_rows(msg, fu)
        self.assertTrue(g2.delivered_row(attachment, msg, fu))
        self.assertTrue(g2.delivered_row({'attachment': {'source_uuid': fu}}, msg, fu))
        self.assertFalse(g2.delivered_row(remove, msg, fu))
        self.assertFalse(g2.delivered_row(enqueue_row(msg), msg, fu))
        self.assertFalse(g2.delivered_row(peer_row(str(uuid.uuid4())), msg, fu))
        self.assertFalse(g2.delivered_row(['not', 'a', 'row'], msg, fu))

    def test_frame_view_outcomes(self):
        target = g2.Target(42, None, Path('/s/42.sock'), 'sid', lambda: 'idle')
        frame = {'msg_id': str(uuid.uuid4()), 'uuid': str(uuid.uuid4())}
        watch = g2.TranscriptWatch(self.paths.claude_projects_dir, 'sid')
        wire = mock.Mock(entries=[])

        def receipt(status, detail=None):
            wire.entries.append({'t': 1.0, 'via': 'reply', 'peer_pid': 42, 'frame': {
                'type': 'control', 'action': 'peer_message_status', 'status': status, 'status_detail': detail,
                'orig_msg_id': frame['msg_id'], 'from': 'uds:/s/42.sock'}})
            view = g2.frame_view(frame, wire, watch, target, since=0.0)
            return view['outcome'], view['relay_would_report']
        view = g2.frame_view(frame, wire, watch, target, since=0.0)
        self.assertEqual((view['outcome'], view['relay_would_report']), ('no answer', 'delivered'))
        self.assertEqual(receipt('held'), ('held', 'held'))
        self.assertEqual(receipt('expired', 'refused'), ('refused', 'held'))
        self.assertEqual(receipt('expired'), ('expired', 'held'))
        append_transcript_row(self.paths, 'sid', peer_row(frame['msg_id'], session_id='sid'))
        view = g2.frame_view(frame, wire, watch, target, since=0.0)
        self.assertEqual(view['outcome'], 'delivered')          # the transcript beats any receipt
        self.assertFalse(view['turn_done'])

    def test_transcript_watch_finds_a_file_created_later(self):
        watch = g2.TranscriptWatch(self.paths.claude_projects_dir, 'sid-new')
        self.assertEqual(watch.offset, 0)
        append_transcript_row(self.paths, 'sid-new', peer_row('m1', session_id='sid-new'))
        self.assertTrue(watch.rows_with('m1', 'u1')[0][2])

    def test_model_visible_prefers_rendered(self):
        row = {'rendered': [{'content': 'A'}, {'content': 'B'}], 'message': {'content': 'C'}}
        self.assertEqual(g2.model_visible(row), ('rendered', 'A\nB'))
        self.assertEqual(g2.model_visible({'message': {'content': 'C'}}), ('message.content', 'C'))
        self.assertEqual(g2.model_visible({'message': {'content': [{'type': 'text', 'text': 'D'}]}}),
                         ('message.content', 'D'))
        self.assertEqual(g2.model_visible({'attachment': {'prompt': 'E'}}), ('attachment.prompt', 'E'))
        self.assertIsNone(g2.model_visible({}))

    def test_row_brief_has_no_content(self):
        rows = absorbed_rows('m', 'u', content='SECRET m u')
        brief = g2.row_brief(rows[0], True, ('m', 'u'))
        self.assertEqual(brief['attachment_type'], 'queued_command')
        self.assertIn('msg_id', brief['origin_keys'])
        self.assertEqual(brief['id_keys'], ['attachment.source_uuid', 'attachment.origin.msg_id'])
        self.assertTrue(brief['delivered'])
        self.assertNotIn('SECRET', json.dumps(brief))
        self.assertEqual(g2.row_brief(rows[1], False, ('m', 'u'))['id_keys'], ['commandUuid'])
        child = {'type': 'attachment', 'parentUuid': 'u', 'attachment': {'type': 'environment'}}
        self.assertEqual(g2.row_brief(child, False, ('m', 'u'))['id_keys'], ['parentUuid'])

    def test_engine_command(self):
        cmd = g2.engine_command('/e/claude', False)
        self.assertEqual(cmd[0], '/e/claude')
        self.assertEqual(cmd[cmd.index('--setting-sources') + 1], 'user')
        self.assertEqual(json.loads(cmd[cmd.index('--settings') + 1]), {'disableAllHooks': True})
        self.assertEqual(cmd[cmd.index('--model') + 1], 'haiku')
        self.assertNotIn('--resume', cmd)
        flagged = g2.engine_command('/e/claude', True)
        self.assertEqual(json.loads(flagged[flagged.index('--settings') + 1]),
                         {'disableAllHooks': True, 'crossSessionInbound': 'accept'})

    def test_scrubbed_env(self):
        env = {'HOME': '/h', 'CLAUDECODE': '1', 'CLAUDE_CODE_SESSION_ID': 's', 'CODEX_THREAD_ID': 't',
               'ANTHROPIC_BASE_URL': 'x', 'MCP_X': 'y', 'PATH': '/bin'}
        with mock.patch.dict(os.environ, env, clear=True):
            self.assertEqual(g2.scrubbed_env({'CLAUDE_CODE_USER_DIALOG_TIMEOUT_MS': '9'}),
                             {'HOME': '/h', 'PATH': '/bin', 'CLAUDE_CODE_USER_DIALOG_TIMEOUT_MS': '9'})

    def test_find_engine_compares_versions_numerically(self):
        for version in ('2.1.99', '2.1.288', '2.1.300'):
            exe = make_file(self.paths.claude_engine_root / version / 'h' / 'claude', 'x')
            if version != '2.1.300':
                exe.chmod(0o755)                     # 2.1.300 is not executable: skipped
        self.assertEqual(g2.find_engine(self.paths), self.paths.claude_engine_root / '2.1.288' / 'h' / 'claude')
        with self.assertRaises(GateFailed):
            g2.find_engine(test_paths(self.root / 'empty'))

    def test_engine_verdict(self):
        v = g2.engine_verdict
        self.assertTrue(v('delivered', None, 'delivered', None, False).startswith('INCONCLUSIVE'))
        self.assertTrue(v('held', None, 'delivered', None, True).startswith('PASS (self-test)'))
        self.assertTrue(v('held', None, 'held', None, True).startswith('FAIL (self-test)'))
        self.assertIn('released too', v('held', True, 'delivered', None, False))
        self.assertIn('NOT released', v('held', False, 'delivered', None, False))
        self.assertTrue(v('held', False, 'held', 'delivered', False).startswith('PASS (no hot reload)'))
        self.assertTrue(v('held', False, 'held', 'held', False).startswith('FAIL'))

    def test_wire_refuses_a_socket_owned_by_another_pid(self):
        server = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.addCleanup(server.close)
        server.bind(str(self.root / 'e.sock'))
        server.listen(1)
        wire = g2.Wire(self.paths.cc_socks_dir)
        self.addCleanup(wire.close)
        self.assertEqual(oct(wire.path.stat().st_mode & 0o777), '0o600')
        with self.assertRaises(GateFailed):
            wire.send(self.root / 'e.sock', b'{}\n', os.getpid() + 1)
        conn, _ = server.accept()
        conn.settimeout(1)
        self.assertEqual(conn.recv(10), b'')
        conn.close()
        wire.send(self.root / 'e.sock', b'{"a":1}\n', os.getpid())
        conn, _ = server.accept()
        self.assertEqual(conn.recv(10), b'{"a":1}\n')
        conn.sendall(b'{"type":"control","action":"peer_message_status","status":"held","orig_msg_id":"m"}\n')
        conn.close()
        deadline = time.monotonic() + 2
        while not wire.entries and time.monotonic() < deadline:
            time.sleep(0.02)
        self.assertEqual(wire.entries[0]['via'], 'same_connection')
        self.assertEqual(wire.entries[0]['peer_pid'], os.getpid())
        wire.close()
        self.assertFalse(wire.path.exists())


if __name__ == '__main__':
    unittest.main()
