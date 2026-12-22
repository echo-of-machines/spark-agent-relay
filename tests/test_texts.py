"""Tests for spark_session_relay.texts: every result text is short, ends with one NEXT line."""
import unittest

from spark_session_relay import texts
from spark_session_relay.model import MsgState, Side
from tests.fakes import claude_session, codex_task, new_message, new_pair

CLAUDE, CODEX = Side.CLAUDE, Side.CODEX
S = MsgState
PAIR_ID = '7f3a0000-1111-4222-8333-444455556666'


def ended_pair(by='codex', reason='we agreed'):
    pair = new_pair(PAIR_ID)
    pair.state, pair.ended_by, pair.end_reason = 'ended', by, reason
    return pair


def message(pair, sender, seq, state, detail=''):
    msg = new_message(pair, sender)
    msg.seq, msg.state, msg.detail = seq, state, detail
    return msg


def every_text():
    """One call of every text builder, with representative arguments."""
    pair = new_pair(PAIR_ID)
    return {
        'delivered': texts.delivered(3, 'Codex task "X"'),
        'waiting': texts.waiting(3, 'Codex task "X"'),
        'sending': texts.sending(3, 'Codex task "X"'),
        'held': texts.held(3),
        'not_delivered': texts.not_delivered(3, 'protocol mismatch suspected'),
        'uncertain': texts.uncertain(3),
        'first_failed': texts.first_failed(pair, CLAUDE, 1, 'Codex refused the turn'),
        'first_too_large': texts.first_too_large(),
        'target_too_short': texts.target_too_short('019a'),
        'target_ambiguous': texts.target_ambiguous('019a3b2c', CODEX, ['A', 'B']),
        'target_missing': texts.target_missing(CLAUDE),
        'claude_inbox_closed': texts.claude_inbox_closed('Docs', 'crossSessionInbound is not set'),
        'codex_not_open': texts.codex_not_open('Fix login bug'),
        'codex_unknown': texts.codex_unknown('Fix login bug'),
        'codex_sandboxed': texts.codex_sandboxed('Fix login bug'),
        'ended': texts.ended(pair, CLAUDE, [message(pair, CLAUDE, 4, S.CANCELLED)]),
        'already_ended': texts.already_ended(ended_pair(), CLAUDE),
        'nothing_to_end': texts.nothing_to_end(),
        'whoami_none': texts.whoami(CLAUDE, 'Me', None, False, None),
        'whoami_live': texts.whoami(CLAUDE, 'Me', pair, True, '/tmp/spark-session-relay/x/'),
        'whoami_ended': texts.whoami(CLAUDE, 'Me', ended_pair(), False, None),
        'no_pair': texts.no_pair(),
        'status': texts.status(pair, CLAUDE, message(pair, CLAUDE, 2, S.QUEUED)),
        'status_none': texts.status(pair, CODEX, None),
        'status_ended': texts.status(ended_pair(), CLAUDE, message(pair, CLAUDE, 2, S.DELIVERED)),
        'find': texts.find(CODEX, None, ['1. row'], [], True),
        'find_unmatched': texts.find(CODEX, 'login', ['1. row'], [], False),
        'find_none_codex': texts.find(CODEX, 'x', [], [], False),
        'find_none_claude': texts.find(CLAUDE, None, [], ['- closed'], True),
        'find_needs_query': texts.find_needs_query(),
        'admin_list': texts.admin_list([texts.admin_pair_row(pair, 1000.0)], True),
        'admin_list_agent': texts.admin_list([], False, for_agent=True),
        'admin_refused_agent': texts.admin_agent_refused(),
        'admin_ended': texts.admin_ended(pair, 2),
        'admin_already_ended': texts.admin_already_ended(ended_pair()),
        'admin_ended_all': texts.admin_ended_all(0),
        'admin_no_pair': texts.admin_no_pair('zzzz'),
        'admin_ambiguous': texts.admin_ambiguous('7f', 2),
        'admin_paused': texts.admin_paused(),
        'admin_resumed': texts.admin_resumed(True),
        'usage': texts.usage('bad'),
        'not_agent': texts.not_agent(),
        'internal_error': texts.internal_error(),
    }


class TextTests(unittest.TestCase):
    def test_every_text_ends_with_exactly_one_next_line(self):
        for name, text in every_text().items():
            with self.subTest(name):
                lines = text.splitlines()
                self.assertTrue(lines[-1].startswith('NEXT: '), text)
                self.assertEqual(sum(line.startswith('NEXT: ') for line in lines), 1, text)

    def test_instructions_use_the_executable_name(self):
        for name, text in every_text().items():
            with self.subTest(name):
                self.assertNotRegex(text, r'\bspark_session_relay\s+[a-z]')
        for name in ('target_too_short', 'target_ambiguous', 'codex_sandboxed'):
            self.assertIn('spark-session-relay find', every_text()[name])

    def test_results_are_short(self):
        for name, text in every_text().items():
            if not name.startswith(('find', 'admin_list')):
                with self.subTest(name):
                    self.assertLessEqual(len(text.splitlines()), 4, text)

    def test_spec_6_4_wording(self):
        t = every_text()
        self.assertEqual(t['delivered'], 'Message #3 delivered to Codex task "X".\n'
                                         'NEXT: end your turn; the reply arrives as a new message.')
        self.assertEqual(t['waiting'], 'Codex task "X" is busy (or closed); the relay delivers message #3 when it '
                                       "is free.\nNEXT: end your turn; don't resend.")
        self.assertEqual(t['held'], "Claude's inbox is holding message #3 (the accept setting isn't active).\n"
                                    "NEXT: tell the user; don't resend.")
        self.assertEqual(t['not_delivered'], 'Message #3 was not delivered (protocol mismatch suspected).\n'
                                             'NEXT: tell the user, or try once more later.')
        self.assertEqual(t['uncertain'], 'Message #3 was sent, but delivery could not be confirmed.\n'
                                         "NEXT: don't resend; ask your partner if it arrived.")
        self.assertTrue(t['sending'].endswith("NEXT: end your turn; don't resend."))

    def test_a_reason_is_cleaned_and_capped(self):
        text = texts.not_delivered(3, 'line one\nline "two" ' + 'x' * 300)
        self.assertNotIn('\nline', text.split('NEXT:')[0].strip())
        self.assertLess(len(text), 300)

    def test_titles_are_cleaned_and_home_becomes_tilde(self):
        self.assertEqual(texts.who('Fix "login"\n<bug>', CODEX), 'Codex task "Fix login bug"')
        self.assertEqual(texts.folder('/home/demo/work/app'), '~/work/app')
        self.assertEqual(texts.folder(''), 'unknown')

    def test_ended_lists_the_dropped_messages_of_both_sides(self):
        pair = new_pair(PAIR_ID)
        dropped = [message(pair, CLAUDE, 4, S.CANCELLED), message(pair, CODEX, 5, S.CANCELLED),
                   message(pair, CLAUDE, 6, S.CANCELLED)]
        self.assertEqual(texts.ended(pair, CLAUDE, dropped),
                         'Pair 7f3a with Codex task "Codex task" has ended; your partner gets a one-line note.\n'
                         "Dropped before delivery: yours #4, #6; your partner's #5.\n"
                         'NEXT: report the outcome to the user.')
        self.assertNotIn('Dropped', texts.ended(pair, CLAUDE, []))

    def test_a_partners_end_reason_is_quoted_as_its_words(self):
        self.assertIn('ended by your partner: «we agreed»', texts.already_ended(ended_pair(), CLAUDE))
        self.assertIn('ended by you: we agreed', texts.already_ended(ended_pair(), CODEX))
        self.assertIn('ended by the user)', texts.already_ended(ended_pair('user', ''), CODEX))
        self.assertIn('ended by Spark Session Relay: the other session was archived',
                      texts.already_ended(ended_pair('relay', 'the other session was archived'), CODEX))
        self.assertIn('ended by the Codex task: «we agreed»', texts.admin_already_ended(ended_pair()))

    def test_whoami_and_status(self):
        t = every_text()
        self.assertEqual(t['whoami_none'], 'You are Claude session "Me". You are not in a pair.\n'
                                           'NEXT: run spark-session-relay find to choose a partner.')
        self.assertEqual(t['whoami_live'].splitlines()[:3], [
            'You are Claude session "Me". Partner: Codex task "Codex task" (pair 7f3a, started by you).',
            'Large content goes in a file under /tmp/spark-session-relay/x/; send its path.',
            'Note: The user has paused Spark Session Relay.'])
        self.assertIn('Your last pair 7f3a with Codex task "Codex task" has ended (ended by your partner: '
                      '«we agreed»).', t['whoami_ended'])
        self.assertEqual(t['status'], 'Partner: Codex task "Codex task" (pair 7f3a).\n'
                                      'Your last message #2: waiting for your partner to be free.\n'
                                      'NEXT: to wait for the reply, end your turn; it arrives as a new message.')
        self.assertIn('You have not sent a message in this pair.', t['status_none'])
        self.assertIn('Pair 7f3a with Codex task "Codex task" has ended', t['status_ended'])
        self.assertTrue(t['status_ended'].endswith('NEXT: report the outcome to the user.'))

    def test_status_names_every_last_message_state(self):
        pair = new_pair(PAIR_ID)
        expected = {S.ACCEPTED: 'waiting for your partner to be free', S.QUEUED: 'waiting for your partner to be free',
                    S.DISPATCHING: 'being delivered', S.DELIVERED: 'delivered',
                    S.HELD: "held by Claude's inbox (the accept setting isn't active)",
                    S.UNCERTAIN: 'uncertain (it may have arrived; do not resend)',
                    S.EXPIRED: 'not delivered (held for approval and expired)',
                    S.CANCELLED: 'not delivered (held for approval and expired)'}
        for state, words in expected.items():
            with self.subTest(state):
                self.assertIn(f'Your last message #2: {words}.',
                              texts.status(pair, CLAUDE, message(pair, CLAUDE, 2, state, 'held for approval and expired')))
        self.assertIn('Your last message #2: not delivered (expired).',
                      texts.status(pair, CLAUDE, message(pair, CLAUDE, 2, S.EXPIRED)))


class FindTextTests(unittest.TestCase):
    def test_rows_show_id_title_folder_screen_and_partner(self):
        task = codex_task('019a3b2c-4d5e-7f60-8a9b-0c1d2e3f4a5b', title='Fix login bug', cwd='/home/demo/work/app',
                          on_screen=True)
        self.assertEqual(texts.codex_row(1, task, 'you'),
                         '1. "Fix login bug" · id 019a3b2c-4d5e-7f60-8a9b-0c1d2e3f4a5b · folder ~/work/app · '
                         'ON SCREEN now · paired with you')
        task = codex_task('019a', title='Sandboxed', sandbox='restricted')
        self.assertIn('not full access: cannot pair · not paired', texts.codex_row(2, task, ''))
        session = claude_session('local_6f1c', title='Docs', cwd='/home/demo/docs')
        self.assertEqual(texts.claude_row(1, session, 'Codex task "Spare"'),
                         '1. "Docs" · id local_6f1c · folder ~/docs · paired with Codex task "Spare"')
        self.assertEqual(texts.closed_row('Old', 'local_9', '/home/demo/old'),
                         '- "Old" · id local_9 · folder ~/old · closed: the user must open it')

    def test_next_line_follows_the_choosing_rule(self):
        text = every_text()['find']
        self.assertEqual(text.splitlines()[-1],
                         'NEXT: if the user named one in this request and exactly one matches, pair with it '
                         '(spark-session-relay pair ID, first message on stdin); otherwise show the user these candidates (title, '
                         'folder) and let them choose, even if only one is listed or you talked to it before; if none '
                         'fits, suggest they open a new Codex task for this.')

    def test_zero_matches_still_lists_everything_reachable(self):
        text = every_text()['find_unmatched']
        self.assertTrue(text.startswith('Nothing reachable matches "login"; every Codex task you can reach is '
                                        'listed instead.\nCodex tasks you can reach (1):\n1. row\n'), text)

    def test_nothing_reachable_suggests_a_new_session(self):
        t = every_text()
        self.assertIn('No Codex task is reachable right now.', t['find_none_codex'])
        self.assertTrue(t['find_none_codex'].endswith(
            'NEXT: tell the user nothing fits and suggest they open a new Codex task in the Codex app, saying which '
            'folder to use and what to ask it (spark-session-relay find QUERY --all also lists closed ones they can reopen).'))
        self.assertIn('a new Claude session in Claude Desktop', t['find_none_claude'])
        self.assertIn('Closed (The user must open one before you can pair):\n- closed', t['find_none_claude'])


class AdminTextTests(unittest.TestCase):
    def test_admin_rows_and_list(self):
        pair = new_pair(PAIR_ID, created_at=1000.0)
        self.assertEqual(texts.admin_pair_row(pair, 1000.0 + 7200),
                         '7f3a · Claude "Claude task" ↔ Codex "Codex task" · started by Claude · 2 h ago')
        self.assertTrue(texts.admin_list([], True).startswith('Spark Session Relay is PAUSED'))
        self.assertIn("the user's commands", every_text()['admin_list_agent'])

    def test_agents_are_told_admin_is_users(self):
        self.assertIn("spark-session-relay admin is the user's off switch", every_text()['admin_refused_agent'])


if __name__ == '__main__':
    unittest.main()
