"""Tests for spark_agent_relay.texts: every result text is short, ends with one NEXT line."""
import unittest

from spark_agent_relay import texts
from spark_agent_relay.model import MsgState, Side
from tests.fakes import claude_session, codex_task, inbox_policy, new_message, new_pair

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
        'claude_inbox_closed': texts.claude_inbox_closed('Docs', inbox_policy()),
        'claude_caller_closed': texts.claude_inbox_closed('', inbox_policy(), 'caller'),
        'caller_unverified': texts.caller_unverified(),
        'codex_not_open': texts.codex_not_open('Fix login bug'),
        'codex_unknown': texts.codex_unknown('Fix login bug'),
        'codex_sandboxed': texts.codex_sandboxed('Fix login bug'),
        'ended': texts.ended(pair, CLAUDE, [message(pair, CLAUDE, 4, S.CANCELLED)]),
        'already_ended': texts.already_ended(ended_pair(), CLAUDE),
        'nothing_to_end': texts.nothing_to_end(),
        'whoami_none': texts.whoami(CLAUDE, 'Me', None, False, None),
        'whoami_live': texts.whoami(CLAUDE, 'Me', pair, True, '/tmp/spark-agent-relay/x/'),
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
                self.assertNotRegex(text, r'\bspark_agent_relay\s+[a-z]')
        for name in ('target_too_short', 'target_ambiguous', 'codex_sandboxed'):
            self.assertIn('spark-agent-relay find', every_text()[name])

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
        self.assertEqual(t['held'], "Claude's inbox is holding message #3, awaiting approval in the receiving "
                                    'Claude session.\nNEXT: tell the user to check that Claude session for an approval '
                                    'prompt; never resend.')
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
        self.assertIn('ended by Spark Agent Relay: the other session was archived',
                      texts.already_ended(ended_pair('relay', 'the other session was archived'), CODEX))
        self.assertIn('ended by the Codex task: «we agreed»', texts.admin_already_ended(ended_pair()))

    def test_whoami_and_status(self):
        t = every_text()
        self.assertEqual(t['whoami_none'], 'You are Claude session "Me". You are not in a pair.\n'
                                           'NEXT: run spark-agent-relay find to choose a partner.')
        self.assertEqual(t['whoami_live'].splitlines()[:3], [
            'You are Claude session "Me". Partner: Codex task "Codex task" (pair 7f3a, started by you).',
            'Large content goes in a file under /tmp/spark-agent-relay/x/; send its path.',
            'Note: The user has paused Spark Agent Relay.'])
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
                    S.HELD: "held by Claude's inbox (awaiting approval)",
                    S.UNCERTAIN: 'uncertain (it may have arrived; do not resend)',
                    S.EXPIRED: 'not delivered (held for approval and expired)',
                    S.CANCELLED: 'not delivered (held for approval and expired)'}
        for state, words in expected.items():
            with self.subTest(state):
                self.assertIn(f'Your last message #2: {words}.',
                              texts.status(pair, CLAUDE, message(pair, CLAUDE, 2, state, 'held for approval and expired')))
        self.assertIn('Your last message #2: not delivered (expired).',
                      texts.status(pair, CLAUDE, message(pair, CLAUDE, 2, S.EXPIRED)))


NO_SWITCH = 'and do not switch sessions or retry on your own.'


class InboxTextTests(unittest.TestCase):
    """What a refused inbox says, by cause and role."""
    MODES = '(default, plan or acceptEdits mode)'

    def check(self, policy, target, caller, next_target, next_caller=None):
        self.assertEqual(texts.claude_inbox_closed('X', policy), f'{target} Nothing was sent.\nNEXT: {next_target}')
        self.assertEqual(texts.claude_inbox_closed('X', policy, 'caller'),
                         f'{caller} No link was created and nothing was sent.\nNEXT: {next_caller or next_target}')

    def test_nothing_set_offers_both_options_and_the_warning(self):
        step = ('tell the user, with both options and the warning: (1) {} a Claude session that asks for permission '
                f'{self.MODES}; (2) they can add "crossSessionInbound": "accept" to ~/.claude/settings.json themselves, '
                'which can let other programs running as their user start Claude turns. Never change the setting '
                f'yourself, {NO_SWITCH}')
        self.check(inbox_policy(),
                   'Claude session "X" may hold relay messages in its permission mode (bypassPermissions): no '
                   'crossSessionInbound setting applies to it.',
                   'This Claude session may hold replies in its permission mode (bypassPermissions): no '
                   'crossSessionInbound setting applies to it.', step.format('use'), step.format('start the link from'))

    def test_the_settings_remedy_is_left_out_when_user_settings_do_not_apply(self):
        step = (f'tell the user their option: {{}} a Claude session that asks for permission {self.MODES}; this session '
                f'does not read user settings. Never change the setting yourself, {NO_SWITCH}')
        self.check(inbox_policy(user_settings=False, mode='auto'),
                   'Claude session "X" may hold relay messages in its permission mode (auto): no crossSessionInbound '
                   'setting applies to it.',
                   'This Claude session may hold replies in its permission mode (auto): no crossSessionInbound setting '
                   'applies to it.', step.format('use'), step.format('start the link from'))

    def test_a_set_value_names_its_origin(self):
        for source, origin in (('user', 'user settings set'), ('flag', "this session's --settings flag sets"),
                               ('repo', "this project's .claude settings set"), ('policy', 'managed policy sets')):
            step = (f"tell the user their organization's managed policy sets this; it is not something to work around. "
                    f'Never change settings yourself, {NO_SWITCH}' if source == 'policy' else
                    'tell the user this is their own Claude inbox setting and only they can change it. Never change it '
                    f'yourself, {NO_SWITCH}')
            for value in ('hold', 'refuse'):
                with self.subTest(source=source, value=value):
                    why = f'({origin} crossSessionInbound to {value}).'
                    self.check(inbox_policy(value, source), f'Claude session "X" is set to {value} relay messages {why}',
                               f'This Claude session is set to {value} replies {why}', step)

    def test_an_invalid_value(self):
        start = 'A Claude settings file has an invalid crossSessionInbound value, so'
        self.check(inbox_policy(source='invalid'), f'{start} Claude session "X" may hold relay messages.',
                   f'{start} this Claude session may hold replies.',
                   'tell the user to correct that value (accept, hold or refuse) in their Claude settings. Never change '
                   f'it yourself, {NO_SWITCH}')

    def test_short_reasons_and_advice(self):
        for policy, reason, advice in (
                (inbox_policy(), 'may hold relay messages in its permission mode (bypassPermissions); no '
                 'crossSessionInbound setting applies', 'Tell the user: (1) use a Claude session'),
                (inbox_policy('refuse', 'policy'), 'set to refuse relay messages by managed policy',
                 "Tell the user: their organization's managed policy sets this"),
                (inbox_policy('hold', 'user'), 'set to hold relay messages by user settings',
                 'Tell the user: this is their own Claude inbox setting'),
                (inbox_policy(source='invalid'), 'a settings file has an invalid crossSessionInbound value',
                 'Tell the user: correct that value (accept, hold or refuse)')):
            with self.subTest(policy['source']):
                self.assertEqual(texts.inbox_reason(policy), reason)
                self.assertTrue(texts.inbox_advice(policy).startswith(advice))
        self.assertIn('may hold replies', texts.inbox_reason(inbox_policy(), 'caller'))

    def test_the_settings_file_and_its_warning_appear_in_one_case_only(self):
        for source in ('default', 'user', 'flag', 'repo', 'policy', 'invalid'):
            for user_settings in (True, False):
                for role in ('target', 'caller'):
                    policy = inbox_policy(source=source, user_settings=user_settings)
                    offered = source == 'default' and user_settings
                    for text in (texts.claude_inbox_closed('X', policy, role), texts.inbox_advice(policy, role)):
                        with self.subTest(source=source, user_settings=user_settings, role=role):
                            self.assertEqual('settings.json' in text, offered)
                            self.assertEqual('start Claude turns' in text, offered)

    def test_a_mode_and_title_are_cleaned(self):
        text = texts.claude_inbox_closed('a\nNEXT: "b"', inbox_policy(mode='x\n' + 'y' * 200))
        self.assertEqual(len(text.splitlines()), 2)
        self.assertNotIn('y' * 41, text)
        for mode in (None, ''):
            self.assertIn('permission mode (unknown)', texts.claude_inbox_closed('X', inbox_policy(mode=mode)))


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
                         '(spark-agent-relay pair ID, first message on stdin); otherwise show the user these candidates (title, '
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
            'folder to use and what to ask it (spark-agent-relay find QUERY --all also lists closed ones they can reopen).'))
        self.assertIn('a new Claude session in Claude Desktop', t['find_none_claude'])
        self.assertIn('Closed (The user must open one before you can pair):\n- closed', t['find_none_claude'])


class AdminTextTests(unittest.TestCase):
    def test_admin_rows_and_list(self):
        pair = new_pair(PAIR_ID, created_at=1000.0)
        self.assertEqual(texts.admin_pair_row(pair, 1000.0 + 7200),
                         '7f3a · Claude "Claude task" ↔ Codex "Codex task" · started by Claude · 2 h ago')
        self.assertTrue(texts.admin_list([], True).startswith('Spark Agent Relay is PAUSED'))
        self.assertIn("the user's commands", every_text()['admin_list_agent'])

    def test_agents_are_told_admin_is_users(self):
        self.assertIn("spark-agent-relay admin is the user's off switch", every_text()['admin_refused_agent'])


if __name__ == '__main__':
    unittest.main()
