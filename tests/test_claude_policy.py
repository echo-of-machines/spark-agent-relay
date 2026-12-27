import dataclasses
import json
import logging
import tempfile
import unittest
from pathlib import Path

from spark_agent_relay.claude.discovery import ClaudeDiscovery
from spark_agent_relay.procfs import Proc
from tests.fakes import add_claude_session, make_file, set_proc_cmdline, test_paths, write_proc

POLICY_MARKER = 'SYNTHETIC_POLICY_MARKER'


class PolicyBase(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.paths = test_paths(self._tmp.name)
        self.disc = ClaudeDiscovery(self.paths, Proc(self.paths.proc_root))
        self.repo = Path(self._tmp.name) / 'repo'
        self.repo.mkdir()
        self.info = add_claude_session(self.paths, pid=500, cwd=str(self.repo))
        self.session = self.disc.session(self.info['host_id'])
        self.assertIsNotNone(self.session)
        self.dropins = self.paths.managed_settings.parent / 'managed-settings.d'

    def tearDown(self):
        self.info['socket'].close()
        self._tmp.cleanup()

    def write(self, path, value=None, **extra):
        data = dict(extra)
        if value is not None:
            data['crossSessionInbound'] = value
        return make_file(path, json.dumps(data))

    def user(self, value, **extra):
        return self.write(self.paths.claude_user_settings, value, **extra)

    def managed(self, value, **extra):
        return self.write(self.paths.managed_settings, value, **extra)

    def dropin(self, name, value):
        return self.write(self.dropins / name, value)

    def repo_file(self, name, value, **extra):
        return self.write(self.repo / '.claude' / name, value, **extra)

    def engine_args(self, *args):
        set_proc_cmdline(self.paths, 500, [str(self.info['engine_exe']), *args])

    def policy(self, session='live'):
        result = self.disc.inbox_policy(self.session if session == 'live' else session)
        self.assertEqual(set(result), {'value', 'source', 'reason', 'user_settings', 'mode'})
        self.assertIsInstance(result['reason'], str)
        self.assertTrue(result['reason'])
        return result['value'], result['source']


class DefaultsTest(PolicyBase):
    def test_nothing_defined_bypass_session_holds(self):
        self.assertEqual(self.policy(), ('hold', 'default'))

    def test_nothing_defined_without_session_holds(self):
        self.assertEqual(self.policy(None), ('hold', 'default'))

    def test_nothing_defined_unknown_mode_holds(self):
        for mode in ('', 'bypassPermissions', 'someFutureMode'):
            with self.subTest(mode=mode):
                self.assertEqual(self.policy(dataclasses.replace(self.session, permission_mode=mode)),
                                 ('hold', 'default'))

    def test_nothing_defined_prompting_session_accepts(self):
        for mode in ('default', 'acceptEdits', 'plan'):
            with self.subTest(mode=mode):
                self.assertEqual(self.policy(dataclasses.replace(self.session, permission_mode=mode)),
                                 ('accept', 'default'))

    def test_nothing_defined_auto_and_missing_modes_hold(self):
        for mode in ('auto', None):
            with self.subTest(mode=mode):
                self.assertEqual(self.policy(dataclasses.replace(self.session, permission_mode=mode)), ('hold', 'default'))

    def test_an_explicit_accept_is_eligible_in_every_mode(self):
        self.user('accept')
        for mode in ('default', 'plan', 'acceptEdits', 'auto', 'bypassPermissions', 'someFutureMode', '', None):
            with self.subTest(mode=mode):
                self.assertEqual(self.policy(dataclasses.replace(self.session, permission_mode=mode)), ('accept', 'user'))

    def test_the_mode_and_whether_user_settings_apply_are_reported(self):
        def extra(session):
            result = self.disc.inbox_policy(session)
            return result['mode'], result['user_settings']

        self.assertEqual(extra(self.session), ('bypassPermissions', True))
        self.assertEqual(extra(dataclasses.replace(self.session, permission_mode='')), (None, True))
        self.assertEqual(extra(None), (None, True))
        self.engine_args('--setting-sources', 'project,local')
        self.user('accept')
        self.assertEqual(self.policy(), ('hold', 'default'))
        self.assertEqual(extra(self.session), ('bypassPermissions', False))
        self.engine_args('--setting-sources=user,project')
        self.assertEqual(extra(self.session), ('bypassPermissions', True))

    def test_settings_files_without_the_key_are_undefined(self):
        self.user(None, theme='dark')
        self.managed(None, other=1)
        self.repo_file('settings.json', None, permissions={})
        self.assertEqual(self.policy(), ('hold', 'default'))


class FirstDefinedTest(PolicyBase):
    def test_user_accept(self):
        self.user('accept')
        self.assertEqual(self.policy(), ('accept', 'user'))
        self.assertEqual(self.policy(None), ('accept', 'user'))

    def test_user_refuse(self):
        self.user('refuse')
        self.assertEqual(self.policy(), ('refuse', 'user'))

    def test_managed_value_wins_even_when_looser(self):
        self.user('hold')
        self.managed('accept')
        self.assertEqual(self.policy(), ('accept', 'policy'))
        self.managed('refuse')
        self.user('accept')
        self.assertEqual(self.policy(), ('refuse', 'policy'))
        self.assertEqual(self.policy(None), ('refuse', 'policy'))

    def test_managed_drop_in(self):
        self.user('accept')
        self.dropin('10-relay.json', 'refuse')
        self.assertEqual(self.policy(), ('refuse', 'policy'))

    def test_managed_drop_ins_merge_to_the_strictest(self):
        self.managed('accept')
        self.dropin('10-a.json', 'hold')
        self.dropin('20-b.json', 'accept')
        self.assertEqual(self.policy(), ('hold', 'policy'))

    def test_drop_in_dir_ignores_non_json_and_hidden_files(self):
        self.user('accept')
        self.write(self.dropins / 'notes.txt', 'refuse')
        self.write(self.dropins / '.hidden.json', 'refuse')
        self.assertEqual(self.policy(), ('accept', 'user'))

    def test_flag_inline_json_beats_user(self):
        self.user('hold')
        self.engine_args('--settings', json.dumps({'crossSessionInbound': 'accept', 'deniedMcpServers': []}),
                         '--setting-sources=user,project,local')
        self.assertEqual(self.policy(), ('accept', 'flag'))
        self.engine_args('--settings=' + json.dumps({'crossSessionInbound': 'refuse'}))
        self.assertEqual(self.policy(), ('refuse', 'flag'))

    def test_flag_is_beaten_by_managed(self):
        self.managed('hold')
        self.engine_args('--settings', json.dumps({'crossSessionInbound': 'accept'}))
        self.assertEqual(self.policy(), ('hold', 'policy'))

    def test_flag_file_path(self):
        flag_file = self.write(Path(self._tmp.name) / 'flag-settings.json', 'accept', apiKeyHelper=POLICY_MARKER)
        self.user('refuse')
        self.engine_args('--settings', str(flag_file))
        self.assertEqual(self.policy(), ('accept', 'flag'))

    def test_flag_relative_file_path_resolves_against_session_cwd(self):
        self.write(self.repo / 'conf' / 'relay.json', 'accept')
        self.engine_args('--settings=conf/relay.json')
        self.assertEqual(self.policy(), ('accept', 'flag'))

    def test_flag_without_the_key_falls_through_to_user(self):
        self.user('accept')
        self.engine_args('--settings', json.dumps({'deniedMcpServers': [{'serverName': 'x'}]}))
        self.assertEqual(self.policy(), ('accept', 'user'))

    def test_flag_unreadable_or_broken_falls_through(self):
        self.user('accept')
        for arg in ('{not json', str(Path(self._tmp.name) / 'missing.json'), ''):
            with self.subTest(arg=arg):
                self.engine_args('--settings', arg)
                self.assertEqual(self.policy(), ('accept', 'user'))

    def test_last_settings_flag_wins(self):
        self.engine_args('--settings', json.dumps({'crossSessionInbound': 'refuse'}),
                         '--settings', json.dumps({'crossSessionInbound': 'accept'}))
        self.assertEqual(self.policy(), ('accept', 'flag'))

    def test_flag_ignored_when_engine_is_gone_or_reused(self):
        self.user('hold')
        self.engine_args('--settings', json.dumps({'crossSessionInbound': 'accept'}))
        write_proc(self.paths, 500, ppid=100, start='1', exe=self.info['engine_exe'],
                   cmdline=[str(self.info['engine_exe']), '--settings', '{"crossSessionInbound":"accept"}'])
        self.assertEqual(self.policy(), ('hold', 'user'))

    def test_no_session_means_no_flag(self):
        self.engine_args('--settings', json.dumps({'crossSessionInbound': 'accept'}))
        self.assertEqual(self.policy(None), ('hold', 'default'))

    def test_user_ignored_when_setting_sources_lacks_user(self):
        self.user('accept')
        self.engine_args('--setting-sources=project,local')
        self.assertEqual(self.policy(), ('hold', 'default'))
        self.engine_args('--setting-sources', 'project')
        self.assertEqual(self.policy(), ('hold', 'default'))
        self.engine_args('--setting-sources', 'project,user')
        self.assertEqual(self.policy(), ('accept', 'user'))

    def test_user_honoured_without_setting_sources_flag(self):
        self.user('accept')
        self.engine_args()
        self.assertEqual(self.policy(), ('accept', 'user'))

    def test_setting_sources_never_disables_managed_or_flag(self):
        self.managed('refuse')
        self.engine_args('--setting-sources=')
        self.assertEqual(self.policy(), ('refuse', 'policy'))
        self.managed(None)
        self.engine_args('--setting-sources=', '--settings', '{"crossSessionInbound":"accept"}')
        self.assertEqual(self.policy(), ('accept', 'flag'))


class RepoTightenTest(PolicyBase):
    def test_local_settings_tighten(self):
        self.user('accept')
        self.repo_file('settings.local.json', 'hold')
        self.assertEqual(self.policy(), ('hold', 'repo'))

    def test_project_settings_tighten(self):
        self.user('accept')
        self.repo_file('settings.json', 'refuse')
        self.assertEqual(self.policy(), ('refuse', 'repo'))

    def test_strictest_repo_file_wins(self):
        self.user('accept')
        self.repo_file('settings.local.json', 'hold')
        self.repo_file('settings.json', 'refuse')
        self.assertEqual(self.policy(), ('refuse', 'repo'))

    def test_repo_cannot_loosen(self):
        self.user('hold')
        self.repo_file('settings.local.json', 'accept')
        self.repo_file('settings.json', 'accept')
        self.assertEqual(self.policy(), ('hold', 'user'))

    def test_repo_cannot_loosen_the_default(self):
        self.repo_file('settings.local.json', 'accept')
        self.assertEqual(self.policy(), ('hold', 'default'))

    def test_repo_can_tighten_managed(self):
        self.managed('accept')
        self.repo_file('settings.json', 'hold')
        self.assertEqual(self.policy(), ('hold', 'repo'))

    def test_repo_same_value_keeps_original_source(self):
        self.user('hold')
        self.repo_file('settings.json', 'hold')
        self.assertEqual(self.policy(), ('hold', 'user'))

    def test_repo_ignored_without_session_or_when_source_disabled(self):
        self.user('accept')
        self.repo_file('settings.local.json', 'refuse')
        self.assertEqual(self.policy(None), ('accept', 'user'))
        self.engine_args('--setting-sources=user,project')
        self.assertEqual(self.policy(), ('accept', 'user'))
        self.engine_args('--setting-sources=user,local')
        self.assertEqual(self.policy(), ('refuse', 'repo'))

    def test_relative_cwd_has_no_repo_settings(self):
        self.user('accept')
        self.repo_file('settings.json', 'refuse')
        self.assertEqual(self.policy(dataclasses.replace(self.session, cwd='repo')), ('accept', 'user'))


class InvalidTest(PolicyBase):
    def test_invalid_user_value_holds(self):
        for bad in ('yes', 'Accept', True, None, 1, ['accept'], {'v': 'accept'}):
            with self.subTest(bad=bad):
                make_file(self.paths.claude_user_settings, json.dumps({'crossSessionInbound': bad}))
                self.assertEqual(self.policy(), ('hold', 'invalid'))

    def test_invalid_anywhere_overrides_accept(self):
        self.user('accept')
        self.repo_file('settings.local.json', 'open')
        self.assertEqual(self.policy(), ('hold', 'invalid'))
        self.repo_file('settings.local.json', None)
        self.dropin('50-x.json', 'sometimes')
        self.assertEqual(self.policy(), ('hold', 'invalid'))
        self.dropin('50-x.json', None)
        self.engine_args('--settings', '{"crossSessionInbound": "allow"}')
        self.assertEqual(self.policy(), ('hold', 'invalid'))

    def test_invalid_managed_does_not_block_a_later_value_from_being_read(self):
        self.managed('bogus')
        self.user('refuse')
        self.assertEqual(self.policy(), ('refuse', 'user'))

    def test_refuse_stays_refuse_despite_invalid(self):
        self.managed('refuse')
        self.user('bogus')
        self.assertEqual(self.policy(), ('refuse', 'policy'))

    def test_invalid_in_disabled_source_is_ignored(self):
        self.user('nonsense')
        self.engine_args('--setting-sources=project,local')
        self.assertEqual(self.policy(), ('hold', 'default'))

    def test_broken_json_is_not_a_value(self):
        make_file(self.paths.claude_user_settings, '{"crossSessionInbound": "accept",')
        self.assertEqual(self.policy(), ('hold', 'default'))
        make_file(self.paths.claude_user_settings, '["accept"]')
        self.assertEqual(self.policy(), ('hold', 'default'))

    def test_absurdly_nested_json_is_broken_not_a_crash(self):
        deep = '{"a":' * 200000 + '1' + '}' * 200000
        make_file(self.paths.claude_user_settings, deep)
        self.assertEqual(self.policy(), ('hold', 'default'))
        self.user('accept')
        self.engine_args('--settings', deep)
        self.assertEqual(self.policy(), ('accept', 'user'))


class SecrecyTest(PolicyBase):
    def test_reads_only_the_inbound_key(self):
        records = []

        class Grab(logging.Handler):
            def emit(self, record):
                records.append(record.getMessage() + repr(record.args))

        handler = Grab(level=logging.DEBUG)
        logger = logging.getLogger('spark_agent_relay')
        old_level = logger.level
        logger.addHandler(handler)
        logger.setLevel(logging.DEBUG)
        try:
            self.user('accept', env={'ANTHROPIC_API_KEY': POLICY_MARKER}, apiKeyHelper=POLICY_MARKER)
            self.managed(None, env={'TOKEN': POLICY_MARKER})
            make_file(self.dropins / '10-broken.json', '{"apiKeyHelper": "' + POLICY_MARKER)
            self.repo_file('settings.local.json', 'hold', env={'GH_TOKEN': POLICY_MARKER})
            self.engine_args('--settings', json.dumps({'env': {'K': POLICY_MARKER}}), '--setting-sources=user,project,local')
            results = [self.disc.inbox_policy(self.session), self.disc.inbox_policy(None)]
        finally:
            logger.removeHandler(handler)
            logger.setLevel(old_level)
        self.assertEqual([(r['value'], r['source']) for r in results], [('hold', 'repo'), ('accept', 'user')])
        for r in results:
            self.assertEqual(set(r), {'value', 'source', 'reason', 'user_settings', 'mode'})
            self.assertNotIn(POLICY_MARKER, repr(r))
            self.assertNotIn(str(self.paths.home), r['reason'])
            self.assertNotIn(str(self.repo), r['reason'])
        self.assertFalse([m for m in records if POLICY_MARKER in m])


if __name__ == '__main__':
    unittest.main()
