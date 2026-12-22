import json
import os
import shutil
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from spark_session_relay.claude import discovery
from spark_session_relay.claude.discovery import ClaudeDiscovery
from spark_session_relay.model import ClaudeSession, SavedClaudeSession
from spark_session_relay.procfs import Proc
from tests.fakes import (add_claude_session, add_saved_claude_session, claude_metadata_path, edit_json,
                         make_file, remove_proc, set_claude_status, test_paths, write_proc)


class DiscoveryBase(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.paths = test_paths(self._tmp.name)
        self.disc = ClaudeDiscovery(self.paths, Proc(self.paths.proc_root))
        self.sockets = []

    def tearDown(self):
        for s in self.sockets:
            s.close()
        self._tmp.cleanup()

    def add(self, **kw):
        kw.setdefault('pid', 500)
        info = add_claude_session(self.paths, **kw)
        if info['socket'] is not None:
            self.sockets.append(info['socket'])
        return info

    def registry(self, pid):
        return self.paths.claude_sessions_dir / f'{pid}.json'

    def record(self, pid):
        return json.loads(self.registry(pid).read_text())


class LiveSessionsTest(DiscoveryBase):
    def test_verified_live_session(self):
        info = self.add(pid=500, title='Fix login', cwd='/work/auth', status='idle', start='777')
        sessions = self.disc.live_sessions()
        self.assertEqual(len(sessions), 1)
        s = sessions[0]
        self.assertIsInstance(s, ClaudeSession)
        self.assertEqual(s.host_session_id, info['host_id'])
        self.assertEqual(s.session_id, info['session_id'])
        self.assertEqual((s.title, s.cwd, s.status, s.pid, s.proc_start), ('Fix login', '/work/auth', 'idle', 500, '777'))
        self.assertEqual(s.socket_path, info['socket_path'])
        self.assertEqual(s.engine_version, '2.1.288')
        self.assertEqual(s.permission_mode, 'bypassPermissions')
        self.assertEqual(s.registry_path, self.registry(500))
        self.assertEqual(self.disc.verify_engine(info['record']), (True, ''))

    def test_two_live_sessions_in_pid_order(self):
        self.add(pid=700, title='B')
        self.add(pid=600, title='A')
        self.assertEqual([s.pid for s in self.disc.live_sessions()], [600, 700])

    def test_status_passthrough_and_unknown_status_is_unknown(self):
        self.add(pid=500)
        set_claude_status(self.paths, 500, 'waiting')
        self.assertEqual(self.disc.live_sessions()[0].status, 'waiting')
        set_claude_status(self.paths, 500, 'busy')
        self.assertEqual(self.disc.live_sessions()[0].status, 'busy')
        for odd in ('thinking-hard', None, 3):          # a status this relay does not know (Fail-open)
            set_claude_status(self.paths, 500, odd)
            self.assertEqual(self.disc.live_sessions()[0].status, 'unknown')

    def test_title_falls_back_to_registry_name(self):
        info = self.add(pid=500, title='Registry name')
        edit_json(claude_metadata_path(self.paths, info['host_id']), title='')
        self.assertEqual(self.disc.live_sessions()[0].title, 'Registry name')
        edit_json(self.registry(500), name=None)
        self.assertEqual(self.disc.live_sessions()[0].title, 'Untitled Claude session')

    def test_stale_registry_pid_gone(self):
        info = self.add(pid=500)
        remove_proc(self.paths, 500)
        self.assertEqual(self.disc.live_sessions(), [])
        ok, reason = self.disc.verify_engine(info['record'])
        self.assertFalse(ok)
        self.assertIn('not alive', reason)

    def test_pid_reuse_start_time_mismatch(self):
        info = self.add(pid=500, start='5000')
        write_proc(self.paths, 500, ppid=100, start='9999', exe=info['engine_exe'])
        self.assertEqual(self.disc.live_sessions(), [])
        ok, reason = self.disc.verify_engine(info['record'])
        self.assertFalse(ok)
        self.assertIn('reused', reason)

    def test_wrong_exe(self):
        info = self.add(pid=500)
        root = self.paths.claude_engine_root
        for exe in (make_file(self.paths.home / 'bin' / 'claude'),           # not under the engine root
                    make_file(root / '2.1.288' / 'claude'),                   # unsupported layout (2 parts)
                    make_file(root / '2.1.288' / '65cc3a14ea00' / 'node'),    # wrong binary name
                    make_file(root / '2.1.288' / 'a' / 'b' / 'claude'),       # too deep
                    self.paths.claude_desktop_exe):                           # the Desktop main process
            with self.subTest(exe=str(exe)):
                write_proc(self.paths, 500, ppid=100, start='5000', exe=exe)
                ok, reason = self.disc.verify_engine(info['record'])
                self.assertFalse(ok)
                self.assertIn('not a Claude Desktop engine', reason)
                self.assertEqual(self.disc.live_sessions(), [])

    def test_deleted_engine_binary_is_not_verified(self):
        info = self.add(pid=500)
        write_proc(self.paths, 500, ppid=100, start='5000', exe=f"{info['engine_exe']} (deleted)")
        self.assertFalse(self.disc.verify_engine(info['record'])[0])

    def test_parent_not_desktop(self):
        info = self.add(pid=500)
        write_proc(self.paths, 100, ppid=1, start='10', exe=make_file(self.paths.home / 'bin' / 'bash'))
        ok, reason = self.disc.verify_engine(info['record'])
        self.assertFalse(ok)
        self.assertIn('parent', reason)
        remove_proc(self.paths, 100)                       # parent gone entirely
        self.assertFalse(self.disc.verify_engine(info['record'])[0])
        self.assertEqual(self.disc.live_sessions(), [])

    def launcher(self):
        """Since the 2026-11-05 build, Desktop starts each engine through <app dir>/resources/disclaimer."""
        return make_file(self.paths.claude_desktop_exe.parent / 'resources' / 'disclaimer')

    def test_engine_started_through_the_desktop_launcher(self):
        info = self.add(pid=500)
        write_proc(self.paths, 150, ppid=100, start='20', exe=self.launcher())
        write_proc(self.paths, 500, ppid=150, start='5000', exe=info['engine_exe'])
        self.assertEqual(self.disc.verify_engine(info['record']), (True, ''))
        self.assertEqual([s.pid for s in self.disc.live_sessions()], [500])

    def test_launcher_not_started_by_desktop_is_refused(self):
        info = self.add(pid=500)
        write_proc(self.paths, 150, ppid=1, start='20', exe=self.launcher())
        write_proc(self.paths, 500, ppid=150, start='5000', exe=info['engine_exe'])
        ok, reason = self.disc.verify_engine(info['record'])
        self.assertFalse(ok)
        self.assertIn('parent', reason)
        write_proc(self.paths, 150, ppid=999, start='20', exe=self.launcher())   # its parent already exited
        self.assertFalse(self.disc.verify_engine(info['record'])[0])
        self.assertEqual(self.disc.live_sessions(), [])

    def test_launcher_must_be_the_desktop_apps_own(self):
        info = self.add(pid=500)
        write_proc(self.paths, 150, ppid=100, start='20', exe=make_file(self.paths.home / 'bin' / 'disclaimer'))
        write_proc(self.paths, 500, ppid=150, start='5000', exe=info['engine_exe'])
        self.assertFalse(self.disc.verify_engine(info['record'])[0])

    def test_desktop_upgraded_while_running_still_counts(self):
        # After an apt upgrade the running app's exe links read '<path> (deleted)'.
        info = self.add(pid=500)
        write_proc(self.paths, 100, ppid=1, start='10', exe=f'{self.paths.claude_desktop_exe} (deleted)')
        with self.subTest(chain='engine under Desktop'):
            self.assertEqual(self.disc.verify_engine(info['record']), (True, ''))
        write_proc(self.paths, 150, ppid=100, start='20', exe=f'{self.launcher()} (deleted)')
        write_proc(self.paths, 500, ppid=150, start='5000', exe=info['engine_exe'])
        with self.subTest(chain='engine under the launcher'):
            self.assertEqual(self.disc.verify_engine(info['record']), (True, ''))

    def test_sdk_cli_entrypoint_ignored(self):
        info = self.add(pid=500, entrypoint='sdk-cli')
        self.assertEqual(self.disc.live_sessions(), [])
        self.assertIn('not a Claude Desktop session', self.disc.verify_engine(info['record'])[1])

    def test_spare_engine_ignored(self):
        self.add(pid=500)
        edit_json(self.registry(500), spare=True)
        self.assertEqual(self.disc.live_sessions(), [])

    def test_socket_wrong_mode(self):
        info = self.add(pid=500)
        os.chmod(info['socket_path'], 0o644)
        ok, reason = self.disc.verify_engine(info['record'])
        self.assertFalse(ok)
        self.assertIn('0600', reason)
        self.assertEqual(self.disc.live_sessions(), [])

    def test_socket_not_a_socket(self):
        info = self.add(pid=500, listen=False)
        make_file(info['socket_path'], 'x')
        os.chmod(info['socket_path'], 0o600)
        self.assertEqual(self.disc.verify_engine(info['record']), (False, 'not a socket'))

    def test_socket_symlink_rejected(self):
        info = self.add(pid=500, listen=False)
        other = self.add(pid=600)
        os.symlink(other['socket_path'], info['socket_path'])
        self.assertEqual(self.disc.verify_engine(info['record']), (False, 'not a socket'))
        self.assertEqual([s.pid for s in self.disc.live_sessions()], [600])

    def test_socket_missing(self):
        info = self.add(pid=500, listen=False)
        ok, reason = self.disc.verify_engine(info['record'])
        self.assertFalse(ok)
        self.assertIn('missing', reason)
        self.assertEqual(self.disc.live_sessions(), [])

    def test_socket_outside_cc_socks(self):
        info = self.add(pid=500)
        elsewhere = self.paths.runtime_dir / 'elsewhere' / '500.sock'
        record = dict(info['record'], messagingSocketPath=str(elsewhere))
        self.assertIn('outside', self.disc.verify_engine(record)[1])
        dotted = dict(info['record'], messagingSocketPath=str(self.paths.cc_socks_dir / '..' / '500.sock'))
        self.assertFalse(self.disc.verify_engine(dotted)[0])

    def test_socket_dir_not_0700(self):
        info = self.add(pid=500)
        os.chmod(self.paths.cc_socks_dir, 0o750)
        ok, reason = self.disc.verify_engine(info['record'])
        self.assertFalse(ok)
        self.assertIn('directory', reason)
        self.assertEqual(self.disc.live_sessions(), [])

    def test_malformed_records(self):
        info = self.add(pid=500)
        for bad in (dict(info['record'], pid='500'), dict(info['record'], pid=True),
                    dict(info['record'], messagingSocketPath=None)):
            with self.subTest(bad=bad):
                self.assertEqual(self.disc.verify_engine(bad), (False, 'malformed registry record'))
        self.registry(600).write_text('[1, 2]')
        self.registry(601).write_text('not json')
        make_file(self.paths.claude_sessions_dir / 'notes.json', '{}')
        self.registry(602).write_text('[' * 200000 + ']' * 200000)
        make_file(self.paths.claude_metadata_dir / 'a' / 'b' / 'local_deep.json', '[' * 200000 + ']' * 200000)
        self.assertEqual([s.pid for s in self.disc.live_sessions()], [500])

    def test_record_pid_must_match_file_name(self):
        self.add(pid=500)
        shutil.copy(self.registry(500), self.registry(501))
        self.assertEqual([s.pid for s in self.disc.live_sessions()], [500])

    def test_registry_symlink_ignored(self):
        self.add(pid=500)
        real = self.registry(500)
        moved = real.with_name('elsewhere.txt')
        real.rename(moved)
        os.symlink(moved, real)
        self.assertEqual(self.disc.live_sessions(), [])

    def test_metadata_join_requires_both_ids(self):
        info = self.add(pid=500)
        meta = claude_metadata_path(self.paths, info['host_id'])
        edit_json(meta, cliSessionId='00000000-0000-4000-8000-000000000000')
        self.assertEqual(self.disc.live_sessions(), [])
        edit_json(meta, cliSessionId=info['session_id'], sessionId='local_someone-else')
        self.assertEqual(self.disc.live_sessions(), [])
        edit_json(meta, sessionId=info['host_id'])
        self.assertEqual(len(self.disc.live_sessions()), 1)

    def test_metadata_missing_or_ambiguous(self):
        info = self.add(pid=500)
        meta = claude_metadata_path(self.paths, info['host_id'])
        copy = meta.parent.parent / 'org2' / meta.name
        copy.parent.mkdir()
        shutil.copy(meta, copy)
        self.assertEqual(self.disc.live_sessions(), [], 'two metadata files for one session: never guess')
        copy.unlink()
        meta.unlink()
        self.assertEqual(self.disc.live_sessions(), [])

    def test_two_live_engines_for_one_session_are_both_dropped(self):
        a = self.add(pid=500)
        self.add(pid=600, host_id=a['host_id'], session_id=a['session_id'])
        self.add(pid=700)
        self.assertEqual([s.pid for s in self.disc.live_sessions()], [700])

    def test_torn_registry_json_is_retried_once(self):
        self.add(pid=500)
        real = discovery._read_bytes
        torn = {'n': 0}

        def flaky(path, *a, **kw):
            if Path(path).parent == self.paths.claude_sessions_dir and torn['n'] < torn['limit']:
                torn['n'] += 1
                return b'{"pid": 50'
            return real(path, *a, **kw)

        with mock.patch.object(discovery, '_read_bytes', flaky):
            torn.update(n=0, limit=1)
            self.assertEqual([s.pid for s in self.disc.live_sessions()], [500])
            self.assertEqual(torn['n'], 1)
            torn.update(n=0, limit=2)
            self.assertEqual(self.disc.live_sessions(), [])      # torn twice: skipped, no exception
            self.assertEqual(torn['n'], 2)

    def test_never_opens_key_files(self):
        self.add(pid=500)
        key = make_file(self.paths.claude_sessions_dir / '500.0123abcd.key', 'secret-token')
        os.chmod(key, 0)
        opened = []
        real_open = os.open

        def spy(path, *a, **kw):
            opened.append(str(path))
            return real_open(path, *a, **kw)

        with mock.patch('os.open', spy):
            self.disc.live_sessions()
            self.disc.saved_sessions('anything')
        self.assertTrue(opened)
        self.assertFalse([p for p in opened if p.endswith('.key')])

    def test_missing_directories(self):
        self.assertEqual(self.disc.live_sessions(), [])
        self.assertEqual(self.disc.saved_sessions('x'), [])

    def test_session_and_by_engine_pid(self):
        a = self.add(pid=500, title='A')
        b = self.add(pid=600, title='B')
        self.assertEqual(self.disc.session(a['host_id']).pid, 500)
        self.assertEqual(self.disc.session(b['host_id']).title, 'B')
        self.assertIsNone(self.disc.session('local_unknown'))
        self.assertEqual(self.disc.by_engine_pid(600).host_session_id, b['host_id'])
        self.assertIsNone(self.disc.by_engine_pid(100))      # the Desktop main process
        self.assertIsNone(self.disc.by_engine_pid(999))
        remove_proc(self.paths, 500)
        self.assertIsNone(self.disc.session(a['host_id']))
        self.assertIsNone(self.disc.by_engine_pid(500))

    def test_metadata_changes_are_picked_up(self):
        info = self.add(pid=500, title='Old title')
        self.assertEqual(self.disc.live_sessions()[0].title, 'Old title')
        meta = claude_metadata_path(self.paths, info['host_id'])
        edit_json(meta, title='A much longer new title')
        self.assertEqual(self.disc.live_sessions()[0].title, 'A much longer new title')


class EngineExeTest(DiscoveryBase):
    def test_is_engine_exe(self):
        root = self.paths.claude_engine_root
        yes = (root / '2.1.288' / '65cc3a14ea00' / 'claude', root / '9.9.9' / 'ffff' / 'claude',
               Path('/home/u/.nvm/lib/node_modules/@anthropic-ai/claude-code/bin/claude.exe'),
               Path('/home/u/.local/bin/claude'), Path(f'{root}/2.1.288/65cc3a14ea00/claude (deleted)'),
               root / '2.1.300' / 'x' / 'claude-engine-renamed')
        no = (None, Path('/usr/bin/python3'), Path('/usr/bin/bash'), self.paths.claude_desktop_exe,
              Path('/usr/lib/chatgpt/resources/codex'), Path('/opt/claudette'))
        for exe in yes:
            with self.subTest(exe=exe):
                self.assertTrue(self.disc.is_engine_exe(exe))
        for exe in no:
            with self.subTest(exe=exe):
                self.assertFalse(self.disc.is_engine_exe(exe))


class SavedSessionsTest(DiscoveryBase):
    def saved(self, title, cwd='/work/old', last=1750000000000, archived=False):
        info = add_saved_claude_session(self.paths, title=title, cwd=cwd, archived=archived)
        edit_json(claude_metadata_path(self.paths, info['host_id']), lastActivityAt=last)
        return info

    def test_fuzzy_title_and_cwd_match(self):
        a = self.saved('Fix login bug', cwd='/work/auth-service')
        self.saved('Write release notes', cwd='/work/docs')
        rows = self.disc.saved_sessions('login')
        self.assertEqual([r.host_session_id for r in rows], [a['host_id']])
        self.assertIsInstance(rows[0], SavedClaudeSession)
        self.assertEqual((rows[0].session_id, rows[0].title, rows[0].cwd, rows[0].last_activity_ms),
                         (a['session_id'], 'Fix login bug', '/work/auth-service', 1750000000000))
        self.assertEqual([r.title for r in self.disc.saved_sessions('AUTH')], ['Fix login bug'])
        self.assertEqual([r.title for r in self.disc.saved_sessions('login auth')], ['Fix login bug'])
        self.assertEqual([r.title for r in self.disc.saved_sessions('loign')], ['Fix login bug'])   # typo
        self.assertEqual([r.title for r in self.disc.saved_sessions('releas')], ['Write release notes'])
        self.assertEqual(self.disc.saved_sessions('login docs'), [])
        self.assertEqual(self.disc.saved_sessions('payments'), [])

    def test_blank_query_lists_nothing(self):
        self.saved('Fix login bug')
        self.assertEqual(self.disc.saved_sessions(''), [])
        self.assertEqual(self.disc.saved_sessions('  -- '), [])

    def test_excludes_live_and_archived(self):
        live = self.add(pid=500, title='Login live')
        self.saved('Login archived', archived=True)
        old = self.saved('Login old')
        self.assertEqual([r.host_session_id for r in self.disc.saved_sessions('login')], [old['host_id']])
        remove_proc(self.paths, 500)                        # engine gone: now it is a saved session
        self.assertEqual({r.host_session_id for r in self.disc.saved_sessions('login')},
                         {old['host_id'], live['host_id']})

    def test_most_recent_first_and_limit(self):
        for i, last in enumerate((1000, 3000, 2000, 4000)):
            self.saved(f'Login task {i}', last=last)
        self.assertEqual([r.last_activity_ms for r in self.disc.saved_sessions('login')], [4000, 3000, 2000, 1000])
        self.assertEqual([r.last_activity_ms for r in self.disc.saved_sessions('login', limit=2)], [4000, 3000])
        self.assertEqual(self.disc.saved_sessions('login', limit=0), [])

    def test_default_limit_is_ten(self):
        for i in range(12):
            self.saved(f'Login task {i}', last=i)
        self.assertEqual(len(self.disc.saved_sessions('login')), 10)

    def test_bad_metadata_files_skipped(self):
        self.saved('Login good')
        make_file(self.paths.claude_metadata_dir / 'a' / 'b' / 'local_bad.json', '{broken')
        make_file(self.paths.claude_metadata_dir / 'a' / 'b' / 'local_list.json', '[]')
        make_file(self.paths.claude_metadata_dir / 'a' / 'b' / 'local_noid.json', json.dumps({'title': 'Login x'}))
        self.assertEqual([r.title for r in self.disc.saved_sessions('login')], ['Login good'])


class GoneForGoodTest(DiscoveryBase):
    """A pair ends when Desktop's own records say its Claude session was archived or deleted.
    Anything unreadable or unexpected is not proof, so it never ends a pair."""

    def setUp(self):
        super().setUp()
        self.live = self.add(pid=500)
        self.saved = add_saved_claude_session(self.paths, title='Saved')

    def test_open_and_saved_sessions_are_not_gone(self):
        self.assertFalse(self.disc.gone_for_good(self.live['host_id']))
        remove_proc(self.paths, 500)                      # closed (engine gone) is not gone for good
        self.assertFalse(self.disc.gone_for_good(self.live['host_id']))
        self.assertFalse(self.disc.gone_for_good(self.saved['host_id']))

    def test_archived_is_gone(self):
        edit_json(claude_metadata_path(self.paths, self.live['host_id']), isArchived=True)
        self.assertTrue(self.disc.gone_for_good(self.live['host_id']))
        edit_json(claude_metadata_path(self.paths, self.live['host_id']), isArchived='yes')   # only exactly true
        self.assertFalse(self.disc.gone_for_good(self.live['host_id']))

    def test_deleted_metadata_is_gone(self):
        claude_metadata_path(self.paths, self.live['host_id']).unlink()
        self.assertTrue(self.disc.gone_for_good(self.live['host_id']))
        self.assertTrue(self.disc.gone_for_good('local_never-existed'))

    def test_no_readable_metadata_at_all_is_not_proof(self):
        claude_metadata_path(self.paths, self.live['host_id']).unlink()
        claude_metadata_path(self.paths, self.saved['host_id']).unlink()    # moved or unreadable: can't tell
        self.assertFalse(self.disc.gone_for_good(self.live['host_id']))
        shutil.rmtree(self.paths.claude_metadata_dir)
        self.assertFalse(self.disc.gone_for_good(self.live['host_id']))

    def test_unreadable_own_metadata_is_not_proof(self):
        meta = claude_metadata_path(self.paths, self.live['host_id'])
        meta.write_text('{"sessionId": "local_')                               # a torn write
        self.assertFalse(self.disc.gone_for_good(self.live['host_id']))
        meta.write_text(json.dumps({'title': 'no ids'}))
        self.assertFalse(self.disc.gone_for_good(self.live['host_id']))

    def test_two_metadata_files_must_both_be_archived(self):
        meta = claude_metadata_path(self.paths, self.live['host_id'])
        copy = meta.parent.parent / 'org2' / meta.name
        copy.parent.mkdir()
        shutil.copy(meta, copy)
        edit_json(meta, isArchived=True)
        self.assertFalse(self.disc.gone_for_good(self.live['host_id']))
        edit_json(copy, isArchived=True)
        self.assertTrue(self.disc.gone_for_good(self.live['host_id']))

    def test_unsafe_ids_are_never_gone(self):
        for bad in ('', '*', '../x', 'local_*', 'a/b', None, 42):
            with self.subTest(bad=bad):
                self.assertFalse(self.disc.gone_for_good(bad))


if __name__ == '__main__':
    unittest.main()
