import tempfile
import unittest
from pathlib import Path

from spark_session_relay.procfs import Proc
from tests.fakes import remove_proc, test_paths, write_proc


class ProcTest(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.paths = test_paths(self._tmp.name)
        self.proc = Proc(self.paths.proc_root)

    def tearDown(self):
        self._tmp.cleanup()

    def test_default_root_is_real_proc(self):
        self.assertEqual(Proc().root, Path('/proc'))

    def test_exists(self):
        write_proc(self.paths, 42, ppid=1)
        self.assertTrue(self.proc.exists(42))
        self.assertFalse(self.proc.exists(43))
        self.assertFalse(self.proc.exists(0))
        self.assertFalse(self.proc.exists(-1))

    def test_start_time_is_field_22(self):
        write_proc(self.paths, 42, ppid=7, start='987654')
        self.assertEqual(self.proc.start_time(42), '987654')

    def test_start_time_survives_parens_and_spaces_in_comm(self):
        write_proc(self.paths, 42, ppid=7, start='555', comm='evil) S 1 2 3 (x')
        self.assertEqual(self.proc.start_time(42), '555')
        self.assertEqual(self.proc.ppid(42), 7)

    def test_start_time_missing_pid_raises(self):
        with self.assertRaises(ProcessLookupError):
            self.proc.start_time(99)

    def test_start_time_malformed_stat_raises(self):
        d = write_proc(self.paths, 42, ppid=1)
        (d / 'stat').write_text('garbage')
        with self.assertRaises(ProcessLookupError):
            self.proc.start_time(42)
        with self.assertRaises(ProcessLookupError):
            self.proc.ppid(42)

    def test_ppid(self):
        write_proc(self.paths, 42, ppid=17)
        self.assertEqual(self.proc.ppid(42), 17)
        with self.assertRaises(ProcessLookupError):
            self.proc.ppid(99)

    def test_exe(self):
        write_proc(self.paths, 42, ppid=1, exe='/opt/app/bin/tool')
        self.assertEqual(self.proc.exe(42), Path('/opt/app/bin/tool'))

    def test_exe_unreadable_is_none(self):
        write_proc(self.paths, 42, ppid=1)          # no exe link (kernel thread / zombie)
        self.assertIsNone(self.proc.exe(42))
        self.assertIsNone(self.proc.exe(99))

    def test_cmdline(self):
        write_proc(self.paths, 42, ppid=1, cmdline=['/bin/tool', '--flag=a b', '', 'last'])
        self.assertEqual(self.proc.cmdline(42), ['/bin/tool', '--flag=a b', '', 'last'])

    def test_cmdline_missing_or_empty(self):
        write_proc(self.paths, 42, ppid=1)
        self.assertEqual(self.proc.cmdline(42), [])
        self.assertEqual(self.proc.cmdline(99), [])

    def test_environ_var_returns_only_that_variable(self):
        write_proc(self.paths, 42, ppid=1, environ={
            'CODEX_THREAD_ID_OLD': 'wrong', 'SECRET_TOKEN': 'sk-123', 'CODEX_THREAD_ID': 'abc=def'})
        self.assertEqual(self.proc.environ_var(42, 'CODEX_THREAD_ID'), 'abc=def')
        self.assertEqual(self.proc.environ_var(42, 'CODEX_THREAD'), None)
        self.assertIsNone(self.proc.environ_var(42, 'MISSING'))

    def test_environ_var_first_occurrence_wins(self):
        d = write_proc(self.paths, 42, ppid=1)
        (d / 'environ').write_bytes(b'A=1\0A=2\0')
        self.assertEqual(self.proc.environ_var(42, 'A'), '1')

    def test_environ_var_unreadable_or_bad_name(self):
        self.assertIsNone(self.proc.environ_var(99, 'A'))
        write_proc(self.paths, 42, ppid=1, environ={'A': '1'})
        self.assertIsNone(self.proc.environ_var(42, ''))
        self.assertIsNone(self.proc.environ_var(42, 'A=1'))

    def test_ancestors_walks_to_init(self):
        write_proc(self.paths, 10, ppid=1)
        write_proc(self.paths, 20, ppid=10)
        write_proc(self.paths, 30, ppid=20)
        self.assertEqual(self.proc.ancestors(30), [30, 20, 10])

    def test_ancestors_stops_at_missing_parent(self):
        write_proc(self.paths, 20, ppid=10)
        write_proc(self.paths, 30, ppid=20)
        self.assertEqual(self.proc.ancestors(30), [30, 20])

    def test_ancestors_of_missing_pid_is_empty(self):
        self.assertEqual(self.proc.ancestors(30), [])
        self.assertEqual(self.proc.ancestors(1), [])
        self.assertEqual(self.proc.ancestors(0), [])

    def test_ancestors_stops_at_zero(self):
        write_proc(self.paths, 2, ppid=0)            # kthreadd-style parent 0
        write_proc(self.paths, 5, ppid=2)
        self.assertEqual(self.proc.ancestors(5), [5, 2])

    def test_ancestors_max_depth_and_cycles(self):
        for pid in range(100, 110):
            write_proc(self.paths, pid, ppid=pid + 1)
        write_proc(self.paths, 110, ppid=1)
        self.assertEqual(self.proc.ancestors(100, max_depth=3), [100, 101, 102])
        write_proc(self.paths, 200, ppid=201)
        write_proc(self.paths, 201, ppid=200)
        self.assertEqual(self.proc.ancestors(200), [200, 201])

    def test_vanished_process(self):
        write_proc(self.paths, 42, ppid=1, exe='/bin/x', cmdline=['x'], environ={'A': '1'})
        remove_proc(self.paths, 42)
        self.assertFalse(self.proc.exists(42))
        self.assertIsNone(self.proc.exe(42))
        self.assertEqual(self.proc.cmdline(42), [])
        self.assertIsNone(self.proc.environ_var(42, 'A'))


if __name__ == '__main__':
    unittest.main()
