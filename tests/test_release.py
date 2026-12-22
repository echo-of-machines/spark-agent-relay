"""Release layout checks. All installation writes go to a disposable home."""
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from spark_session_relay.antigravity import install as helper

from spark_session_relay.antigravity.install import install
from spark_session_relay.config import Paths
from spark_session_relay.desktop_feed import APP_ID
from spark_session_relay.install_desktop import install as install_monitor


class ReleaseLayout(unittest.TestCase):
    def test_standalone_artifacts(self):
        root = Path(__file__).resolve().parent.parent
        self.assertTrue((root / 'spark-session-relay').stat().st_mode & 0o111)
        self.assertTrue((root / 'skill/spark-session-relay/SKILL.md').is_file())
        with tempfile.TemporaryDirectory() as directory:
            entry = install_monitor(Path(directory), root)
            self.assertIn(str(root / 'open-spark-session-relay.py'), entry.read_text())
            self.assertEqual(entry.stem, APP_ID)

    def test_helper_install_reports_concurrent_edit_without_overwriting_it(self):
        with tempfile.TemporaryDirectory() as directory:
            home = Path(directory)
            config = home / '.gemini/config/config.json'
            config.parent.mkdir(parents=True)
            config.write_text('{}')
            original = Path.read_bytes
            def concurrent_edit(path):
                first_read = original(path)
                if path == config and first_read == b'{}':
                    config.write_text('{"other": true}')
                return first_read

            with patch.object(Path, 'home', return_value=home), patch.object(Path, 'read_bytes', concurrent_edit):
                with self.assertRaisesRegex(SystemExit, 'configuration changed'):
                    helper.main()
            self.assertEqual(config.read_text(), '{"other": true}')
            self.assertEqual({p.name for p in config.parent.iterdir()}, {'sidecars', 'config.json'})

    def test_installing_optional_helper_twice_preserves_other_entries(self):
        with tempfile.TemporaryDirectory() as directory:
            paths = Paths.for_test(directory)
            config = paths.home / '.gemini/config/config.json'
            config.parent.mkdir(parents=True)
            data = {'sidecars': {'unrelated': {'enabled': False}}, 'other': ['retain']}
            config.write_text(json.dumps(data))
            install(paths.home)
            data['sidecars']['spark-session-relay'] = {'enabled': True}
            self.assertEqual(json.loads(config.read_text()), data)
            initial = config.read_bytes()
            install(paths.home)
            self.assertEqual(config.read_bytes(), initial)
            directory = config.parent / 'sidecars/spark-session-relay'
            self.assertEqual(json.loads((directory / 'sidecar.json').read_text())['display_name'],
                             'Spark Session Relay')
            self.assertIn(paths.antigravity_socket.name, (directory / 'sidecar.py').read_text())
