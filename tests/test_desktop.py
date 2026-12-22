"""Native monitor tests. Set SPARK_SESSION_RELAY_DESKTOP_TESTS=1 to also exercise GTK on a display."""
from datetime import datetime, timedelta
import http.client
import http.server
import json
import os
from pathlib import Path
import tempfile
import threading
import unittest
from unittest.mock import patch

from spark_session_relay import desktop_feed as feed
from spark_session_relay import desktop_notice
from spark_session_relay.config import Paths
from spark_session_relay.desktop_style import appearance
from spark_session_relay.install_desktop import desktop_entry, install
from tests.test_board import sample_snapshot


class DesktopStyle(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.config = Path(directory.name) / 'config.toml'

    def test_codex_desktop_preferences_and_standalone_defaults(self):
        self.assertEqual(appearance(self.config), ('system', 14, 12))
        settings = '[desktop]\nappearanceTheme="dark"\nsansFontSize=15\ncodeFontSize=13\n'
        self.config.write_text(settings)
        self.assertEqual(appearance(self.config), ('dark', 15, 13))
        self.assertEqual(self.config.read_text(), settings)
        self.config.write_text('[desktop]\nappearanceTheme="light"')
        self.assertEqual(appearance(self.config), ('light', 14, 12))
        for bad in ('bad toml', 'desktop=false', 'appearanceTheme="dark"',
                    '[desktop]\nappearanceTheme=[]\nsansFontSize="20px"\ncodeFontSize=inf',
                    '[desktop]\nsansFontSize=-1\ncodeFontSize=2000'):
            self.config.write_text(bad)
            self.assertEqual(appearance(self.config), ('system', 14, 12))

    @unittest.skipUnless(os.environ.get('SPARK_SESSION_RELAY_DESKTOP_TESTS') == '1', 'requires a GTK display')
    def test_native_palette_tracks_mode_with_codex_text_sizes(self):
        from spark_session_relay.desktop import Adw, Gdk, Gtk, Pango, apply_style

        Adw.init()
        manager = Adw.StyleManager.get_default()
        self.addCleanup(manager.set_color_scheme, manager.get_color_scheme())
        css = Gtk.CssProvider()
        errors = []
        css.connect('parsing-error', lambda provider, section, error: errors.append(str(error)))
        self.config.write_text('[desktop]\nappearanceTheme="dark"\nsansFontSize=15\ncodeFontSize=13')
        apply_style(css, self.config)
        self.addCleanup(Gtk.StyleContext.remove_provider_for_display, Gdk.Display.get_default(), css)
        self.assertEqual(errors, [])
        window = Gtk.Window(css_classes=['relay'])
        self.addCleanup(window.destroy)
        code = Gtk.Label(label='1234', css_classes=['code'])
        window.set_child(code)
        window.set_opacity(0)
        window.present()  # GTK propagates live style changes to mapped windows.
        self.assertTrue(manager.get_dark())
        self.assertGreater(window.get_color().red, .8)
        for widget, family, size in ((window, 'Liberation Sans', 15), (code, 'Liberation Mono', 13)):
            font = widget.get_pango_context().get_font_description()
            self.assertIn(family, font.get_family())
            self.assertEqual(font.get_size(), size * Pango.SCALE)
        manager.set_color_scheme(Adw.ColorScheme.FORCE_LIGHT)
        self.assertLess(window.get_color().red, .2)


class CloseReminder(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.paths = Paths.for_test(directory.name)
        self.path = self.paths.close_notice

    def test_personal_expiry_persists_until_next_calendar_month(self):
        self.assertFalse(desktop_notice.hidden(self.path))
        for start, expiry in (
                (datetime(2026, 12, 18, 9, 15), datetime(2027, 1, 18, 9, 15)),
                (datetime(2027, 1, 31, 12), datetime(2027, 2, 28, 12)),
                (datetime(2028, 1, 31, 12), datetime(2028, 2, 29, 12)),
                (datetime(2028, 3, 31, 12), datetime(2028, 4, 30, 12))):
            with self.subTest(start=start):
                desktop_notice.hide_for_month(self.path, start)
                self.assertTrue(desktop_notice.hidden(self.path, start))
                self.assertTrue(desktop_notice.hidden(self.path, expiry - timedelta(seconds=1)))
                self.assertFalse(desktop_notice.hidden(self.path, expiry))
                self.assertFalse(desktop_notice.hidden(self.path, expiry + timedelta(days=1)))
        self.assertEqual(list(self.paths.state_dir.iterdir()), [self.path])
        self.assertEqual(self.path.stat().st_mode & 0o777, 0o600)

    def test_invalid_preferences_show_the_reminder(self):
        self.path.parent.mkdir()
        for raw in ('broken', '{}', 'null', '{"hide_until": "forever"}', '{"hide_until": 1e99}'):
            self.path.write_text(raw)
            self.assertFalse(desktop_notice.hidden(self.path))

    def test_write_failure_does_not_prevent_closing(self):
        with patch.object(desktop_notice, 'atomic_json_write', side_effect=OSError('full')), \
                self.assertLogs('spark_session_relay.desktop_notice', level='WARNING'):
            desktop_notice.hide_for_month(self.path)
        self.assertFalse(desktop_notice.hidden(self.path))

    @unittest.skipUnless(os.environ.get('SPARK_SESSION_RELAY_DESKTOP_TESTS') == '1', 'requires a GTK display')
    def test_gtk_cancel_close_and_reopen(self):
        from spark_session_relay.desktop import Adw, Monitor
        from gi.repository import Gio

        app = Adw.Application(application_id='local.sparksessionrelay.Test', flags=Gio.ApplicationFlags.NON_UNIQUE)
        app.register()

        def request_close():
            window = Monitor(app)
            self.addCleanup(window.destroy)
            window.set_opacity(0)
            window.present()
            window.close()
            return window, window.get_visible_dialog()

        with patch.object(Paths, 'default', return_value=self.paths):
            window, dialog = request_close()
            self.assertEqual(dialog.get_close_response(), 'cancel')
            self.assertFalse(dialog.get_extra_child().get_active())
            dialog.get_extra_child().set_active(True)
            dialog.close()
            self.assertIn(window, app.get_windows())
            self.assertFalse(self.path.exists())
            window.destroy()

            for checked in (False, True):
                window, dialog = request_close()
                dialog.get_extra_child().set_active(checked)
                dialog.emit('response', 'close')
                self.assertNotIn(window, app.get_windows())
                self.assertEqual(desktop_notice.hidden(self.path), checked)

            window, dialog = request_close()
            self.assertIsNone(dialog)
            self.assertNotIn(window, app.get_windows())


class Connections(unittest.TestCase):
    def test_only_connection_information_reaches_the_view(self):
        raw = sample_snapshot()
        raw['pairs'][0].update(attention='Claude is waiting. Check for a prompt.',
                               waiting_for=['claude', 'antigravity'], body='secret message')
        raw['antigravity'] = {'online': False, 'sessions': [{'title': 'unpaired AG session'}]}
        view = feed.decode(json.dumps(raw))
        self.assertEqual(view.count, 2)
        self.assertEqual(view.groups[0].title, '')
        link = view.groups[0].links[0]
        self.assertEqual(link.alert, 'Claude is waiting')
        self.assertEqual(link.waiting, 'Claude')
        self.assertEqual(link.code, '7f3a')
        self.assertEqual([tone for _, tone in view.apps], ['ok', 'warn', 'bad'])
        for hidden in ('secret message', 'unpaired AG session', 'Spare task', 'Check for a prompt',
                       'ChatGPT changed', 'Asking a question'):
            self.assertNotIn(hidden, repr(view))

    def test_partial_and_complete_triangles_with_other_connections(self):
        raw = sample_snapshot()
        raw['pairs'][0]['team'] = 1
        raw['pairs'].append(dict(antigravity='星空', codex='Fix login bug', team=1))
        team, other = feed.decode(json.dumps(raw)).groups
        self.assertEqual((team.title, team.missing), ('Team 1', 'Claude and Antigravity unlinked'))
        self.assertEqual((other.title, len(other.links)), ('Other connections', 1))
        raw['pairs'].append(dict(antigravity='星空', claude='Login review', team=1))
        group = feed.decode(json.dumps(raw)).groups[0]
        self.assertEqual(group.missing, '')
        self.assertEqual(len(group.links), 3)
        self.assertEqual(group.links[-1].endpoints[-1], ('antigravity', '星空'))

    def test_claude_inbox_depends_on_mode(self):
        raw = sample_snapshot()
        raw['claude_inbox'] = {'configured': 'conditional'}
        self.assertEqual(feed.decode(json.dumps(raw)).apps[0], ('varies by mode', 'unknown'))

    def test_unavailable_and_invalid_rows(self):
        raw = {'relay': {'version': '3.3.0', 'degraded': 'diagnostic', 'paused': True},
               'pairs': [None, {'codex': 'one'}, {'codex': '', 'claude': None, 'since': 'bad'}]}
        view = feed.decode(json.dumps(raw))
        self.assertEqual(view.count, 1)
        self.assertTrue(view.degraded and view.paused)
        self.assertEqual(view.groups[0].links[0].since, 0)
        self.assertEqual([tone for _, tone in view.apps], ['unknown'] * 3)
        self.assertNotIn('diagnostic', repr(view))
        for body in ('[]', '{}', 'invalid', '{"relay":{"version":"2.1"},"pairs":[]}',
                     '{"relay":{"version":"3.3.0"},"pairs":null}'):
            with self.assertRaises(ValueError):
                feed.decode(body)

    def test_age(self):
        self.assertEqual(feed.age(0, 100), '')
        for seconds, expected in ((-2, 'Just now'), (60, '1 min'), (3599, '59 min'),
                                  (3600, '1 hr'), (86400, '1 day'), (172800, '2 days')):
            self.assertEqual(feed.age(100, 100 + seconds), expected)


class ConnectionFeed(unittest.TestCase):
    def serve(self, body, status=200, content='text/event-stream; charset=utf-8'):
        seen = []

        class Handler(http.server.BaseHTTPRequestHandler):
            def do_GET(self):
                seen.append((self.path, self.headers.get('Accept')))
                self.send_response(status)
                self.send_header('Content-Type', content)
                self.send_header('Content-Length', str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *args):
                pass

        server = http.server.HTTPServer(('127.0.0.1', 0), Handler)
        threading.Thread(target=server.serve_forever, args=(0.01,), daemon=True).start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        return server.server_port, seen

    def test_reads_only_events_and_skips_heartbeats(self):
        raw = sample_snapshot()
        data = json.dumps(raw).encode()
        raw['pairs'] = []
        empty = json.dumps(raw).encode()
        port, seen = self.serve(b'retry: 5000\n\ndata: ' + data + b'\n\n: ping\n\ndata: ' + empty + b'\n\n')
        self.assertEqual([x.count for x in feed.events(port=port)], [2, 0])
        self.assertEqual(seen, [('/events', 'text/event-stream')])

    def test_bad_streams_and_oversized_status_fail_closed(self):
        for args in ((b': status unavailable\n\n',), (b'bad', 200, 'text/html'), (b'', 302)):
            port, _ = self.serve(*args)
            with self.assertRaises(ValueError):
                list(feed.events(port=port))
        port, _ = self.serve(b' ' * 129)
        with patch.object(feed, 'MAX_BYTES', 128), self.assertRaises(http.client.HTTPException):
            feed.fetch_status(port=port)

    def test_falls_back_to_polling_marks_outage_and_reconnects(self):
        body = json.dumps(sample_snapshot())
        snapshot = feed.decode(body)
        seen = []

        def publish(mode, data):
            seen.append((mode, data))
            if mode == 'live':
                reader.stop()

        reader = feed.Feed(publish)
        with patch.object(feed, 'events', side_effect=[ConnectionRefusedError(), iter(()), iter([snapshot])]), \
                patch.object(feed, 'fetch_status', side_effect=[(200, body), (503, b'')]), \
                patch.object(feed, 'RETRY_SECONDS', 0):
            reader.run()
        self.assertEqual(seen, [('polling', snapshot), ('offline', None), ('live', snapshot)])

    def test_close_during_poll_does_not_update_a_closed_window(self):
        reader = feed.Feed(lambda *args: self.fail('update after stop'))

        def close():
            reader.stop()
            return 200, json.dumps(sample_snapshot())

        with patch.object(feed, 'events', return_value=iter(())), patch.object(feed, 'fetch_status', close):
            reader.run()


class DesktopEntry(unittest.TestCase):
    def test_repeat_install_has_one_app_and_one_icon(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            entry = install(root)
            self.assertEqual(entry, install(root))
            self.assertEqual(list((root / 'applications').iterdir()), [entry])
            self.assertEqual([i.name for i in root.rglob('*.svg')], [feed.APP_ID + '.svg'])
            text = entry.read_text()
            self.assertIn('StartupWMClass=' + feed.APP_ID, text)
            self.assertIn('Icon=' + feed.APP_ID, text)
            self.assertIn('open-spark-session-relay.py"', text)
            self.assertNotIn('http:', text)

    def test_launcher_path_is_quoted(self):
        entry = desktop_entry(Path('/home/test/Work 50%'))
        self.assertIn('Exec=/usr/bin/python3 "/home/test/Work 50%%/open-spark-session-relay.py"', entry)
        with self.assertRaises(ValueError):
            desktop_entry(Path('bad\npath'))
