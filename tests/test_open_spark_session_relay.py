import http.server
import importlib.machinery
import importlib.util
import io
import json
import threading
import unittest
from pathlib import Path
from types import SimpleNamespace

ROOT = Path(__file__).resolve().parent.parent


def load():
    loader = importlib.machinery.SourceFileLoader('open_spark_session_relay', str(ROOT / 'open-spark-session-relay.py'))
    spec = importlib.util.spec_from_loader('open_spark_session_relay', loader)
    module = importlib.util.module_from_spec(spec)
    loader.exec_module(module)
    return module


class FakeCli:
    def __init__(self, up=False, start_result=None):
        self.up, self.start_result, self.started = up, start_result, 0

    def api_socket(self, env):
        return '/run/user/1000/spark-session-relay/api.sock'

    def ping(self, path):
        return self.up

    def autostart(self, path, env, runner, sleep, clock):
        self.started += 1
        return self.start_result


V3_STATUS = (200, json.dumps({'relay': {'version': '3.0.0', 'degraded': None}}).encode())


class FakeBoard:
    """What answers on port 7789: a list of answers, each (status, body) or an exception to raise.
    The last one repeats."""

    def __init__(self, *answers):
        self.answers, self.calls = list(answers or [V3_STATUS]), 0

    def __call__(self):
        self.calls += 1
        answer = self.answers[0] if len(self.answers) == 1 else self.answers.pop(0)
        if isinstance(answer, BaseException):
            raise answer
        return answer


class FakeTime:
    def __init__(self):
        self.now = 0.0

    def sleep(self, seconds):
        self.now += seconds

    def clock(self):
        return self.now


class OpenSparkSessionRelay(unittest.TestCase):
    def run_main(self, cli, argv=(), board=None):
        mod = load()
        opened, launched, out, fake_time = [], [], io.StringIO(), FakeTime()
        self.board = board or FakeBoard()
        code = mod.main(list(argv), cli=cli, open_app=lambda: opened.append('native') or 0, launch=launched.append, out=out, env={},
                        fetch_status=self.board, sleep=fake_time.sleep, clock=fake_time.clock)
        return code, opened, launched, out.getvalue()

    def test_reuses_running_relay_and_opens_native_app(self):
        cli = FakeCli(up=True)
        code, opened, launched, _ = self.run_main(cli)
        self.assertEqual((code, cli.started, opened, launched), (0, 0, ['native'], []))

    def test_starts_relay_when_down(self):
        cli = FakeCli(up=False, start_result=None)
        code, opened, _, _ = self.run_main(cli)
        self.assertEqual((code, cli.started, opened), (0, 1, ['native']))

    def test_reports_start_failure_and_opens_nothing(self):
        cli = FakeCli(up=False, start_result={'exit': 5, 'result': 'hung', 'text': 'relay hung', 'data': {}})
        code, opened, _, out = self.run_main(cli)
        self.assertEqual((code, opened), (5, []))
        self.assertIn('relay hung', out)

    def test_headless_start_and_legacy_alias_do_not_open_a_window(self):
        for flag in ('--no-browser', '--no-window'):
            code, opened, _, _ = self.run_main(FakeCli(up=True), [flag])
            self.assertEqual((code, opened, self.board.calls), (0, [], 0))

    # -- review C24: open the board only when port 7789 really is the Spark Session Relay v3 board ----------------

    def test_another_program_on_port_7789_is_named_and_not_opened(self):
        board = FakeBoard((404, b'<html>Spark Session Relay (v2) operator room</html>'))
        code, opened, _, out = self.run_main(FakeCli(up=True), board=board)
        self.assertNotEqual(code, 0)
        self.assertEqual(opened, [])
        self.assertIn('not the Spark Session Relay v3 board (HTTP 404)', out)
        self.assertIn('which service owns the port', out)
        self.assertIn('30 s', out)

    def test_an_older_relay_version_is_not_opened(self):
        board = FakeBoard((200, json.dumps({'relay': {'version': '2.9.1'}}).encode()))
        code, opened, _, out = self.run_main(FakeCli(up=True), board=board)
        self.assertEqual((code != 0, opened), (True, []))
        self.assertIn('version 2.9.1', out)

    def test_a_reply_that_is_not_spark_session_relay_status_is_not_opened(self):
        for body in (b'not json', b'[]', json.dumps({'relay': 'x'}).encode(), json.dumps({}).encode()):
            code, opened, _, out = self.run_main(FakeCli(up=True), board=FakeBoard((200, body)))
            self.assertEqual((code != 0, opened), (True, []), body)
            self.assertIn('not the Spark Session Relay v3 board', out)

    def test_the_v3_boards_own_status_error_is_not_blamed_on_another_program(self):
        board = FakeBoard((503, json.dumps({'error': 'status unavailable'}).encode()))
        code, opened, _, out = self.run_main(FakeCli(up=True), board=board)
        self.assertEqual((code != 0, opened), (True, []))
        self.assertIn('cannot read the relay', out)
        self.assertNotIn('v2', out)

    def test_a_board_that_comes_up_shortly_after_a_fresh_start_is_opened(self):
        board = FakeBoard(ConnectionRefusedError(111, 'Connection refused'),
                          ConnectionRefusedError(111, 'Connection refused'), V3_STATUS)
        code, opened, _, _ = self.run_main(FakeCli(up=False), board=board)
        self.assertEqual((code, opened, board.calls), (0, ['native'], 3))

    def test_a_board_that_never_answers_is_explained_not_opened(self):
        board = FakeBoard(ConnectionRefusedError(111, 'Connection refused'))
        code, opened, _, out = self.run_main(FakeCli(up=True), board=board)
        self.assertEqual((code != 0, opened), (True, []))
        self.assertIn('nothing answers on http://127.0.0.1:7789/', out)
        self.assertIn('Connection refused', out)
        self.assertIn('every 30 s', out)
        self.assertGreater(board.calls, 2)                    # it waited a little before giving up

    def test_real_fetch_reads_status_json_with_an_allowed_host_header(self):
        seen = {}

        class Handler(http.server.BaseHTTPRequestHandler):
            def do_GET(self):
                seen['path'], seen['host'] = self.path, self.headers['Host']
                body = V3_STATUS[1] if self.path == '/status.json' else b'no'
                self.send_response(200 if self.path == '/status.json' else 404)
                self.send_header('Content-Length', str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *args):
                pass
        server = http.server.ThreadingHTTPServer(('127.0.0.1', 0), Handler)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        port = server.server_address[1]
        status, body = load().fetch_status(port=port)
        self.assertEqual((status, json.loads(body)['relay']['version']), (200, '3.0.0'))
        self.assertEqual((seen['path'], seen['host']), ('/status.json', f'127.0.0.1:{port}'))

    def test_with_codex_launches_official_app_without_waiting(self):
        _, opened, launched, _ = self.run_main(FakeCli(up=True), ['--with-codex'])
        self.assertEqual(launched, [['/usr/bin/chatgpt']])
        self.assertEqual(opened, ['native'])

    def test_loads_real_cli_helpers(self):
        cli = load().load_cli()
        for name in ('api_socket', 'ping', 'autostart'):
            self.assertTrue(callable(getattr(cli, name)))


if __name__ == '__main__':
    unittest.main()
