"""Tests for the spark-session-relay script.

The script has no .py suffix and must not import the spark_session_relay package, so it is
loaded with SourceFileLoader. A fake relay (http.server over a temporary unix
socket), a fake systemd-run and a fake clock replace every real dependency.
"""
import ast
import errno
import http.server
import importlib.machinery
import importlib.util
import io
import json
import os
import socket
import socketserver
import subprocess
import sys
import tempfile
import threading
import types
import unittest
import uuid
from pathlib import Path
from unittest import mock

from spark_session_relay import config

ROOT = Path(__file__).resolve().parent.parent
CLI_PATH = ROOT / 'spark-session-relay'


def load_cli(path=CLI_PATH, name='spark_session_relay_cli'):
    """Import the suffix-less script (without leaving a stray .pyc in the repo root)."""
    loader = importlib.machinery.SourceFileLoader(name, str(path))
    spec = importlib.util.spec_from_loader(name, loader)
    module = importlib.util.module_from_spec(spec)
    saved, sys.dont_write_bytecode = sys.dont_write_bytecode, True
    try:
        loader.exec_module(module)
    finally:
        sys.dont_write_bytecode = saved
    return module


CLI = load_cli()

ALREADY = ('Failed to start transient service unit: '
           'Unit spark-session-relay.service was already loaded or has a fragment file.\n')


class FakeTime:
    """clock/sleep pair; sleeping advances the clock and fires due hooks."""

    def __init__(self):
        self.now = 1000.0
        self.slept = 0.0
        self.hooks = []

    def clock(self):
        return self.now

    def sleep(self, seconds):
        self.now += seconds
        self.slept += seconds
        for hook in list(self.hooks):
            if self.slept >= hook[0]:
                self.hooks.remove(hook)
                hook[1]()


class FakeRunner:
    """Stands in for systemd-run: records argv/env, optionally 'starts' the relay."""

    def __init__(self, returncode=0, stdout='', stderr='', on_run=None, raises=None):
        self.returncode, self.stdout, self.stderr = returncode, stdout, stderr
        self.on_run, self.raises = on_run, raises
        self.calls = []

    def __call__(self, argv, env):
        self.calls.append((list(argv), dict(env)))
        if self.raises:
            raise self.raises
        if self.on_run:
            self.on_run()
        return types.SimpleNamespace(returncode=self.returncode, stdout=self.stdout, stderr=self.stderr)


class FakeRelay:
    """HTTP over a unix socket, like relayd's API. Records every request."""

    def __init__(self, path, reply=None, mode='answer'):
        self.path = Path(path)
        self.reply = reply or (lambda op, payload: {'exit': 0, 'result': 'ok',
                                                    'text': f'did {op}\nNEXT: carry on.', 'data': {}})
        self.mode = mode            # answer | drop | hang | garbage | http500
        self.requests = []
        self.release = threading.Event()

    def start(self):
        relay = self

        class Handler(http.server.BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def _answer(self, status, raw):
                self.send_response(status)
                self.send_header('Content-Type', 'application/json')
                self.send_header('Content-Length', str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

            def do_GET(self):
                relay.requests.append({'method': 'GET', 'path': self.path, 'headers': dict(self.headers)})
                if self.path == '/v1/ping':
                    self._answer(200, json.dumps({'exit': 0, 'result': 'pong', 'text': 'relay up',
                                                  'data': {'version': '3.0.0'}}).encode())
                else:
                    self._answer(404, b'{}')

            def do_POST(self):
                raw = self.rfile.read(int(self.headers.get('Content-Length', 0)))
                payload = json.loads(raw.decode('utf-8'))
                relay.requests.append({'method': 'POST', 'path': self.path, 'headers': dict(self.headers),
                                       'json': payload})
                if relay.mode == 'drop':
                    return                      # close without answering
                if relay.mode == 'hang':
                    relay.release.wait(5)
                    return
                if relay.mode == 'garbage':
                    self._answer(200, b'not json at all')
                elif relay.mode == 'http500':
                    self._answer(500, b'{"exit": 0, "text": "x"}')
                else:
                    op = self.path.rsplit('/', 1)[-1]
                    self._answer(200, json.dumps(relay.reply(op, payload), ensure_ascii=False).encode('utf-8'))

        self.path.parent.mkdir(parents=True, exist_ok=True)
        if self.path.exists():
            self.path.unlink()
        self.server = socketserver.UnixStreamServer(str(self.path), Handler)
        self.thread = threading.Thread(target=self.server.serve_forever, kwargs={'poll_interval': 0.05},
                                       daemon=True)
        self.thread.start()
        return self

    def stop(self):
        self.release.set()
        self.server.shutdown()
        self.server.server_close()

    def posts(self):
        return [r for r in self.requests if r['method'] == 'POST']


class TtyStdin:
    """An interactive terminal: the CLI must never read it."""

    def isatty(self):
        return True

    def read(self, *a):
        raise AssertionError('stdin must not be read')


class UnreadablePipe(TtyStdin):
    def isatty(self):
        return False


def byte_stdin(data):
    return io.TextIOWrapper(io.BytesIO(data), encoding='utf-8')


class CliTestCase(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory(prefix='rhq')
        self.root = Path(self._tmp.name)
        self.home = self.root / 'home'
        self.home.mkdir()
        self.run_dir = self.root / 'run'
        self.run_dir.mkdir()
        self.sock = self.run_dir / 'spark-session-relay' / 'api.sock'
        self.env = {'HOME': str(self.home), 'XDG_RUNTIME_DIR': str(self.run_dir), 'PATH': '/usr/bin:/bin'}
        self.time = FakeTime()
        self.runner = FakeRunner()
        self.relays = []

    def tearDown(self):
        for relay in self.relays:
            relay.stop()
        self._tmp.cleanup()

    def start_relay(self, **kw):
        relay = FakeRelay(self.sock, **kw).start()
        self.relays.append(relay)
        return relay

    def cli(self, *argv, stdin=None, env=None, runner=None, socket_path=None):
        out = io.StringIO()
        code = CLI.main(list(argv), stdin=TtyStdin() if stdin is None else stdin, stdout=out,
                        env=self.env if env is None else env, runner=runner or self.runner,
                        sleep=self.time.sleep, clock=self.time.clock, socket_path=socket_path)
        return code, out.getvalue()

    def assertNext(self, out):
        lines = out.rstrip('\n').split('\n')
        self.assertTrue(lines[-1].startswith('NEXT:'), out)

    def sent(self, relay):
        posts = relay.posts()
        self.assertEqual(len(posts), 1)
        return posts[0]


class ModuleShapeTests(unittest.TestCase):
    def test_constants_mirror_config(self):
        self.assertEqual(CLI.BODY_MAX_BYTES, config.BODY_MAX_BYTES)
        self.assertEqual(CLI.SYSTEMD_UNIT, config.SYSTEMD_UNIT)
        for name in ('EXIT_OK', 'EXIT_RULES', 'EXIT_UNCERTAIN', 'EXIT_UNAVAILABLE', 'EXIT_NOT_ALLOWED'):
            self.assertEqual(getattr(CLI, name), getattr(config, name), name)

    def test_source_never_imports_spark_session_relay(self):
        tree = ast.parse(CLI_PATH.read_text())
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                self.assertFalse(any(a.name.split('.')[0] == 'spark_session_relay' for a in node.names))
            if isinstance(node, ast.ImportFrom):
                self.assertNotEqual((node.module or '').split('.')[0], 'spark_session_relay')

    def test_loading_does_not_pull_in_the_package(self):
        code = ('import importlib.machinery, importlib.util, sys\n'
                f'loader = importlib.machinery.SourceFileLoader("cli", {str(CLI_PATH)!r})\n'
                'spec = importlib.util.spec_from_loader("cli", loader)\n'
                'loader.exec_module(importlib.util.module_from_spec(spec))\n'
                'print(sorted(m for m in sys.modules if m.split(".")[0] in ("spark_session_relay", "aiohttp")))\n')
        done = subprocess.run([sys.executable, '-B', '-c', code], cwd=ROOT, capture_output=True, text=True,
                              timeout=30, env={'PATH': '/usr/bin:/bin'})
        self.assertEqual(done.returncode, 0, done.stderr)
        self.assertEqual(done.stdout.strip(), '[]')

    def test_executable_and_help_runs(self):
        self.assertTrue(os.access(CLI_PATH, os.X_OK))
        self.assertTrue(CLI_PATH.read_text().startswith('#!/usr/bin/python3\n'))
        with tempfile.TemporaryDirectory(prefix='rhq') as tmp:
            done = subprocess.run([str(CLI_PATH), '--help'], cwd=tmp, capture_output=True, text=True,
                                  timeout=30, env={'PATH': '/usr/bin:/bin', 'HOME': tmp, 'XDG_RUNTIME_DIR': tmp})
        self.assertEqual(done.returncode, 0, done.stderr)
        for command in ('whoami', 'find', 'pair', 'send', 'end', 'status', 'admin'):
            self.assertIn(command, done.stdout)
        for removed in ('extend', 'history', 'topic'):
            self.assertNotIn(removed, done.stdout)


class RequestTests(CliTestCase):
    def test_whoami_posts_v1_op_with_fresh_uuid4_req_id(self):
        relay = self.start_relay()
        self.assertEqual(self.cli('whoami')[0], 0)
        self.assertEqual(self.cli('whoami')[0], 0)
        first, second = relay.posts()
        self.assertEqual(first['path'], '/v1/whoami')
        self.assertEqual(first['json'], {'req_id': first['json']['req_id'], 'args': {}})
        self.assertEqual(uuid.UUID(first['json']['req_id']).version, 4)
        self.assertEqual(str(uuid.UUID(first['json']['req_id'])), first['json']['req_id'])
        self.assertNotEqual(first['json']['req_id'], second['json']['req_id'])
        self.assertEqual(first['headers']['Content-Type'], 'application/json')

    def test_status(self):
        relay = self.start_relay()
        self.cli('status')
        self.assertEqual(self.sent(relay)['path'], '/v1/status')
        self.assertEqual(self.sent(relay)['json']['args'], {})

    def test_find_without_query(self):
        relay = self.start_relay()
        self.cli('find')
        self.assertEqual(self.sent(relay)['path'], '/v1/find')
        self.assertEqual(self.sent(relay)['json']['args'], {'query': None, 'all': False})

    def test_explicit_app_filter(self):
        relay = self.start_relay()
        for op in ('find', 'suggest'):
            self.cli(op, '--app', 'antigravity', 'integration')
        for post in relay.posts():
            self.assertEqual(post['json']['args']['app'], 'antigravity')
            self.assertEqual(post['json']['args']['query'], 'integration')
        self.assertEqual(len(relay.posts()), 2)

    def test_find_joins_unquoted_words_and_all(self):
        relay = self.start_relay()
        self.cli('find', 'login', 'bug', '--all')
        self.assertEqual(self.sent(relay)['json']['args'], {'query': 'login bug', 'all': True})

    def test_find_all_needs_a_query(self):
        relay = self.start_relay()
        code, out = self.cli('find', '--all')
        self.assertEqual(code, 2)
        self.assertIn('--all', out)
        self.assertNext(out)
        self.assertEqual(relay.requests, [])

    def test_pair_with_body_on_stdin(self):
        relay = self.start_relay()
        self.cli('pair', 'Login bug task', stdin=io.StringIO('Hello Codex\n'))
        sent = self.sent(relay)
        self.assertEqual(sent['path'], '/v1/pair')
        self.assertEqual(sent['json']['args'], {'target': 'Login bug task', 'body': 'Hello Codex\n'})

    def test_direct_link_request_flags(self):
        relay = self.start_relay()
        self.cli('pair', 'other_id', '--more', '-m', 'review')
        self.cli('send', '--ref', '1234#3', '--new', '--more', '-m', 'new review')
        self.assertEqual([post['json']['args'] for post in relay.posts()],
                         [dict(target='other_id', more=True, body='review'),
                          dict(ref='1234#3', new=True, more=True, body='new review')])

    def test_pair_with_body_file(self):
        relay = self.start_relay()
        body = self.root / 'first.md'
        body.write_text('First message\nwith two lines')
        self.cli('pair', 'abc', '--body-file', str(body))
        self.assertEqual(self.sent(relay)['json']['args'],
                         {'target': 'abc', 'body': 'First message\nwith two lines'})

    def test_pair_needs_a_target_and_has_no_topic_option(self):
        relay = self.start_relay()
        for argv, says in ((['pair', '-m', 'hello there'], 'TARGET'),
                           (['pair', 'abc', '--topic', 'agree a fix', '-m', 'hello there'], '--topic')):
            code, out = self.cli(*argv)
            self.assertEqual(code, 2, argv)
            self.assertIn(says, out)
            self.assertNext(out)
        self.assertEqual(relay.requests, [])

    def test_send_with_m_never_reads_stdin(self):
        relay = self.start_relay()
        code, _ = self.cli('send', '-m', 'Looks good — merge it', stdin=UnreadablePipe())
        self.assertEqual(code, 0)
        sent = self.sent(relay)
        self.assertEqual(sent['path'], '/v1/send')
        self.assertEqual(sent['json']['args'], {'body': 'Looks good — merge it'})

    def test_send_body_from_stdin_bytes_is_utf8(self):
        relay = self.start_relay()
        self.cli('send', stdin=byte_stdin('naïve café ✓\n'.encode('utf-8')))
        self.assertEqual(self.sent(relay)['json']['args'], {'body': 'naïve café ✓\n'})

    def test_send_body_file_expands_tilde(self):
        relay = self.start_relay()
        (self.home / 'notes.txt').write_text('from my notes')
        self.cli('send', '--body-file', '~/notes.txt')
        self.assertEqual(self.sent(relay)['json']['args'], {'body': 'from my notes'})

    def test_send_m_and_body_file_are_exclusive(self):
        relay = self.start_relay()
        code, out = self.cli('send', '-m', 'x', '--body-file', '/etc/hostname')
        self.assertEqual(code, 2)
        self.assertNext(out)
        self.assertEqual(relay.requests, [])

    def test_end_reason_is_optional(self):
        relay = self.start_relay()
        self.assertEqual(self.cli('end')[0], 0)
        self.assertEqual(self.cli('end', '--reason', 'agreed on the fix')[0], 0)
        first, second = relay.posts()
        self.assertEqual(first['path'], '/v1/end')
        self.assertEqual(first['json']['args'], {'reason': None})
        self.assertEqual(second['json']['args'], {'reason': 'agreed on the fix'})

    def test_extend_and_history_are_gone(self):
        relay = self.start_relay()
        for argv in (['extend', '20'], ['history'], ['history', '--last', '5']):
            code, out = self.cli(*argv)
            self.assertEqual(code, 2, argv)
            self.assertIn('invalid choice', out)
            self.assertNext(out)
        self.assertEqual(relay.requests, [])

    def test_admin_actions(self):
        relay = self.start_relay()
        for argv in (['list'], ['end', '7f3a'], ['end-all'], ['pause'], ['resume']):
            self.assertEqual(self.cli('admin', *argv)[0], 0)
        got = [(r['path'], r['json']['args']) for r in relay.posts()]
        self.assertEqual(got, [('/v1/admin', {'action': 'list', 'pair': None}),
                               ('/v1/admin', {'action': 'end', 'pair': '7f3a'}),
                               ('/v1/admin', {'action': 'end-all', 'pair': None}),
                               ('/v1/admin', {'action': 'pause', 'pair': None}),
                               ('/v1/admin', {'action': 'resume', 'pair': None})])

    def test_admin_end_needs_pair_and_unknown_actions_refused(self):
        relay = self.start_relay()
        for argv in (['admin', 'end'], ['admin', 'explode'], ['admin']):
            code, out = self.cli(*argv)
            self.assertEqual(code, 2, argv)
            self.assertNext(out)
        self.assertEqual(relay.requests, [])

    def test_no_command_and_unknown_command(self):
        for argv in ([], ['chat']):
            code, out = self.cli(*argv)
            self.assertEqual(code, 2)
            self.assertIn('usage: spark-session-relay', out)
            self.assertNext(out)

    def test_help_exits_zero_without_contacting_relay(self):
        code, out = self.cli('send', '--help')
        self.assertEqual(code, 0)
        self.assertIn('--body-file', out)
        self.assertEqual(self.runner.calls, [])

    def test_help_says_admin_is_users_and_agents_may_only_list(self):
        code, out = self.cli('--help')
        self.assertEqual(code, 0)
        self.assertIn("User controls (agents: only admin list)", ' '.join(out.split()))


class BodyRefusalTests(CliTestCase):
    def setUp(self):
        super().setUp()
        self.relay = self.start_relay()

    def refused(self, *argv, stdin=None, result=None):
        code, out = self.cli(*argv, stdin=stdin)
        self.assertEqual(code, 2, out)
        self.assertTrue(out.startswith('Refused:'), out)
        self.assertNext(out)
        self.assertEqual(self.relay.requests, [])
        if result:
            if stdin is not None:
                stdin.seek(0)
            self.assertEqual(json.loads(self.cli(*argv, '--json', stdin=stdin)[1])['result'], result)
        return out

    def test_no_body_from_a_terminal(self):
        out = self.refused('send', result='empty')
        self.assertIn('-m', out)

    def test_closed_stdin_counts_as_no_message(self):
        closed = io.StringIO('never read')
        closed.close()
        self.refused('send', stdin=closed)

    def test_empty_and_blank_bodies(self):
        self.refused('send', '-m', '')
        self.refused('send', '-m', '  \n\t ')
        self.refused('send', stdin=io.StringIO(''))
        self.refused('pair', 'abc', stdin=io.StringIO('\n\n'))

    def test_body_limit_counts_utf8_bytes(self):
        limit = CLI.BODY_MAX_BYTES
        out = self.refused('send', '-m', 'x' * (limit + 1), result='too_large')
        self.assertIn('/tmp/spark-session-relay/', out)
        self.refused('send', '-m', 'é' * (limit // 2 + 1))          # fewer chars than the limit, more bytes
        self.refused('send', stdin=byte_stdin(b'y' * (limit + 10)))
        self.assertEqual(self.cli('send', '-m', 'x' * limit)[0], 0)
        self.assertEqual(len(self.relay.posts()), 1)

    def test_body_file_too_large(self):
        big = self.root / 'big.diff'
        big.write_bytes(b'z' * (CLI.BODY_MAX_BYTES + 1))
        self.refused('send', '--body-file', str(big), result='too_large')

    def test_secret_paths_are_refused(self):
        ssh = self.home / '.ssh'
        ssh.mkdir()
        (ssh / 'config').write_text('Host x')
        socks = self.run_dir / 'cc-socks'
        socks.mkdir()
        (socks / 'notes.txt').write_text('x')
        secrets = [self.root / 'server.key', self.root / 'API.KEY', self.root / '.credentials.json',
                   self.root / '.credentials', socks / 'notes.txt', ssh / 'config']
        for path in secrets:
            if not path.exists():
                path.write_text('super-secret-value')
            out = self.refused('send', '--body-file', str(path), result='secret_path')
            self.assertNotIn('super-secret-value', out)
        self.refused('send', '--body-file', '~/.ssh/config')

    def test_symlink_into_a_secret_path_is_refused(self):
        ssh = self.home / '.ssh'
        ssh.mkdir()
        (ssh / 'id_ed25519').write_text('PRIVATE')
        link = self.root / 'innocent.txt'
        link.symlink_to(ssh / 'id_ed25519')
        out = self.refused('send', '--body-file', str(link), result='secret_path')
        self.assertNotIn('PRIVATE', out)

    def test_unreadable_body_files(self):
        self.refused('send', '--body-file', str(self.root / 'missing.txt'), result='unreadable')
        self.refused('send', '--body-file', str(self.root), result='unreadable')
        binary = self.root / 'blob.bin'
        binary.write_bytes(b'\xff\xfe\x00bad')
        self.refused('send', '--body-file', str(binary), result='not_text')

    def test_invalid_text_on_stdin_and_argv(self):
        self.refused('send', stdin=byte_stdin(b'\xc3\x28 broken'), result='not_text')
        self.refused('send', '-m', 'bad \udcff surrogate', result='not_text')


class OutputTests(CliTestCase):
    def test_prints_server_text_and_uses_server_exit(self):
        text = 'Not delivered (refused).\nNEXT: Do not resend now; tell the user.'
        self.start_relay(reply=lambda op, p: {'exit': 3, 'result': 'refused', 'text': text, 'data': {}})
        code, out = self.cli('send', '-m', 'hello there')
        self.assertEqual(code, 3)
        self.assertEqual(out, text + '\n')

    def test_text_with_trailing_newline_is_not_doubled(self):
        self.start_relay(reply=lambda op, p: {'exit': 0, 'result': 'ok', 'text': 'ok\nNEXT: go.\n', 'data': {}})
        self.assertEqual(self.cli('status')[1], 'ok\nNEXT: go.\n')

    def test_json_flag_prints_the_answer_before_or_after_the_command(self):
        answer = {'exit': 0, 'result': 'delivered', 'text': 'Delivered.\nNEXT: end your turn.',
                  'data': {'seq': 3, 'title': 'Login – fix'}}
        self.start_relay(reply=lambda op, p: answer)
        for argv in (['--json', 'send', '-m', 'hi there'], ['send', '--json', '-m', 'hi there'],
                     ['admin', 'list', '--json']):
            code, out = self.cli(*argv)
            self.assertEqual(code, 0)
            self.assertEqual(json.loads(out), answer)

    def test_local_refusal_as_json(self):
        code, out = self.cli('--json', 'send', '-m', '')
        self.assertEqual(code, 2)
        got = json.loads(out)
        self.assertEqual((got['exit'], got['result']), (2, 'empty'))
        self.assertIn('NEXT:', got['text'])

    def test_usage_error_as_json(self):
        code, out = self.cli('--json', 'pair')
        self.assertEqual(code, 2)
        self.assertEqual(json.loads(out)['result'], 'usage')

    def test_bad_answers_from_the_relay(self):
        for mode in ('garbage', 'http500'):
            relay = self.start_relay(mode=mode)
            code, out = self.cli('status')
            self.assertEqual(code, 5, mode)
            self.assertNext(out)
            code, out = self.cli('send', '-m', 'hello there')
            self.assertEqual(code, 4, mode)
            self.assertIn(relay.posts()[-1]['json']['req_id'], out)
            relay.stop()
            self.relays.remove(relay)

    def test_answer_with_wrong_shape(self):
        self.start_relay(reply=lambda op, p: {'exit': 'zero', 'text': 'x'})
        self.assertEqual(self.cli('whoami')[0], 5)


class ConnectionTests(CliTestCase):
    def expected_argv(self, root=ROOT):
        return ['systemd-run', '--user', '--unit=spark-session-relay', '--collect', '--quiet',
                f'--setenv=HOME={self.home}', '--setenv=PATH=/usr/bin:/bin',
                f'--setenv=XDG_RUNTIME_DIR={self.run_dir}', f'--working-directory={root}',
                '/usr/bin/python3', '-m', 'spark_session_relay.daemon']

    def test_socket_path_comes_from_xdg_runtime_dir(self):
        self.assertEqual(CLI.api_socket(self.env), str(self.sock))
        self.assertEqual(CLI.api_socket({'HOME': '/h'}), f'/run/user/{os.getuid()}/spark-session-relay/api.sock')

    def test_socket_path_can_be_injected(self):
        other = self.root / 'other.sock'
        relay = FakeRelay(other).start()
        self.relays.append(relay)
        self.assertEqual(self.cli('whoami', socket_path=str(other))[0], 0)
        self.assertEqual(len(relay.posts()), 1)

    def test_missing_socket_autostarts_with_exact_systemd_run_and_sends_once(self):
        env = dict(self.env, CLAUDE_CODE_SESSION_ID='s', CODEX_THREAD_ID='t', OPENAI_API_KEY='k',
                   DBUS_SESSION_BUS_ADDRESS='unix:path=/run/user/1000/bus')
        holder = {}
        runner = FakeRunner(on_run=lambda: holder.setdefault('relay', self.start_relay()))
        code, out = self.cli('send', '-m', 'hello there', env=env, runner=runner)
        self.assertEqual(code, 0, out)
        self.assertEqual(len(runner.calls), 1)
        argv, spawn_env = runner.calls[0]
        self.assertEqual(argv, self.expected_argv())
        self.assertEqual(spawn_env, {'PATH': '/usr/bin:/bin', 'HOME': str(self.home),
                                     'XDG_RUNTIME_DIR': str(self.run_dir),
                                     'DBUS_SESSION_BUS_ADDRESS': 'unix:path=/run/user/1000/bus'})
        relay = holder['relay']
        self.assertEqual([(r['method'], r['path']) for r in relay.requests],
                         [('GET', '/v1/ping'), ('POST', '/v1/send')])

    def test_stale_socket_file_is_refused_connection_and_autostarts(self):
        self.sock.parent.mkdir(parents=True)
        stale = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        stale.bind(str(self.sock))
        stale.close()                                   # file stays, nobody listens: ECONNREFUSED
        runner = FakeRunner(on_run=self.start_relay)
        code, _ = self.cli('whoami', runner=runner)
        self.assertEqual(code, 0)
        self.assertEqual(len(runner.calls), 1)
        self.assertEqual(len(self.relays[0].posts()), 1)

    def test_working_directory_resolves_a_symlinked_cli(self):
        link_dir = self.root / 'bin'
        link_dir.mkdir()
        link = link_dir / 'spark-session-relay'
        link.symlink_to(CLI_PATH)
        linked = load_cli(link, 'spark_session_relay_cli_linked')
        runner = FakeRunner(returncode=1, stderr='Failed to connect to bus\n')
        linked.main(['whoami'], stdin=TtyStdin(), stdout=io.StringIO(), env=self.env, runner=runner,
                    sleep=self.time.sleep, clock=self.time.clock)
        self.assertEqual(runner.calls[0][0], self.expected_argv())

    def test_relay_comes_up_after_a_few_seconds(self):
        self.time.hooks.append((3.0, self.start_relay))
        code, _ = self.cli('whoami')
        self.assertEqual(code, 0)
        self.assertGreater(self.time.slept, 2.99)
        self.assertLess(self.time.slept, 4.0)
        self.assertEqual(len(self.relays[0].posts()), 1)

    def test_spawned_but_never_answers_is_relay_hung(self):
        code, out = self.cli('send', '-m', 'hello there')
        self.assertEqual(code, 5)
        self.assertIn('relay hung', out)
        self.assertNext(out)
        self.assertEqual(len(self.runner.calls), 1)
        self.assertGreater(self.time.slept, 9.99)
        self.assertLess(self.time.slept, 11.0)

    def test_unit_already_exists_and_no_answer_is_relay_hung(self):
        runner = FakeRunner(returncode=1, stderr=ALREADY)
        code, out = self.cli('whoami', runner=runner)
        self.assertEqual(code, 5)
        self.assertIn('relay hung — ask the user to restart Spark Session Relay', out)
        self.assertNext(out)
        self.assertEqual(len(runner.calls), 1)
        self.assertGreater(self.time.slept, 9.99)

    def test_unit_already_exists_but_answers_while_waiting(self):
        runner = FakeRunner(returncode=1, stderr=ALREADY)
        self.time.hooks.append((1.0, self.start_relay))
        code, _ = self.cli('status', runner=runner)
        self.assertEqual(code, 0)
        self.assertEqual(len(self.relays[0].posts()), 1)

    def test_systemd_run_failure_exits_5_without_waiting(self):
        for runner in (FakeRunner(returncode=1, stderr='Failed to connect to bus: No medium found\n'),
                       FakeRunner(raises=FileNotFoundError(errno.ENOENT, 'No such file', 'systemd-run'))):
            code, out = self.cli('whoami', runner=runner)
            self.assertEqual(code, 5)
            self.assertIn('could not be started', out)
            self.assertNext(out)
        self.assertEqual(self.time.slept, 0.0)

    def test_sandboxed_codex_never_autostarts(self):
        for extra in ({'CODEX_SANDBOX_NETWORK_DISABLED': '1'}, {'CODEX_SANDBOX': 'seccomp'}):
            code, out = self.cli('send', '-m', 'hello there', env=dict(self.env, **extra))
            self.assertEqual(code, 6, extra)
            self.assertIn('sandbox', out)
            self.assertIn('full access', out)
            self.assertNext(out)
        self.assertEqual(self.runner.calls, [])

    def test_sandbox_variables_do_not_matter_when_the_relay_answers(self):
        relay = self.start_relay()
        code, _ = self.cli('whoami', env=dict(self.env, CODEX_SANDBOX_NETWORK_DISABLED='1'))
        self.assertEqual(code, 0)
        self.assertEqual(len(relay.posts()), 1)

    @unittest.skipIf(os.geteuid() == 0, 'root ignores socket permissions')
    def test_permission_denied_is_exit_6_without_autostart(self):
        relay = self.start_relay()
        os.chmod(self.sock, 0)
        code, out = self.cli('send', '-m', 'hello there')
        self.assertEqual(code, 6)
        self.assertIn('full access', out)
        self.assertNext(out)
        self.assertEqual(self.runner.calls, [])
        self.assertEqual(relay.requests, [])

    def test_eperm_is_exit_6_without_autostart(self):
        with mock.patch.object(CLI, '_open_unix', side_effect=PermissionError(errno.EPERM, 'not permitted')):
            code, out = self.cli('whoami')
        self.assertEqual(code, 6)
        self.assertNext(out)
        self.assertEqual(self.runner.calls, [])

    def test_other_connect_errors_do_not_autostart(self):
        with mock.patch.object(CLI, '_open_unix', side_effect=BlockingIOError(errno.EAGAIN, 'try again')):
            code, out = self.cli('whoami')
        self.assertEqual(code, 5)
        self.assertIn('EAGAIN', out)
        self.assertNext(out)
        self.assertEqual(self.runner.calls, [])

    def test_dropped_after_send_is_uncertain_with_req_id_and_never_retried(self):
        relay = self.start_relay(mode='drop')
        code, out = self.cli('send', '-m', 'hello there')
        self.assertEqual(code, 4)
        req_id = self.sent(relay)['json']['req_id']
        self.assertIn(req_id, out)
        self.assertIn('NOT', out)
        self.assertNext(out)
        self.assertEqual(self.runner.calls, [])

    def test_a_dropped_answer_is_uncertain_only_for_commands_that_change_something(self):
        relay = self.start_relay(mode='drop')
        cases = ((['receive', '--ref', 'a321#1'], 5), (['receive', '--ref', 'a321#1', '--ack', '1'], 4),
                 (['whoami'], 5), (['find'], 5), (['status'], 5), (['admin', 'list'], 5),
                 (['send', '-m', 'hello there'], 4), (['pair', 'abc', '-m', 'hello there'], 4),
                 (['end'], 4), (['admin', 'pause'], 4))
        for argv, expected in cases:
            code, out = self.cli(*argv)
            self.assertEqual(code, expected, argv)
            self.assertNext(out)
        self.assertEqual(len(relay.posts()), len(cases))
        self.assertEqual(self.runner.calls, [])

    def test_no_answer_in_time_is_uncertain(self):
        relay = self.start_relay(mode='hang')
        with mock.patch.object(CLI, 'RESPONSE_TIMEOUT_S', 0.3):
            code, out = self.cli('pair', 'abc', '-m', 'hello there')
        self.assertEqual(code, 4)
        self.assertIn(self.sent(relay)['json']['req_id'], out)
        self.assertEqual(self.runner.calls, [])

    def test_second_connect_failure_after_autostart_does_not_spawn_again(self):
        # ping answers on one socket, but the request socket stays missing.
        ping_sock = self.root / 'ping.sock'
        relay = FakeRelay(ping_sock).start()
        self.relays.append(relay)
        real_ping = CLI.ping
        with mock.patch.object(CLI, 'ping', side_effect=lambda path: real_ping(str(ping_sock))):
            code, out = self.cli('send', '-m', 'hello there')
        self.assertEqual(code, 5)
        self.assertNext(out)
        self.assertEqual(len(self.runner.calls), 1)
        self.assertEqual(relay.posts(), [])


if __name__ == '__main__':
    unittest.main()
