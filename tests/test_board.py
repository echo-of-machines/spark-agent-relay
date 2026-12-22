"""Tests for the read-only status board (spark_session_relay/board.py + static page)."""
import asyncio
import json
import logging
import re
import shutil
import subprocess
import tempfile
import time
import unittest
from pathlib import Path

from aiohttp.test_utils import TestClient, TestServer

from spark_session_relay.board import STATIC_DIR, BoardEvents, build_board_app

HOST = {'Host': '127.0.0.1:7789'}
ROUTES = ('/', '/board.js', '/status.json', '/events')


def sample_snapshot():
    """A snapshot in the board schema: titles only, no ids, folders, paths, text, counts or message states."""
    return {
        'relay': {'version': '3.0.0', 'up_since': 1760090000.0, 'paused': False, 'degraded': None},
        'claude_inbox': {'configured': 'open', 'reason': '',
                         'scope_note': 'open for ALL Claude sessions (user setting)'},
        'codex': {'reachable': True, 'warning': 'ChatGPT changed to 26.1007.1; the next delivery re-checks it'},
        'claude_sessions': [
            {'title': 'Login review', 'paired_with': 'Fix login bug'},
            {'title': 'Docs cleanup', 'paired_with': 'Release notes'},
            {'title': 'Asking a question', 'paired_with': ''},
        ],
        'codex_tasks': [
            {'title': 'Fix login bug', 'on_screen': True, 'paired_with': 'Login review'},
            {'title': 'Release notes', 'on_screen': False, 'paired_with': 'Docs cleanup'},
            {'title': 'Spare task', 'on_screen': False, 'paired_with': ''},
        ],
        'pairs': [
            {'short': '7f3a', 'claude': 'Login review', 'codex': 'Fix login bug', 'started_by': 'claude',
             'since': 1760090500.0},
            {'short': '19bc', 'claude': 'Docs cleanup', 'codex': 'Release notes', 'started_by': 'codex',
             'since': 1760000000.0},
        ],
    }


async def next_block(resp, timeout=2.0):
    """The next raw server-sent-events block (text up to a blank line)."""
    raw = await asyncio.wait_for(resp.content.readuntil(b'\n\n'), timeout)
    if not raw.endswith(b'\n\n'):
        raise EOFError('event stream ended')
    return raw.decode()


async def next_data(resp, timeout=2.0):
    """The JSON payload of the next block that carries data (skips heartbeats)."""
    async def find():
        while True:
            block = await next_block(resp, timeout)
            lines = [line[len('data: '):] for line in block.split('\n') if line.startswith('data: ')]
            if lines:
                return json.loads('\n'.join(lines))
    return await asyncio.wait_for(find(), timeout)


async def until(condition, timeout=2.0):
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while not condition():
        if loop.time() > deadline:
            raise AssertionError('condition not met in time')
        await asyncio.sleep(0.01)


async def raw_status(port, request_bytes):
    """Send exact request bytes (no client-added headers); return the HTTP status code."""
    reader, writer = await asyncio.open_connection('127.0.0.1', port)
    try:
        writer.write(request_bytes)
        await writer.drain()
        status_line = await asyncio.wait_for(reader.readline(), 5)
    finally:
        writer.close()
    return int(status_line.split()[1])


class GatedSleep:
    """Stands in for asyncio.sleep: blocks until the test opens the gate."""

    def __init__(self):
        self.entered = asyncio.Event()
        self.gate = asyncio.Event()
        self.delays = []

    async def __call__(self, delay):
        self.delays.append(delay)
        self.entered.set()
        await self.gate.wait()


class BoardTestCase(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.snap = sample_snapshot()
        self.calls = 0

    def snapshot_fn(self):
        self.calls += 1
        return self.snap

    def counting_snapshot(self):
        self.calls += 1
        return {'n': self.calls}

    async def start(self, events=None, snapshot_fn=None):
        self.events = events or BoardEvents(coalesce_s=0, heartbeat_s=30)
        app = build_board_app(snapshot_fn or self.snapshot_fn, self.events)
        self.client = TestClient(TestServer(app))
        await self.client.start_server()
        self.addAsyncCleanup(self.client.close)
        return self.client


class RouteTests(BoardTestCase):
    async def test_index_serves_the_board_page(self):
        await self.start()
        resp = await self.client.get('/', headers=HOST)
        self.assertEqual(resp.status, 200)
        self.assertEqual(resp.content_type, 'text/html')
        self.assertIn('<script src="/board.js"', await resp.text())

    async def test_board_js_is_served_as_javascript(self):
        await self.start()
        resp = await self.client.get('/board.js', headers=HOST)
        self.assertEqual(resp.status, 200)
        self.assertEqual(resp.content_type, 'text/javascript')
        self.assertEqual(await resp.read(), (STATIC_DIR / 'board.js').read_bytes())

    async def test_status_json_passes_the_snapshot_through(self):
        await self.start()
        resp = await self.client.get('/status.json', headers=HOST)
        self.assertEqual(resp.status, 200)
        self.assertEqual(resp.content_type, 'application/json')
        self.assertEqual(await resp.json(), sample_snapshot())

    async def test_status_json_takes_a_fresh_snapshot_per_request(self):
        await self.start()
        await self.client.get('/status.json', headers=HOST)
        self.snap = {'relay': {'paused': True}}
        resp = await self.client.get('/status.json', headers=HOST)
        self.assertEqual(await resp.json(), {'relay': {'paused': True}})
        self.assertEqual(self.calls, 2)

    async def test_unknown_paths_are_not_found(self):
        await self.start()
        for path in ('/status', '/hq.js', '/board.html', '/static/board.js', '/events/x', '/favicon.ico',
                     '/post', '/history', '/send'):
            resp = await self.client.get(path, headers=HOST)
            self.assertEqual(resp.status, 404, path)

    async def test_only_get_is_allowed(self):
        await self.start()
        for path in ROUTES:
            for method in ('POST', 'PUT', 'DELETE', 'PATCH', 'OPTIONS', 'HEAD'):
                resp = await self.client.request(method, path, headers=HOST)
                self.assertEqual(resp.status, 405, f'{method} {path}')
        self.assertEqual(self.calls, 0)

    async def test_snapshot_failure_gives_503_without_details(self):
        def broken():
            raise ValueError('PLANTED message body')
        await self.start(snapshot_fn=broken)
        with self.assertLogs('spark_session_relay.board', 'ERROR') as logs:
            resp = await self.client.get('/status.json', headers=HOST)
        self.assertEqual(resp.status, 503)
        self.assertNotIn('PLANTED', await resp.text())
        self.assertIn('ValueError', '\n'.join(logs.output))
        self.assertNotIn('PLANTED', '\n'.join(logs.output))

    async def test_unserialisable_snapshot_gives_503(self):
        await self.start(snapshot_fn=lambda: {'relay': object()})
        with self.assertLogs('spark_session_relay.board', 'ERROR'):
            resp = await self.client.get('/status.json', headers=HOST)
        self.assertEqual(resp.status, 503)


class HostCheckTests(BoardTestCase):
    FOREIGN = ('evil.example', 'evil.example:7789', '127.0.0.1', 'localhost', '127.0.0.1:80',
               '127.0.0.1:7780', 'localhost:7789.evil.example', '127.0.0.1.nip.io:7789',
               'rebind.attacker.test:7789', '[::1]:7789', '0.0.0.0:7789', 'LOCALHOST:7789',
               '127.0.0.1:7789.', 'localhost.:7789', '')

    async def test_both_local_hosts_are_accepted(self):
        await self.start()
        for host in ('127.0.0.1:7789', 'localhost:7789'):
            for path in ('/', '/board.js', '/status.json'):
                resp = await self.client.get(path, headers={'Host': host})
                self.assertEqual(resp.status, 200, f'{host} {path}')

    async def test_foreign_hosts_get_421_and_no_snapshot(self):
        await self.start()
        for host in self.FOREIGN:
            for path in ROUTES:
                resp = await self.client.get(path, headers={'Host': host})
                self.assertEqual(resp.status, 421, f'{host!r} {path}')
                self.assertNotIn('Login review', await resp.text())
        self.assertEqual(self.calls, 0)
        self.assertEqual(self.events.stream_count, 0)

    async def test_host_check_runs_before_routing(self):
        await self.start()
        for method, path in (('POST', '/'), ('DELETE', '/status.json'), ('GET', '/nope'), ('OPTIONS', '/events')):
            resp = await self.client.request(method, path, headers={'Host': 'evil.example:7789'})
            self.assertEqual(resp.status, 421, f'{method} {path}')

    async def test_missing_host_header_gets_421(self):
        await self.start()
        port = self.client.server.port
        self.assertEqual(await raw_status(port, b'GET /status.json HTTP/1.0\r\n\r\n'), 421)
        self.assertEqual(await raw_status(port, b'GET / HTTP/1.1\r\nConnection: close\r\n\r\n'), 421)
        self.assertEqual(self.calls, 0)

    async def test_duplicate_host_headers_are_refused(self):
        await self.start()
        server_log = logging.getLogger('aiohttp.server')
        server_log.disabled = True     # aiohttp logs the parser rejection with a traceback
        try:
            status = await raw_status(self.client.server.port,
                                      b'GET /status.json HTTP/1.1\r\nHost: 127.0.0.1:7789\r\n'
                                      b'Host: evil.example\r\nConnection: close\r\n\r\n')
        finally:
            server_log.disabled = False
        # aiohttp's parser refuses duplicates itself (400); the board would answer 421.
        self.assertIn(status, (400, 421))
        self.assertEqual(self.calls, 0)

    async def test_cross_origin_requests_are_refused(self):
        await self.start()
        for origin in ('http://evil.example', 'null', 'http://127.0.0.1:7780', 'https://127.0.0.1:7789'):
            resp = await self.client.get('/status.json', headers={**HOST, 'Origin': origin})
            self.assertEqual(resp.status, 403, origin)
        self.assertEqual(self.calls, 0)
        for origin in ('http://127.0.0.1:7789', 'http://localhost:7789'):
            resp = await self.client.get('/status.json', headers={**HOST, 'Origin': origin})
            self.assertEqual(resp.status, 200, origin)


class HeaderTests(BoardTestCase):
    def assert_safe_headers(self, resp, label):
        self.assertEqual(resp.headers.get('X-Content-Type-Options'), 'nosniff', label)
        self.assertEqual(resp.headers.get('Cache-Control'), 'no-store', label)
        cors = [name for name in resp.headers if name.lower().startswith('access-control-')]
        self.assertEqual(cors, [], label)

    async def test_every_response_has_the_safety_headers(self):
        await self.start()
        cases = [('GET', path, HOST) for path in ('/', '/board.js', '/status.json')]
        cases += [('GET', '/nope', HOST), ('POST', '/status.json', HOST), ('OPTIONS', '/', HOST),
                  ('GET', '/status.json', {'Host': 'evil.example'}),
                  ('GET', '/status.json', {**HOST, 'Origin': 'http://evil.example'})]
        for method, path, headers in cases:
            resp = await self.client.request(method, path, headers=headers)
            self.assert_safe_headers(resp, f'{method} {path} -> {resp.status}')

    async def test_cors_preflight_gets_no_cors_headers(self):
        await self.start()
        resp = await self.client.options('/status.json', headers={
            **HOST, 'Origin': 'http://127.0.0.1:7789', 'Access-Control-Request-Method': 'GET'})
        self.assertEqual(resp.status, 405)
        self.assert_safe_headers(resp, 'preflight')

    async def test_page_has_a_strict_content_security_policy(self):
        await self.start()
        resp = await self.client.get('/', headers=HOST)
        csp = resp.headers.get('Content-Security-Policy', '')
        self.assertIn("default-src 'none'", csp)
        self.assertIn("script-src 'self'", csp)
        self.assertIn("connect-src 'self'", csp)
        self.assertIn("frame-ancestors 'none'", csp)

    async def test_event_stream_headers(self):
        await self.start()
        resp = await self.client.get('/events', headers=HOST)
        self.assertEqual(resp.status, 200)
        self.assertEqual(resp.content_type, 'text/event-stream')
        self.assert_safe_headers(resp, 'events')
        resp.close()


class EventStreamTests(BoardTestCase):
    async def test_stream_starts_with_the_current_snapshot(self):
        await self.start()
        resp = await self.client.get('/events', headers=HOST)
        self.assertEqual(await next_block(resp), 'retry: 5000\n\n')
        self.assertEqual(await next_data(resp), sample_snapshot())
        resp.close()

    async def test_publish_delivers_a_new_snapshot(self):
        await self.start(snapshot_fn=self.counting_snapshot)
        resp = await self.client.get('/events', headers=HOST)
        self.assertEqual(await next_data(resp), {'n': 1})
        self.events.publish()
        self.assertEqual(await next_data(resp), {'n': 2})
        self.events.publish()
        self.assertEqual(await next_data(resp), {'n': 3})
        resp.close()

    async def test_a_burst_of_publishes_becomes_one_event(self):
        await self.start(snapshot_fn=self.counting_snapshot)
        resp = await self.client.get('/events', headers=HOST)
        await next_data(resp)
        for _ in range(10):
            self.events.publish()
        self.assertEqual(await next_data(resp), {'n': 2})
        with self.assertRaises(TimeoutError):
            await next_block(resp, timeout=0.3)
        self.assertEqual(self.calls, 2)
        resp.close()

    async def test_changes_during_the_coalescing_window_are_folded_in(self):
        gated = GatedSleep()
        await self.start(BoardEvents(coalesce_s=0.5, heartbeat_s=30, sleep=gated),
                         snapshot_fn=self.counting_snapshot)
        resp = await self.client.get('/events', headers=HOST)
        await next_data(resp)
        self.events.publish()
        await asyncio.wait_for(gated.entered.wait(), 2)
        for _ in range(5):
            self.events.publish()
            await asyncio.sleep(0.01)
        self.assertEqual(self.calls, 1)          # nothing sent while the window is open
        gated.gate.set()
        self.assertEqual(await next_data(resp), {'n': 2})
        with self.assertRaises(TimeoutError):
            await next_block(resp, timeout=0.3)
        self.assertEqual(self.calls, 2)
        self.assertEqual(gated.delays, [0.5])
        resp.close()

    async def test_every_open_stream_gets_the_change(self):
        await self.start(snapshot_fn=self.counting_snapshot)
        first = await self.client.get('/events', headers=HOST)
        second = await self.client.get('/events', headers=HOST)
        await next_data(first)
        await next_data(second)
        await until(lambda: self.events.stream_count == 2)
        self.events.publish()
        self.assertIn('n', await next_data(first))
        self.assertIn('n', await next_data(second))
        first.close()
        second.close()

    async def test_unchanged_snapshot_gives_heartbeat_comments(self):
        await self.start(BoardEvents(coalesce_s=0, heartbeat_s=0.05))
        resp = await self.client.get('/events', headers=HOST)
        await next_data(resp)
        for _ in range(3):
            self.assertEqual(await next_block(resp), ': ping\n\n')
        resp.close()

    async def test_heartbeat_sends_changes_nobody_published(self):
        # Sessions open and close and tasks move on and off screen outside the relay; the stream still shows it.
        await self.start(BoardEvents(coalesce_s=0, heartbeat_s=0.05))
        resp = await self.client.get('/events', headers=HOST)
        await next_data(resp)
        self.snap = {'codex_tasks': [{'title': 'Fix login bug', 'on_screen': False, 'paired_with': ''}]}
        self.assertEqual(await next_data(resp), self.snap)
        resp.close()

    async def test_publish_with_nothing_changed_sends_nothing(self):
        await self.start()
        resp = await self.client.get('/events', headers=HOST)
        await next_data(resp)
        self.events.publish()
        with self.assertRaises(TimeoutError):
            await next_block(resp, timeout=0.3)
        self.assertEqual(self.calls, 2)
        resp.close()

    async def test_snapshot_failure_keeps_the_stream_open(self):
        state = {'fail': False, 'value': 1}

        def flaky():
            if state['fail']:
                raise RuntimeError('PLANTED')
            return {'ok': state['value']}
        await self.start(snapshot_fn=flaky)
        resp = await self.client.get('/events', headers=HOST)
        await next_data(resp)
        state['fail'] = True
        with self.assertLogs('spark_session_relay.board', 'ERROR'):
            self.events.publish()
            block = await next_block(resp)
        self.assertTrue(block.startswith(':'))
        self.assertNotIn('PLANTED', block)
        state.update(fail=False, value=2)
        self.events.publish()
        self.assertEqual(await next_data(resp), {'ok': 2})
        resp.close()

    async def test_repeated_snapshot_failure_is_logged_once_per_streak(self):
        def broken():
            raise RuntimeError('PLANTED')
        await self.start(BoardEvents(coalesce_s=0, heartbeat_s=0.05), snapshot_fn=broken)
        with self.assertLogs('spark_session_relay.board', 'ERROR') as logs:
            resp = await self.client.get('/events', headers=HOST)
            await next_block(resp)                       # retry line
            for _ in range(4):
                self.assertEqual(await next_block(resp), ': status unavailable\n\n')
        self.assertEqual(len(logs.records), 1)
        resp.close()

    async def test_stream_limit_returns_503_and_frees_slots(self):
        await self.start(BoardEvents(coalesce_s=0, heartbeat_s=0.05, max_streams=1))
        first = await self.client.get('/events', headers=HOST)
        await next_data(first)
        refused = await self.client.get('/events', headers=HOST)
        self.assertEqual(refused.status, 503)
        first.close()
        await until(lambda: self.events.stream_count == 0)
        again = await self.client.get('/events', headers=HOST)
        self.assertEqual(again.status, 200)
        await next_data(again)
        again.close()

    async def test_close_ends_open_streams(self):
        await self.start()
        resp = await self.client.get('/events', headers=HOST)
        await next_data(resp)
        self.events.close()
        self.assertEqual(await asyncio.wait_for(resp.content.read(), 2), b'')
        await until(lambda: self.events.stream_count == 0)
        refused = await self.client.get('/events', headers=HOST)
        self.assertEqual(refused.status, 503)

    async def test_server_shutdown_does_not_wait_for_open_streams(self):
        events = BoardEvents(coalesce_s=0, heartbeat_s=60)
        client = TestClient(TestServer(build_board_app(self.snapshot_fn, events)))
        await client.start_server()
        resp = await client.get('/events', headers=HOST)
        await next_data(resp)
        await asyncio.wait_for(client.server.close(), 5)
        self.assertTrue(events.closed)
        await client.close()

    def test_publish_and_close_without_streams_are_harmless(self):
        events = BoardEvents()
        events.publish()
        events.close()
        events.close()
        events.publish()
        self.assertTrue(events.closed)
        self.assertEqual(events.stream_count, 0)


class StaticPageTests(unittest.TestCase):
    def setUp(self):
        self.html = (STATIC_DIR / 'board.html').read_text()
        self.js = (STATIC_DIR / 'board.js').read_text()

    def test_board_js_never_builds_html_from_strings(self):
        for banned in ('innerHTML', 'outerHTML', 'insertAdjacentHTML', 'eval', 'document.write',
                       'new Function', 'DOMParser', 'createContextualFragment'):
            self.assertNotIn(banned, self.js, banned)
        self.assertIn('textContent', self.js)

    def test_page_loads_no_external_resources(self):
        for text, name in ((self.html, 'board.html'), (self.js, 'board.js')):
            self.assertNotRegex(text, r'https?://', name)
            self.assertNotRegex(text, r'''(src|href)\s*=\s*["']//''', name)
            self.assertNotIn('@import', text, name)
            self.assertNotRegex(text, r'url\(', name)

    def test_page_has_one_external_script_and_no_inline_code(self):
        scripts = re.findall(r'<script\b[^>]*>', self.html)
        self.assertEqual(scripts, ['<script src="/board.js" defer>'])
        self.assertNotRegex(self.html, r'<script\b[^>]*>\s*\S[^<]*</script>')
        self.assertNotRegex(self.html, r'\son[a-z]+\s*=')
        self.assertNotRegex(self.html, r'javascript:')

    def test_page_has_no_input_controls(self):
        for tag in ('<form', '<input', '<textarea', '<button', '<select'):
            self.assertNotIn(tag, self.html)

    def test_monitor_has_no_control_links_or_admin_instructions(self):
        self.assertNotRegex(self.html, r'<(?:a|details|summary)\b|contenteditable|tabindex')
        self.assertNotRegex(self.js, r'''el\(['"](?:button|form|input|textarea|select|a|details)['"]''')
        for source in (self.html, self.js):
            self.assertNotIn('spark-session-relay admin', source)
            self.assertNotIn('spark-session-relay receive', source)

    def test_page_supports_light_and_dark(self):
        self.assertIn('@media (prefers-color-scheme: dark)', self.html)
        self.assertIn('<meta name="color-scheme" content="light dark">', self.html)

    def test_board_js_uses_sse_with_a_5_second_polling_fallback(self):
        self.assertIn("new EventSource('/events')", self.js)
        self.assertIn("fetch('/status.json'", self.js)
        self.assertRegex(self.js, r'POLL_MS\s*=\s*5000')


# A tiny DOM so board.js can run under node: enough API for textContent-only rendering.
NODE_HARNESS = r"""
const fs = require('fs');
const [jsPath, snapPath, scenario] = process.argv.slice(2);
const snapshot = JSON.parse(fs.readFileSync(snapPath, 'utf8'));
const errors = [];
const realImmediate = setImmediate;

class El {
  constructor(tag) { this.tagName = tag; this.kids = []; this.own = ''; this.className = ''; this.hidden = false;
    this.title = ''; this.attrs = {}; this.style = {}; }
  get content() { return { cloneNode: () => new El('svg') }; }
  set textContent(v) { this.kids = []; this.own = String(v); }
  get textContent() { return this.own + this.kids.map((k) => k.textContent).join(''); }
  set innerHTML(v) { errors.push('innerHTML used'); }
  set outerHTML(v) { errors.push('outerHTML used'); }
  insertAdjacentHTML() { errors.push('insertAdjacentHTML used'); }
  append(...items) { for (const i of items) this.kids.push(typeof i === 'string' ? Object.assign(new El('#text'), { own: i }) : i); }
  appendChild(k) { this.kids.push(k); return k; }
  replaceChildren(...items) { this.kids = []; this.own = ''; this.append(...items); }
  setAttribute(k, v) { this.attrs[k] = String(v); }
  removeAttribute(k) { delete this.attrs[k]; }
}
const byId = {};
global.document = { title: '', createElement: (t) => new El(t),
  getElementById: (id) => (byId[id] = byId[id] || new El('div')) };
global.window = global;
global.console = { ...console, error: (...a) => errors.push('console.error: ' + a.join(' ')),
  warn: (...a) => errors.push('console.warn: ' + a.join(' ')) };
const timers = [];
global.setInterval = (fn, ms) => { timers.push(['interval', ms]); return timers.length; };
global.setTimeout = (fn, ms) => { timers.push(['timeout', ms]); return timers.length; };
global.clearInterval = () => {}; global.clearTimeout = () => {};
let fetches = 0;
let releasePoll;
global.fetch = async (url) => { fetches += 1; if (url !== '/status.json') errors.push('fetched ' + url);
  if (scenario === 'offline') throw Error('offline');
  if (scenario === 'late') await new Promise(resolve => { releasePoll = resolve; });
  return { ok: true, status: 200, json: async () => snapshot }; };
let source = null;
delete global.EventSource;
if (scenario !== 'poll') {
  global.EventSource = class { constructor(url) { this.url = url; this.readyState = 0; source = this; }
    close() { this.readyState = 2; } };
  global.EventSource.CLOSED = 2;
}
process.on('uncaughtException', (e) => errors.push('uncaught: ' + e.stack));
process.on('unhandledRejection', (e) => errors.push('unhandled: ' + (e && e.stack)));
const tick = () => new Promise((r) => realImmediate(r));
function dump() {
  const text = Object.entries(byId).map(([id, el]) => id + ': ' + el.textContent).join('\n');
  const hidden = Object.fromEntries(Object.entries(byId).map(([id, el]) => [id, el.hidden]));
  return { text: text + '\ntitle: ' + document.title, hidden, link: byId['link-text'] ? byId['link-text'].textContent : '' };
}
(async () => {
  require(jsPath);
  await tick(); await tick(); await tick();
  const out = { scenario, fetches, timers };
  if (scenario !== 'poll') {
    out.url = source && source.url;
    out.fetchesBeforeOpen = fetches;
    source.readyState = 1;
    source.onmessage({ data: JSON.stringify(snapshot) });
    await tick();
    out.live = dump();
    source.readyState = scenario === 'late' ? 0 : 2;
    source.onerror();
    if (scenario === 'late') {
      source.onmessage({ data: JSON.stringify({...snapshot, pairs: []}) });
      releasePoll();
    }
    await tick(); await tick();
    out.fetchesAfterError = fetches;
    out.timersAfterError = timers.slice();
  }
  Object.assign(out, dump(), { errors });
  process.stdout.write(JSON.stringify(out));
})();
"""


@unittest.skipUnless(shutil.which('node'), 'node is not installed')
class BoardScriptRenderTests(unittest.TestCase):
    def run_board(self, snapshot, scenario='poll'):
        with tempfile.TemporaryDirectory() as tmp:
            harness = Path(tmp) / 'harness.js'
            harness.write_text(NODE_HARNESS)
            snap = Path(tmp) / 'snap.json'
            snap.write_text(json.dumps(snapshot))
            proc = subprocess.run(['node', str(harness), str(STATIC_DIR / 'board.js'), str(snap), scenario],
                                  capture_output=True, text=True, timeout=30)
        self.assertEqual(proc.returncode, 0, proc.stderr)
        out = json.loads(proc.stdout)
        self.assertEqual(out['errors'], [])
        return out

    def section(self, out, name):
        return next(line for line in out['text'].split('\n') if line.startswith(name + ': '))

    def test_lists_active_links_without_directories_or_settings(self):
        snap = sample_snapshot()
        snap['pairs'][0]['since'] = time.time() - 610
        snap['antigravity'] = dict(online=True, sessions=[dict(title='Unpaired desktop chat')])
        out = self.run_board(snap)
        self.assertRegex(self.section(out, 'pairs'),
                         r'ClaudeLogin review7f3a10 minCodexFix login bug'
                         r'.*ClaudeDocs cleanup19bc[0-9]+ daysCodexRelease notes')
        self.assertEqual(self.section(out, 'count'), 'count: 2')
        self.assertIn('title: Spark Session Relay · 2 connections', out['text'])
        for word in ('Asking a question', 'Spare task', 'Unpaired desktop chat', 'On screen',
                     'user setting', '3.0.0', '26.1007.1'):
            self.assertNotIn(word, out['text'])
        for word in ('Claude inbox open', 'Codex check pending', 'Antigravity connected'):
            self.assertIn(word, self.section(out, 'apps'))
        self.assertTrue(out['hidden']['banner'])
        self.assertIn(['interval', 5000], out['timers'])

    def test_team_uses_link_membership_instead_of_duplicate_titles(self):
        snap = sample_snapshot()
        snap['pairs'][0]['team'] = 1
        snap['pairs'][1]['claude'] = 'Login review'
        snap['pairs'].append(dict(team=1, short='1234', codex='Fix login bug', antigravity='Test',
                                  waiting_for=['antigravity']))
        view = self.section(self.run_board(snap), 'pairs')
        for word in ('Team 1', 'Claude and Antigravity unlinked', 'Awaiting reply from Antigravity',
                     'Other connections', '19bc'):
            self.assertIn(word, view)
        snap['pairs'].append(dict(team=1, short='5678', claude='Login review', antigravity='Test'))
        view = self.section(self.run_board(snap), 'pairs')
        self.assertIn('5678', view)
        self.assertNotIn('unlinked', view)

    def test_antigravity_pairs_render_only_their_two_members(self):
        snap = sample_snapshot()
        snap['pairs'] = [dict(short='faaa', antigravity='Check', codex='Work', started_by='antigravity')]
        snap['antigravity'] = dict(online=True, sessions=[dict(title='Another session', idle=True)])
        out = self.run_board(snap)
        self.assertIn('Antigravity connected', self.section(out, 'apps'))
        self.assertNotIn('Another session', out['text'])
        row = self.section(out, 'pairs')
        self.assertIn('CodexWorkfaaaAntigravityCheck', row)
        self.assertNotIn('Claude', row)
        self.assertIn('title: Spark Session Relay · 1 connection', out['text'])

    def test_alert_keeps_reference_without_recovery_command(self):
        snap = sample_snapshot()
        snap['pairs'][0].update(antigravity='Checks', waiting_for=['antigravity'],
                                attention='Antigravity has not collected 7f3a#1. Check for a prompt '
                                          'or ask that session to run ~/.local/bin/spark-session-relay receive --ref 7f3a#1')
        del snap['pairs'][0]['claude']
        view = self.section(self.run_board(snap), 'pairs')
        self.assertIn('Antigravity has not collected 7f3a#1', view)
        self.assertNotIn('spark-session-relay receive', view)
        self.assertNotIn('Awaiting reply', view)

    def test_never_renders_fields_outside_the_schema(self):
        snap = sample_snapshot()
        snap['pairs'][0].update(body='PLANTED-BODY', id='PLANTED-ID', folder='/home/demo/PLANTED-DIR',
                                state='PLANTED-STATE', used='PLANTED-USED', budget='PLANTED-BUDGET',
                                last={'to_codex': 'PLANTED-LAST'}, initiator='PLANTED-INITIATOR')
        snap['claude_sessions'][0].update(cwd='/home/demo/PLANTED-CWD', host_session_id='local_PLANTED',
                                          status='PLANTED-STATUS', inbox='PLANTED-INBOX')
        snap['codex_tasks'][0].update(thread_id='PLANTED-THREAD', rollout_path='/PLANTED/rollout',
                                      status='PLANTED-STATUS', sandbox='PLANTED-SANDBOX')
        snap['codex'].update(installed='PLANTED-VERSION', last_verified='PLANTED-VERIFIED')
        snap['claude_inbox']['source'] = 'PLANTED-SOURCE'
        snap['relay']['state_dir'] = '/home/demo/.local/state/PLANTED'
        snap['messages'] = [{'body': 'PLANTED-MESSAGE'}]
        out = self.run_board(snap)
        self.assertNotIn('PLANTED', out['text'])

    def test_markup_in_titles_is_shown_as_text(self):
        snap = sample_snapshot()
        snap['pairs'][0]['claude'] = '<img src=x onerror=alert(1)>'
        out = self.run_board(snap)
        self.assertIn('<img src=x onerror=alert(1)>', out['text'])

    def test_paused_then_degraded_never_suggests_admin_commands(self):
        snap = sample_snapshot()
        snap['relay']['paused'] = True
        out = self.run_board(snap)
        self.assertFalse(out['hidden']['banner'])
        self.assertEqual(out['link'], 'Paused')
        self.assertFalse(out['hidden']['pairs'])
        self.assertIn('Delivery is paused.', out['text'])
        snap['relay']['degraded'] = 'corrupt journal. Run spark-session-relay admin resume'
        out = self.run_board(snap)
        self.assertTrue(out['hidden']['pairs'])
        self.assertTrue(out['hidden']['apps'])
        self.assertNotIn('spark-session-relay admin', out['text'])
        self.assertIn('title: Spark Session Relay · Degraded', out['text'])

    def test_closed_inbox_and_disconnected_apps(self):
        snap = sample_snapshot()
        snap['claude_inbox'] = {'configured': 'closed', 'reason': 'private diagnostic'}
        snap['codex'] = {'reachable': False, 'warning': None}
        snap['antigravity'] = {'online': False}
        out = self.run_board(snap)
        apps = self.section(out, 'apps')
        for state in ('Claude inbox closed', 'Codex offline', 'Antigravity offline'):
            self.assertIn(state, apps)
        self.assertNotIn('private diagnostic', out['text'])

    def test_conditional_inbox_is_neutral(self):
        snap = sample_snapshot()
        snap['claude_inbox'] = {'configured': 'conditional', 'reason': 'private diagnostic'}
        out = self.run_board(snap)
        self.assertIn('Claude varies by mode', self.section(out, 'apps'))
        self.assertNotIn('private diagnostic', out['text'])

    def test_unknown_inbox_setting(self):
        snap = sample_snapshot()
        snap['claude_inbox'] = {'configured': 'unknown', 'reason': 'settings.json is not valid JSON'}
        out = self.run_board(snap)
        self.assertIn('Claude inbox unknown', self.section(out, 'apps'))
        self.assertNotIn('settings.json', out['text'])

    def test_empty_snapshot_shows_one_empty_state(self):
        out = self.run_board({'pairs': []})
        self.assertIn('No active connections', out['text'])
        self.assertIn('title: Spark Session Relay · 0 connections', out['text'])

    def test_late_fallback_response_does_not_resurrect_ended_links(self):
        out = self.run_board(sample_snapshot(), scenario='late')
        self.assertEqual(out['link'], 'Live')
        self.assertIn('Login review', out['live']['text'])
        self.assertNotIn('Login review', out['text'])
        self.assertIn('No active connections', out['text'])

    def test_lost_connection_marks_data_stale(self):
        out = self.run_board(sample_snapshot(), scenario='offline')
        self.assertEqual(out['link'], 'Offline')
        self.assertTrue(out['hidden']['apps'])
        self.assertIn('last known connections', out['text'])
        self.assertIn('Login review', out['text'])

    def test_live_stream_then_fallback_to_polling(self):
        out = self.run_board(sample_snapshot(), scenario='sse')
        self.assertEqual(out['url'], '/events')
        self.assertEqual(out['fetchesBeforeOpen'], 0)
        self.assertIn('Live', out['live']['link'])
        self.assertIn('Login review', out['live']['text'])
        self.assertGreaterEqual(out['fetchesAfterError'], 1)
        self.assertIn(['interval', 5000], out['timersAfterError'])
        self.assertIn('5 s', out['link'])


if __name__ == '__main__':
    unittest.main()
