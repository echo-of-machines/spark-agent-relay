"""Read-only status board for http://127.0.0.1:7789.

Four GET routes and nothing else. A request must name the board's own Host
(DNS-rebinding defence) and may not come from another origin. Every response
carries nosniff and no-store, and no CORS headers are ever sent, so other web
pages cannot read the board. The snapshot is built by the service (titles
and attention flags only, no endpoint ids, folders, paths, message bodies or counts) and is
passed through unchanged.
"""
import asyncio
import json
import logging
from pathlib import Path

from aiohttp import web

from spark_session_relay.config import BOARD_ALLOWED_HOSTS

log = logging.getLogger(__name__)

STATIC_DIR = Path(__file__).with_name('static')
ALLOWED_ORIGINS = frozenset('http://' + host for host in BOARD_ALLOWED_HOSTS)
SSE_COALESCE_S = 0.25          # at most one snapshot per stream per window
SSE_HEARTBEAT_S = 5.0          # re-check unpublished changes; ping keeps the line alive
SSE_WRITE_TIMEOUT_S = 10.0     # a tab that stops reading is dropped
SSE_MAX_STREAMS = 16
SSE_RETRY_MS = 5000
CSP = ("default-src 'none'; script-src 'self'; style-src 'unsafe-inline'; "
       "connect-src 'self'; img-src 'self' data:; base-uri 'none'; form-action 'none'; "
       "frame-ancestors 'none'")
SAFETY_HEADERS = {'X-Content-Type-Options': 'nosniff', 'Cache-Control': 'no-store',
                  'Content-Security-Policy': CSP, 'Referrer-Policy': 'no-referrer'}
WRONG_HOST = 'Misdirected request. Open the board at http://127.0.0.1:7789/\n'


class BoardEvents:
    """Change notifications for /events.

    publish() only raises a per-stream flag, so any number of changes before a
    stream wakes (plus those inside the coalescing window) become one snapshot.
    Streams also re-check every heartbeat_s, because sessions open and close
    and tasks move on and off screen outside the relay, and nobody publishes that.
    """

    def __init__(self, coalesce_s=SSE_COALESCE_S, heartbeat_s=SSE_HEARTBEAT_S,
                 max_streams=SSE_MAX_STREAMS, sleep=asyncio.sleep):
        self.coalesce_s = coalesce_s
        self.heartbeat_s = heartbeat_s
        self.max_streams = max_streams
        self.sleep = sleep
        self.closed = False
        self._flags = set()

    @property
    def stream_count(self) -> int:
        return len(self._flags)

    def publish(self) -> None:
        for flag in self._flags:
            flag.set()

    def close(self) -> None:
        """End every open stream (daemon shutdown) and refuse new ones."""
        self.closed = True
        for flag in self._flags:
            flag.set()

    def subscribe(self) -> asyncio.Event | None:
        if self.closed or len(self._flags) >= self.max_streams:
            return None
        flag = asyncio.Event()
        self._flags.add(flag)
        return flag

    def unsubscribe(self, flag: asyncio.Event) -> None:
        self._flags.discard(flag)

    async def wait(self, flag: asyncio.Event) -> bool:
        """True once a change is pending (after the coalescing window), False when a heartbeat is due."""
        try:
            await asyncio.wait_for(flag.wait(), self.heartbeat_s)
        except TimeoutError:
            return False
        if self.coalesce_s > 0 and not self.closed:
            await self.sleep(self.coalesce_s)
        return True


def _encode(snapshot_fn, log_failure=True) -> bytes | None:
    try:
        return json.dumps(snapshot_fn(), separators=(',', ':')).encode()
    except Exception as exc:  # a broken snapshot must not take the board down
        if log_failure:
            log.error('board snapshot failed: %s', type(exc).__name__)
        return None


async def _stream(request, snapshot_fn, events: BoardEvents) -> web.StreamResponse:
    flag = events.subscribe()
    if flag is None:
        return web.Response(status=503, text='Too many board connections.\n')
    resp = web.StreamResponse(headers={'Content-Type': 'text/event-stream'})
    try:
        await resp.prepare(request)
        await asyncio.wait_for(resp.write(f'retry: {SSE_RETRY_MS}\n\n'.encode()), SSE_WRITE_TIMEOUT_S)
        last, failing, published = None, False, True
        while not events.closed:
            flag.clear()          # before the snapshot, so a change made during it is not lost
            body = _encode(snapshot_fn, log_failure=not failing)
            failing = body is None
            if failing:
                chunk = b': status unavailable\n\n'
            elif body != last:
                chunk, last = b'data: ' + body + b'\n\n', body
            else:
                chunk = b'' if published else b': ping\n\n'
            if chunk:
                await asyncio.wait_for(resp.write(chunk), SSE_WRITE_TIMEOUT_S)
            published = await events.wait(flag)
    except (ConnectionError, TimeoutError):
        pass                      # the tab closed or stopped reading
    finally:
        events.unsubscribe(flag)
    return resp


@web.middleware
async def _guard(request, handler):
    hosts = request.headers.getall('Host', [])
    if len(hosts) != 1 or hosts[0] not in BOARD_ALLOWED_HOSTS:
        return web.Response(status=421, text=WRONG_HOST)
    if any(origin not in ALLOWED_ORIGINS for origin in request.headers.getall('Origin', [])):
        return web.Response(status=403, text='Cross-origin requests are not allowed.\n')
    return await handler(request)


async def _safety_headers(request, response):
    response.headers.update(SAFETY_HEADERS)


def build_board_app(snapshot_fn, events: 'BoardEvents') -> web.Application:
    """The board as an aiohttp app; the daemon binds it to BOARD_HOST:BOARD_PORT."""
    page = (STATIC_DIR / 'board.html').read_bytes()
    script = (STATIC_DIR / 'board.js').read_bytes()

    async def index(request):
        return web.Response(body=page, content_type='text/html', charset='utf-8')

    async def board_js(request):
        return web.Response(body=script, content_type='text/javascript', charset='utf-8')

    async def status(request):
        body = _encode(snapshot_fn)
        if body is None:
            return web.json_response({'error': 'status unavailable'}, status=503)
        return web.Response(body=body, content_type='application/json')

    async def stream(request):
        return await _stream(request, snapshot_fn, events)

    async def close_streams(app):
        events.close()            # open streams would otherwise hold shutdown for minutes

    app = web.Application(middlewares=[_guard], client_max_size=4096)
    app.on_response_prepare.append(_safety_headers)
    app.on_shutdown.append(close_streams)
    for path, handler in (('/', index), ('/board.js', board_js), ('/status.json', status),
                          ('/events', stream)):
        app.router.add_get(path, handler, allow_head=False)
    return app
