"""The agent API: HTTP/1.1 on the unix socket $XDG_RUNTIME_DIR/spark-session-relay/api.sock.

POST /v1/<op> carries {"req_id": str | null, "args": {...}}. GET /v1/ping is the liveness probe the
CLI uses around an auto-start; it needs no identity. Every answer is HTTP 200 with the JSON
{exit, result, text, data} the CLI prints, refusals and errors included, so the CLI never has to
guess. The caller is the process at the other end of the socket (SO_PEERCRED), never anything the
request says about itself. Logs hold the op, the pid and the outcome, never a body.
"""
import asyncio
import json
import logging
import os
import re
import socket
import struct
import traceback
from functools import partial
from pathlib import Path

from aiohttp import web

from spark_session_relay import texts
from spark_session_relay.config import EXIT_OK, EXIT_RULES, EXIT_UNAVAILABLE, VERSION
from spark_session_relay.identity import NOT_AGENT_TEXT, IdentityError, IdentityUnavailable
from spark_session_relay.service import STATE_CHANGING

log = logging.getLogger(__name__)

BODY_MAX = 512 * 1024            # a 200 KiB message plus JSON escaping, with room to spare
REQ_ID_MAX = 200
SHUTDOWN_S = 3.0                 # in-flight requests get this long when relayd stops
_UCRED = struct.Struct('3i')     # struct ucred: pid, uid, gid
_OP_LABEL = re.compile(r'[a-z][a-z-]{0,23}')
_dumps = partial(json.dumps, ensure_ascii=False)

MALFORMED_TEXT = texts.usage('The request was not the JSON Spark Session Relay expects: {"req_id": ..., "args": {...}}.')
TOO_LARGE_TEXT = texts.done(f'The request is larger than {BODY_MAX // 1024} KiB, so Spark Session Relay did not read it.',
                            next_step='write large content to a file under /tmp/spark-session-relay/<pair>/ and send its '
                                      'absolute path instead.')
NO_SUCH_TEXT = texts.usage('Spark Session Relay has no such request; the spark-session-relay command sends POST /v1/<command>.')


def _answer(exit_code: int, result: str, text: str, data: dict | None = None) -> web.Response:
    return web.json_response({'exit': exit_code, 'result': result, 'text': text, 'data': data or {}},
                             dumps=_dumps)


def error_site(error: BaseException) -> str:
    """file:line of the innermost frames: enough to debug, never the exception's text."""
    frames = traceback.extract_tb(error.__traceback__)[-3:]
    return ' < '.join(f'{Path(f.filename).name}:{f.lineno}' for f in reversed(frames))


def _parse(raw: bytes) -> tuple[str | None, dict]:
    """(req_id, args) of a request body; ValueError when it is not the documented shape."""
    payload = json.loads(raw) if raw.strip() else {}
    if not isinstance(payload, dict):
        raise ValueError('not an object')
    req_id, args = payload.get('req_id'), payload.get('args', {})
    if not isinstance(args, dict):
        raise ValueError('args is not an object')
    if req_id is not None and (not isinstance(req_id, str) or len(req_id) > REQ_ID_MAX):
        raise ValueError('bad req_id')
    return req_id, args


def peer_credentials(request: web.Request) -> tuple[int, int]:
    """(pid, uid) of the process at the other end of this request's unix socket."""
    sock = request.transport.get_extra_info('socket')
    pid, uid, _gid = _UCRED.unpack(sock.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, _UCRED.size))
    return pid, uid


def build_api_app(service, resolver, on_change=None) -> web.Application:
    """The API as an aiohttp app. `service.handle(caller, op, args, req_id)` answers every op;
    `resolver.resolve(pid, op)` names the caller; `on_change()` follows every state-changing op."""

    async def ping(request: web.Request) -> web.Response:
        return _answer(EXIT_OK, 'pong', 'relay up', {'version': VERSION, 'degraded': service.degraded})

    async def call(request: web.Request) -> web.Response:
        op = request.match_info['op']
        label = op if _OP_LABEL.fullmatch(op) else '?'
        try:
            req_id, args = _parse(await request.read())
        except web.HTTPRequestEntityTooLarge:
            log.info('api %s: request over %d bytes refused', label, BODY_MAX)
            return _answer(EXIT_RULES, 'too_large', TOO_LARGE_TEXT)
        except (ValueError, RecursionError):
            log.info('api %s: malformed request', label)
            return _answer(EXIT_RULES, 'usage', MALFORMED_TEXT)
        try:
            pid, uid = peer_credentials(request)
            if pid <= 0 or uid != os.getuid():
                raise IdentityError(NOT_AGENT_TEXT)
            try:
                caller = resolver.resolve(pid, op)
            except IdentityUnavailable:
                # Nothing has reached the service. Retry only the identity check.
                await asyncio.sleep(0.1)
                caller = resolver.resolve(pid, op)
        except IdentityUnavailable as error:
            return _answer(error.exit, 'unavailable', error.text)
        except IdentityError as refusal:
            log.info('api %s: caller refused', label)
            return _answer(refusal.exit, 'not_allowed', refusal.text)
        except Exception as error:
            return _failed(label, error)
        try:
            result = await service.handle(caller, op, args, req_id)
            response = _answer(result.exit, result.result, result.text, result.data)
            log.info('api %s from pid %d (%s): exit %d %s', label, caller.pid,
                     caller.side.value if caller.side is not None else 'any', result.exit, result.result)
        except Exception as error:
            response = _failed(label, error)
        if op in STATE_CHANGING:
            _changed(on_change)
        return response

    async def unknown(request: web.Request) -> web.Response:
        return _answer(EXIT_RULES, 'usage', NO_SUCH_TEXT)

    app = web.Application(client_max_size=BODY_MAX)
    app.router.add_get('/v1/ping', ping, allow_head=False)
    app.router.add_post('/v1/{op}', call)
    app.router.add_route('*', '/{tail:.*}', unknown)
    return app


def _failed(label: str, error: Exception) -> web.Response:
    log.error('api %s failed: %s at %s', label, type(error).__name__, error_site(error))
    return _answer(EXIT_UNAVAILABLE, 'error', texts.internal_error())


def _changed(on_change) -> None:
    if on_change is None:
        return
    try:
        on_change()
    except Exception as error:
        log.warning('change notification failed: %s', type(error).__name__)


async def start_api(app: web.Application, path: Path) -> web.AppRunner:
    """Serve `app` on the unix socket `path` (mode 0600 in a 0700 directory). A stale file at `path`
    must already be gone: only relayd, holding its lock, may remove it."""
    path = Path(path)
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    os.chmod(path.parent, 0o700)
    runner = web.AppRunner(app, access_log=None, shutdown_timeout=SHUTDOWN_S)
    await runner.setup()
    try:
        await web.UnixSite(runner, str(path)).start()
        os.chmod(path, 0o600)
    except BaseException:
        await runner.cleanup()
        raise
    return runner
