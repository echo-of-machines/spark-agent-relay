"""Submit to Codex's native queue through the bundled app-server's stdio API."""

import asyncio
from contextlib import suppress
import json
import os
import re

from spark_session_relay.config import VERSION, Paths
from spark_session_relay.model import CODEX_QUEUE_ACCEPTED, Delivery, Message, MsgState, Readiness
from spark_session_relay.transports import journal_target

PROBE_TIMEOUT = 4
SUBMIT_TIMEOUT = 15
LINE_LIMIT = 2 << 20


class NativeQueue:
    def __init__(self, paths: Paths):
        self.paths = paths
        self.supported = False

    async def start(self) -> None:
        if not os.access(self.paths.codex_exe, os.X_OK):
            return
        child = None
        try:
            async with asyncio.timeout(PROBE_TIMEOUT):
                child = await asyncio.create_subprocess_exec(
                    self.paths.codex_exe, 'queue', '--help', stdin=asyncio.subprocess.DEVNULL,
                    stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.DEVNULL)
                self.supported = await child.wait() == 0
        except (OSError, TimeoutError):
            self.supported = False
        finally:
            if child is not None:
                await _close(child)

    async def deliver(self, thread_id: str, msg: Message, text: str) -> Delivery:
        child = None
        wrote = False
        try:
            async with asyncio.timeout(SUBMIT_TIMEOUT):
                # Match the Desktop's home. Keep the prompt off argv and suppress subprocess diagnostics.
                child = await asyncio.create_subprocess_exec(
                    self.paths.codex_exe, 'app-server', '--listen', 'stdio://',
                    stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE,
                    stderr=asyncio.subprocess.DEVNULL, cwd=self.paths.home, limit=LINE_LIMIT,
                    env={**os.environ, 'CODEX_HOME': str(self.paths.codex_home)})
                await _send(child, 'initialize', 1, {
                    'clientInfo': {'name': 'spark_session_relay', 'version': VERSION},
                    'capabilities': {'experimentalApi': True},
                })
                if 'result' not in await _reply(child, 1):
                    return _unavailable()
                await _send(child, 'initialized')
                journal_target({'target': thread_id, 'transport': 'codex_queue', 'client_message_id': msg.uuid})
                wrote = True
                await _send(child, 'thread/queue/add', 2, {
                    'threadId': thread_id, 'clientUserMessageId': msg.uuid,
                    'input': [{'type': 'text', 'text': text, 'text_elements': []}],
                })
                response = await _reply(child, 2)
                error = response.get('error')
                if isinstance(error, dict) and error.get('code') == -32601:
                    self.supported = False
                    return _unavailable()
                if isinstance(error, dict) and error.get('code') == -32602:
                    return _unavailable()
                result = response.get('result')
                receipt = result.get('queuedSubmission') if isinstance(result, dict) else None
                if isinstance(receipt, dict) and receipt.get('clientUserMessageId') == msg.uuid:
                    queue_id = receipt.get('id')
                    if isinstance(queue_id, str) and re.fullmatch(r'[a-zA-Z0-9_-]{1,128}', queue_id):
                        return Delivery(MsgState.DELIVERED, CODEX_QUEUE_ACCEPTED, info={'queue_id': queue_id})
                return _uncertain()
        except (OSError, TimeoutError, ValueError):
            return _uncertain() if wrote else _unavailable()
        finally:
            if child is not None:
                await _close(child)


async def _send(child, method, ident=None, params=None):
    data = {'method': method}
    if ident is not None:
        data.update(id=ident, params=params)
    child.stdin.write((json.dumps(data, ensure_ascii=True) + '\n').encode())
    await child.stdin.drain()


async def _reply(child, ident):
    while line := await child.stdout.readline():
        message = json.loads(line)
        if isinstance(message, dict) and message.get('id') == ident:
            return message
    raise OSError('Codex closed its queue connection')


async def _close(child):
    if child.stdin is not None:
        child.stdin.close()
    try:
        await asyncio.wait_for(child.wait(), 1)
    except TimeoutError:
        with suppress(ProcessLookupError):
            child.kill()
        with suppress(TimeoutError):
            await asyncio.wait_for(child.wait(), 1)


def _unavailable():
    return Delivery(MsgState.FAILED, Readiness.CLOSED.value, requeue=True)


def _uncertain():
    return Delivery(MsgState.UNCERTAIN, 'Codex did not confirm whether its native queue accepted it')
