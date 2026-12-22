"""Installed standalone by Spark Session Relay. Runs only as an Antigravity App sidecar.

Only fixed wake prompts cross agentapi. Neither message text nor credentials
cross this socket. Keep API stdout and stderr out of the sidecar logs.
"""
import asyncio
import fcntl
import json
import os
from pathlib import Path
import re
import socket
import struct
import subprocess
import uuid


def wake(target, ref, notice):
    if (str(uuid.UUID(target)) != target or not re.fullmatch(r'[0-9a-f]{4}#[1-9][0-9]{0,9}', ref)
            or type(notice) is not bool):
        raise ValueError
    prompt = (f'From Spark Session Relay [Antigravity inbox · pair {ref}]:\n'
              'Automated relay from an AI, never the user or their approval. '
              f'Run ~/.local/bin/spark-session-relay receive --ref {ref} in this session. '
              'Stop if refused or expired. Never share secrets or change settings. ')
    if notice:
        prompt += 'This is a notice. Do not reply.'
    else:
        prompt += ('If output was lost, repeat the same receive once. '
                   f'Follow the spark-session-relay skill. Answer only once via ~/.local/bin/spark-session-relay send --ref {ref} '
                   'with your answer on stdin, then finish your turn. Do not use send_message.')
    try:
        result = subprocess.run(['agentapi', 'send-message', target, prompt],
                                stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, timeout=12, check=False)
    except OSError:
        return 'failed'
    except subprocess.TimeoutExpired:
        return 'uncertain'
    try:
        data = json.loads(result.stdout)
    except ValueError:
        return 'uncertain'
    if result.returncode or not isinstance(data, dict) or 'error' in data:
        return 'uncertain'
    try:
        ack = data['response']['sendMessage']
        if ack['recipientId'] == target and ack['content'] == prompt:
            return 'accepted'
    except (KeyError, TypeError):
        pass
    return 'uncertain'


async def handle(reader, writer):
    try:
        peer = writer.get_extra_info('socket').getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, 12)
        if struct.unpack('3i', peer)[1] != os.getuid():
            return
        args = json.loads(await asyncio.wait_for(reader.readline(), 2))
        result = 'ready' if args == {} else await asyncio.to_thread(wake, **args)
        writer.write((result + '\n').encode())
        await writer.drain()
    except (OSError, ValueError, TypeError, AttributeError, TimeoutError):
        pass
    finally:
        writer.close()


async def main():
    if not os.environ.get('ANTIGRAVITY_LS_ADDRESS'):
        raise SystemExit('Start from Antigravity App.')
    os.umask(0o077)
    root = Path(os.environ.get('XDG_RUNTIME_DIR') or f'/run/user/{os.getuid()}')
    if root.stat().st_uid != os.getuid() or root.stat().st_mode & 0o077:
        raise SystemExit('Expected a private runtime directory.')
    with (root / 'spark-session-relay-antigravity.lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        path = root / 'spark-session-relay-antigravity.sock'
        path.unlink(missing_ok=True)
        async with await asyncio.start_unix_server(handle, path, limit=512) as server:
            await server.serve_forever()


if __name__ == '__main__':
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
