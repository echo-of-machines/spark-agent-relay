"""Stand-in for the Claude engine in tests/test_g2_claude_accept_probe.py: no model, no network.

It mimics what gate G2 observes (spikes S3/S8): a registry record and a 0600 inbox socket, a
'held' receipt to the frame's `from` address when the inbox policy is not accept, and on
delivery an S3-shape transcript row, an assistant row and a stream-json result on stdout.
Environment: G2_FAKE_HOME, G2_FAKE_CC_SOCKS, and the switches G2_FAKE_HOT_RELOAD (re-read user
settings per message), G2_FAKE_RELEASE (deliver held frames once accepted) and
G2_FAKE_IGNORE_USER (never take the value from user settings).
"""
import json
import os
import re
import socket
import sys
import threading
import time
import uuid
from pathlib import Path

HOME = Path(os.environ['G2_FAKE_HOME'])
SOCKS = Path(os.environ['G2_FAKE_CC_SOCKS'])
HOT = os.environ.get('G2_FAKE_HOT_RELOAD') == '1'
RELEASE = os.environ.get('G2_FAKE_RELEASE') == '1'
IGNORE_USER = os.environ.get('G2_FAKE_IGNORE_USER') == '1'

argv = sys.argv[1:]
FLAG = json.loads(argv[argv.index('--settings') + 1]) if '--settings' in argv else {}
SOURCES = argv[argv.index('--setting-sources') + 1].split(',') if '--setting-sources' in argv else []
PID, SID = os.getpid(), str(uuid.uuid4())
SOCK = SOCKS / f'{PID}.sock'
REGISTRY = HOME / '.claude' / 'sessions' / f'{PID}.json'
TRANSCRIPT = HOME / '.claude' / 'projects' / re.sub(r'[^A-Za-z0-9]', '-', os.getcwd()) / f'{SID}.jsonl'
lock = threading.Lock()
held = []


def user_value():
    try:
        return json.loads((HOME / '.claude' / 'settings.json').read_text()).get('crossSessionInbound')
    except (OSError, ValueError):
        return None


AT_START = user_value()


def accepting():
    if 'crossSessionInbound' in FLAG:
        return FLAG['crossSessionInbound'] == 'accept'
    if IGNORE_USER or 'user' not in SOURCES:
        return False
    return (user_value() if HOT else AT_START) == 'accept'


def write_registry(status):
    REGISTRY.parent.mkdir(parents=True, exist_ok=True)
    REGISTRY.write_text(json.dumps({'pid': PID, 'sessionId': SID, 'procStart': '0', 'status': status,
                                    'messagingSocketPath': str(SOCK), 'entrypoint': 'sdk-cli',
                                    'kind': 'interactive', 'peerProtocol': 1}))


def receipt(frame, status):
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as s:
        s.connect(frame['from'].removeprefix('uds:'))
        s.sendall(json.dumps({'type': 'control', 'action': 'peer_message_status', 'status': status,
                              'reason': f'fake engine: {status}', 'orig_msg_id': frame['msg_id'],
                              'from': f'uds:{SOCK}'}).encode() + b'\n')


def deliver(frame):
    with lock:
        write_registry('busy')
        content = frame['message']['content']
        word = (re.search(r'single word (\w+)', content) or [None, 'OK'])[1]
        TRANSCRIPT.parent.mkdir(parents=True, exist_ok=True)
        with open(TRANSCRIPT, 'a') as f:
            f.write(json.dumps({'type': 'user', 'message': {'role': 'user', 'content': content},
                                'uuid': str(uuid.uuid4()), 'sessionId': SID,
                                'origin': {'kind': 'peer', 'from': frame['from'], 'verifiedPeerPid': 1,
                                           'verifiedPeerProcStart': '1', 'msg_id': frame['msg_id']}}) + '\n')
            reply = {'role': 'assistant', 'content': [{'type': 'text', 'text': word}], 'stop_reason': 'end_turn'}
            f.write(json.dumps({'type': 'assistant', 'message': reply}) + '\n')
        print(json.dumps({'type': 'result', 'subtype': 'success', 'result': word, 'is_error': False}), flush=True)
        time.sleep(0.2)
        write_registry('idle')


def serve(server):
    while True:
        conn, _ = server.accept()
        with conn:
            data = b''
            while not data.endswith(b'\n'):
                chunk = conn.recv(65536)
                if not chunk:
                    break
                data += chunk
        if not data.strip():
            continue
        frame = json.loads(data)
        if accepting():
            deliver(frame)
        else:
            held.append(frame)
            receipt(frame, 'held')


def releaser():
    while True:
        time.sleep(0.1)
        if RELEASE and held and accepting():
            frame = held.pop(0)
            deliver(frame)
            receipt(frame, 'delivered')


def main():
    server = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    server.bind(str(SOCK))
    os.chmod(SOCK, 0o600)
    server.listen(8)
    (HOME / '.claude' / 'session-env' / SID).mkdir(parents=True, exist_ok=True)
    write_registry('idle')
    threading.Thread(target=serve, args=(server,), daemon=True).start()
    threading.Thread(target=releaser, daemon=True).start()
    for _ in sys.stdin:          # idle until stdin closes, like `claude -p --input-format stream-json`
        pass
    server.close()
    SOCK.unlink()
    REGISTRY.unlink()


if __name__ == '__main__':
    main()
