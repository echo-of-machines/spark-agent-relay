#!/usr/bin/env python3
"""Gate G1: live checks of the Codex Desktop IPC calls Spark Session Relay v3 relies on.

Run from the repository root, one subcommand at a time, in the order of gates/README.md:
  versions     read-only: installed ChatGPT version; owner discovery sent with a wrong method version
  probe        read-only: owner discovery and one snapshot (runtime status, title, rolloutPath)
  start-turn   sends ONE tiny turn into the scratch task: reply shape, latency, whether the reply
               comes at turn start or completion, and whether its text shows in the task's rollout file
  busy-turn    start-turn while the scratch task is mid-turn: the error shape the relay must classify
  follow       keeps a follower subscription open N minutes: stream volume, runtime status
               transitions, and whether the window still holds the task at the end
Every run writes gates/results/g1-<subcommand>-<timestamp>.json and prints a short summary.
start-turn and busy-turn only ever write into a task titled exactly 'relay scratch'.
"""
import argparse
import asyncio
import json
import sys
import time
import uuid
from collections import Counter
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
if str(REPO) not in sys.path:
    sys.path.insert(0, str(REPO))

from gates.common import (EXIT_FAILED, EXIT_INTERRUPTED, EXIT_OK, EXIT_REFUSED, RESULTS_DIR,  # noqa: E402
                          GateFailed, GateRefused, is_scratch, iso_now, write_record)
from spark_session_relay.codex.ipc import (SNAPSHOT_VERSION, VERSIONS, CodexIPCClient, IPCError,  # noqa: E402
                               IPCErrorReply, IPCNotSent, is_busy_error)
from spark_session_relay.codex.transport import CodexTransport  # noqa: E402
from spark_session_relay.config import CODEX_REQUEST_TIMEOUT_S, CODEX_START_TURN_TIMEOUT_S, VERSION, Paths  # noqa: E402

GATE_TEXT = 'Spark Session Relay gate G1: reply with the single word OK.'
BUSY_SETUP_TEXT = ('Spark Session Relay gate G1 (busy setup): run the shell command `sleep 45` and wait for it '
                   'to finish, then reply with the single word DONE.')
BUSY_PROBE_TEXT = 'Spark Session Relay gate G1 (busy probe): reply with the single word OK2.'
WRONG_VERSION = 99
OWNER_METHOD = 'thread-owner-discovery'
TURN_METHOD = 'thread-follower-start-turn'
STATE_METHOD = 'thread-stream-state-changed'


class GateClient(CodexIPCClient):
    """CodexIPCClient plus what a gate needs: raw replies, a version override and a frame tap."""

    def __init__(self, socket_path, **kwargs):
        super().__init__(socket_path, **kwargs)
        self.version_override = {}     # method -> version sent instead of VERSIONS[method]
        self.raw = {}                  # requestId -> raw response frame
        self.methods = {}              # requestId -> method
        self.on_frame = None           # called (broadcast message, wire bytes) for every broadcast

    async def _write(self, conn, message):
        if message.get('type') == 'request':
            method = message.get('method')
            if method in self.version_override:
                message = {**message, 'version': self.version_override[method]}
            self.methods[message.get('requestId')] = method
        await super()._write(conn, message)

    async def _handle(self, conn, message):
        if message.get('type') == 'response':
            self.raw[message.get('requestId')] = message
        elif message.get('type') == 'broadcast' and self.on_frame is not None:
            self.on_frame(message, wire_size(message))
        await super()._handle(conn, message)

    def last_raw(self, method):
        """The raw reply to the most recent request for `method` (None if it got no reply)."""
        for rid in reversed(list(self.methods)):
            if self.methods[rid] == method:
                return self.raw.get(rid)
        return None

    async def owner_with_version(self, thread_id, version):
        """Owner discovery sent with an arbitrary method version (G1(a)); the override never sticks."""
        self.version_override[OWNER_METHOD] = version
        try:
            return await self.owner(thread_id)
        finally:
            self.version_override.pop(OWNER_METHOD, None)

    async def set_following(self, thread_id, owner, following):
        """Follow or unfollow a task on this connection and leave it so (snapshot() always unfollows)."""
        conn = await self._connected()
        await self._write(conn, self._following(conn, thread_id, owner, following))


# -- small helpers ------------------------------------------------------------------------

def wire_size(message) -> int:
    """Bytes of a frame as compact JSON (the Desktop's own encoding may differ slightly)."""
    return len(json.dumps(message, separators=(',', ':'), ensure_ascii=False).encode())


def status_type(value):
    """'idle', 'active', ... from a threadRuntimeStatus value ({'type': ...} or a bare string)."""
    if isinstance(value, dict):
        value = value.get('type')
    return value if isinstance(value, str) else None


def patch_path(patch) -> list:
    path = patch.get('path')
    if isinstance(path, list):
        return [str(p) for p in path]
    if isinstance(path, str):
        return [p for p in path.split('/') if p]
    return []


def runtime_status_in(change):
    """The threadRuntimeStatus type a stream change carries (snapshot or patch), else None."""
    if not isinstance(change, dict):
        return None
    if change.get('type') == 'snapshot':
        state = change.get('conversationState')
        return status_type(state.get('threadRuntimeStatus')) if isinstance(state, dict) else None
    found = None
    for patch in change.get('patches') or []:
        if not isinstance(patch, dict):
            continue
        parts = patch_path(patch)
        if parts[:1] != ['threadRuntimeStatus']:
            continue
        if len(parts) == 1:
            found = status_type(patch.get('value')) or found
        elif parts[1:] == ['type'] and isinstance(patch.get('value'), str):
            found = patch['value']
    return found


def shape(value, depth=4):
    """The structure of a value with every leaf replaced by its type name (no content)."""
    if isinstance(value, dict):
        return {k: shape(v, depth - 1) for k, v in list(value.items())[:30]} if depth > 0 else 'dict'
    if isinstance(value, list):
        if value and depth > 0:
            return [shape(value[0], depth - 1), f'len={len(value)}']
        return f'list len={len(value)}'
    return type(value).__name__


def line_type(obj) -> str:
    """'response_item:message', 'event_msg:task_complete', ... for one rollout line."""
    if not isinstance(obj, dict):
        return '?'
    payload = obj.get('payload')
    sub = payload.get('type') if isinstance(payload, dict) else None
    return f'{obj.get("type")}:{sub}' if sub else str(obj.get('type'))


def scan_rollout(path, text) -> dict:
    """Which rollout lines carry the gate's text, and the line types after the first one."""
    out = {'path': str(path) if path else None, 'exists': False, 'found': False,
           'text_lines': [], 'after': [], 'completed_after': False}
    if not path:
        return out
    try:
        f = open(path, 'rb')
    except OSError:
        return out
    out['exists'] = True
    with f:
        for raw in f:
            line = raw.decode('utf-8', 'replace')
            try:
                kind = line_type(json.loads(line))
            except ValueError:
                kind = '?'
            if text in line:
                out['text_lines'].append(kind)
            elif out['text_lines']:
                out['after'].append(kind)
    out['found'] = bool(out['text_lines'])
    out['completed_after'] = 'event_msg:task_complete' in out['after']
    out['after'] = out['after'][:60]
    return out


async def wait_for_text(path, text, timeout, step=0.5):
    started = time.monotonic()
    while True:
        scan = scan_rollout(path, text)
        if scan['found'] or time.monotonic() - started >= timeout:
            return scan, round(time.monotonic() - started, 2)
        await asyncio.sleep(step)


def read_installed(paths) -> dict:
    """The installed ChatGPT version from the file the relay's version guard reads."""
    try:
        value = json.loads(Path(paths.chatgpt_metadata).read_text())
        version = value.get('version') if isinstance(value, dict) else None
    except (OSError, ValueError) as error:
        return {'metadata_path': str(paths.chatgpt_metadata), 'version': None, 'error': str(error)}
    return {'metadata_path': str(paths.chatgpt_metadata), 'version': version}


def task_row(paths, thread_id):
    """Read-only row from ~/.codex/state_5.sqlite: title, source, sandbox class, approval."""
    row = CodexTransport(paths, client=CodexIPCClient(paths.codex_ipc_socket)).task_row(thread_id)
    if row is None:
        return None
    return {k: row[k] for k in ('title', 'source', 'sandbox', 'approval', 'archived', 'rollout_path')}


def describe_state(state) -> dict:
    return {'title': state.get('title'), 'runtime_status': state.get('threadRuntimeStatus'),
            'rollout_path': state.get('rolloutPath'), 'cwd': state.get('cwd'), 'state_keys': sorted(state)}


# -- shared steps ---------------------------------------------------------------------------

async def connect(client):
    await client.start()
    if not client.connected:
        raise GateFailed('Codex Desktop is not reachable: is the ChatGPT app running?')


async def resolve_thread(client, thread_id, wait=2.0):
    """--thread, else the one task the Codex window announces as on screen when we connect."""
    if thread_id:
        return thread_id
    deadline = time.monotonic() + wait
    while not client.on_screen() and time.monotonic() < deadline:
        await asyncio.sleep(0.05)
    shown = sorted(client.on_screen())
    if len(shown) != 1:
        raise GateFailed(f'pass --thread ID, or put the scratch task on screen in the Codex window '
                         f'(tasks on screen now: {len(shown)})')
    return shown[0]


async def held_state(client, thread_id):
    """(owner client id, snapshot) of a task the Codex window holds; GateFailed otherwise."""
    owner = await client.owner(thread_id)
    if owner is None:
        raise GateFailed('the Codex window does not hold this task (no-client-found): open it in Codex')
    return owner, await client.snapshot(thread_id, owner)


async def scratch_task(client, paths, args, record):
    """Connect, find the task, and refuse unless it is a held task titled exactly 'relay scratch'."""
    if not args.scratch_ok:
        raise GateRefused('add --i-opened-a-scratch-task: this command writes a turn into the task')
    await connect(client)
    thread_id = await resolve_thread(client, args.thread)
    record['thread_id'] = thread_id
    record['task_row'] = task_row(paths, thread_id)
    owner, state = await held_state(client, thread_id)
    record['task'] = describe_state(state)
    if not is_scratch(state.get('title')):
        raise GateRefused(f"the title {state.get('title')!r} is not exactly 'relay scratch'; the gates only "
                          "write into a task or session titled 'relay scratch'")
    return thread_id, owner, state


def turn_text(text) -> str:
    """The gate's text plus a fresh run tag, so the rollout scan finds this run's turn and no earlier one."""
    return f'{text} (gate run {uuid.uuid4().hex[:8]})'


async def send_turn(client, thread_id, owner, text, timeout) -> dict:
    """One start-turn with the gate's own text; records the raw reply and the latency."""
    out = {'text': turn_text(text)}
    started = time.monotonic()
    try:
        out['parsed'] = await client.start_turn(thread_id, owner, out['text'], timeout=timeout)
        out['outcome'] = 'success'
    except IPCErrorReply as error:
        out['outcome'], out['error'] = 'error-reply', error.error
        out['busy_classifier'] = is_busy_error(error.error)
    except IPCNotSent as error:
        out['outcome'], out['error'] = 'not-sent', str(error)
    except IPCError as error:
        out['outcome'], out['error'] = 'no-reply', str(error)
    out['latency_s'] = round(time.monotonic() - started, 3)
    out['raw_reply'] = client.last_raw(TURN_METHOD)
    return out


async def snapshot_status(client, thread_id, owner):
    try:
        state = await client.snapshot(thread_id, owner)
    except IPCError as error:
        return None, str(error)
    return state.get('threadRuntimeStatus'), None


async def wait_status(client, thread_id, owner, want_idle, timeout, step):
    """Poll snapshots until the task is idle (want_idle) or not idle; (seconds or None, last status)."""
    started, last = time.monotonic(), None
    while True:
        last, _ = await snapshot_status(client, thread_id, owner)
        kind = status_type(last)
        if kind is not None and (kind == 'idle') == want_idle:
            return round(time.monotonic() - started, 2), last
        if time.monotonic() - started >= timeout:
            return None, last
        await asyncio.sleep(step)


def returned_at(status, rollout) -> str:
    if status is None:
        return 'unknown (no snapshot)'
    if status != 'idle':
        return 'turn start'
    return 'turn completion' if rollout.get('completed_after') else 'unclear'


# -- subcommands -------------------------------------------------------------------------------

async def cmd_versions(client, paths, args, record):
    record['installed'] = read_installed(paths)
    record['expected_versions'] = dict(VERSIONS)
    record['snapshot_version'] = SNAPSHOT_VERSION
    await connect(client)
    thread_id = await resolve_thread(client, args.thread)
    record['thread_id'] = thread_id
    owner = await client.owner(thread_id)
    record['correct_version'] = {'sent_version': VERSIONS[OWNER_METHOD], 'held': owner is not None,
                                 'raw_reply': client.last_raw(OWNER_METHOD)}
    try:
        wrong = {'result': 'accepted' if await client.owner_with_version(thread_id, WRONG_VERSION)
                 else 'no-client-found'}
    except IPCErrorReply:
        wrong = {'result': 'error-reply'}
    except IPCError as error:
        wrong = {'result': 'no-reply', 'error': str(error)}
    raw = client.last_raw(OWNER_METHOD)
    wrong.update(sent_version=WRONG_VERSION, raw_reply=raw,
                 error_text=raw.get('error') if isinstance(raw, dict) else None)
    record['wrong_version'] = wrong
    held = owner is not None
    if not held:
        record['verdict'] = ('INCONCLUSIVE: the task is not held, so "no-client-found" says nothing about '
                             'versions. Open the task in Codex and run versions again.')
    elif wrong['result'] == 'no-client-found':
        record['verdict'] = ('A wrong version looks exactly like "task not held" (error text '
                             f'{wrong["error_text"]!r}). Version drift is caught by the version guard, '
                             'not by the error text.')
    elif wrong['result'] == 'error-reply':
        record['verdict'] = (f'A wrong version gives its own error {wrong["error_text"]!r}: classify it as '
                             '"protocol mismatch" in spark_session_relay/codex (Task 12 Step 6).')
    elif wrong['result'] == 'accepted':
        record['verdict'] = 'UNEXPECTED: the Desktop accepted a wrong method version.'
    else:
        record['verdict'] = f'No reply to the wrong-version request: {wrong.get("error")}'
    record['summary'] = [
        f'Installed ChatGPT: {record["installed"]["version"]}  (Spark Session Relay expects method versions {VERSIONS})',
        f'Task {thread_id}: correct version -> {"held" if held else "not held"}',
        f'Wrong version {WRONG_VERSION} -> {wrong["result"]}; exact error text: {wrong["error_text"]!r}']


async def cmd_probe(client, paths, args, record):
    await connect(client)
    thread_id = await resolve_thread(client, args.thread)
    record['thread_id'] = thread_id
    record['on_screen'] = thread_id in client.on_screen()
    record['task_row'] = task_row(paths, thread_id)
    owner = await client.owner(thread_id)
    record['held'] = owner is not None
    if owner is None:
        raise GateFailed('the Codex window does not hold this task (no-client-found): open it in Codex')
    state = await client.snapshot(thread_id, owner)
    record['owner_client'] = owner
    record['task'] = describe_state(state)
    record['scratch_title'] = is_scratch(state.get('title'))
    row = record['task_row'] or {}
    record['verdict'] = 'held' + ('' if record['scratch_title'] else ' (title is not "relay scratch")')
    record['summary'] = [
        f'Task {thread_id}: "{state.get("title")}"  held: yes  '
        f'on screen: {"yes" if record["on_screen"] else "no"}',
        f'Runtime status: {state.get("threadRuntimeStatus")}  sandbox: {row.get("sandbox", "?")}  '
        f'source: {row.get("source", "?")}',
        f'rolloutPath: {state.get("rolloutPath")}']


async def cmd_start_turn(client, paths, args, record):
    thread_id, owner, state = await scratch_task(client, paths, args, record)
    if status_type(state.get('threadRuntimeStatus')) != 'idle':
        raise GateRefused('the scratch task is not idle; wait until its turn finishes, then run start-turn again')
    rollout = state.get('rolloutPath')
    result = await send_turn(client, thread_id, owner, GATE_TEXT, args.timeout)
    record['turn'] = result
    after = time.monotonic()
    status, error = await snapshot_status(client, thread_id, owner)
    result['status_right_after'] = status
    result['snapshot_after_s'] = round(time.monotonic() - after, 3)
    if error:
        result['snapshot_error'] = error
    at_snapshot = scan_rollout(rollout, result['text'])
    result['returned_at'] = (returned_at(status_type(status), at_snapshot)
                             if result['outcome'] == 'success' else None)
    result['rollout'], result['rollout_wait_s'] = await wait_for_text(rollout, result['text'], args.rollout_wait)
    result['turn_finished_after_s'], result['final_status'] = await wait_status(
        client, thread_id, owner, True, args.finish_wait, args.poll)
    result['rollout_final'] = scan_rollout(rollout, result['text'])
    record['verdict'] = start_turn_verdict(result)
    record['summary'] = [
        f'Task "{state.get("title")}": start-turn -> {result["outcome"]} in {result["latency_s"]} s'
        + (f' (error {result.get("error")!r})' if result.get('error') else ''),
        f'Raw reply: {json.dumps(result["raw_reply"], ensure_ascii=False)[:300]}',
        f'Status right after the reply: {status}  -> reply came at: {result["returned_at"]}',
        f'Gate message in the rollout file: {"yes" if result["rollout"]["found"] else "NO"} '
        f'(line types {result["rollout"]["text_lines"]})',
        'Look at the Codex window: the turn should show there and use the task\'s own model and settings.']


def start_turn_verdict(result) -> str:
    outcome, found = result['outcome'], result['rollout']['found']
    if outcome == 'error-reply':
        return (f'FAIL: start-turn was rejected ({result["error"]!r}). Stop: the Codex direction needs a '
                'redesign.')
    if outcome == 'not-sent':
        return f'NOT RUN: nothing was sent ({result["error"]}).'
    if outcome == 'no-reply':
        if found:
            return ('FALLBACK: the turn started but no reply came within the timeout. The relay reports a '
                    'timeout after the write as "uncertain" (sent, not confirmed).')
        return "FAIL: no reply and the gate's message is not in the rollout file; re-run probe and start-turn."
    if not found:
        return ("CHECK: start-turn succeeded but the gate's message is not in the rollout file. Look at the "
                'Codex window: if the turn is not there, stop, because a success reply would not mean delivered.')
    if result['returned_at'] == 'turn start':
        return 'PASS: start-turn is accepted and replies at turn START (deliver -> delivered).'
    if result['returned_at'] == 'turn completion':
        return ('PASS (late reply): start-turn replies only at turn COMPLETION. A turn longer than '
                f'{CODEX_START_TURN_TIMEOUT_S:g} s is then reported "uncertain" (sent, not confirmed).')
    return 'PASS (timing unclear): the turn finished before the snapshot; compare latency_s with the turn.'


async def cmd_busy_turn(client, paths, args, record):
    thread_id, owner, state = await scratch_task(client, paths, args, record)
    rollout = state.get('rolloutPath')
    if args.make_busy and status_type(state.get('threadRuntimeStatus')) == 'idle':
        setup = await send_turn(client, thread_id, owner, BUSY_SETUP_TEXT, args.timeout)
        record['setup_turn'] = setup
        if setup['outcome'] != 'success':
            raise GateFailed(f'the busy-setup turn was not accepted ({setup["outcome"]}: {setup.get("error")})')
        record['busy_after_s'], _ = await wait_status(client, thread_id, owner, False, args.busy_wait, 0.5)
    status, error = await snapshot_status(client, thread_id, owner)
    record['status_before_probe'] = status
    if status_type(status) in (None, 'idle'):
        raise GateRefused('the scratch task is not mid-turn, so this would start a normal turn instead of '
                          'testing the busy case. Re-run with --make-busy, or type "run sleep 60" into the '
                          'scratch task and re-run within the minute.' + (f' ({error})' if error else ''))
    result = await send_turn(client, thread_id, owner, BUSY_PROBE_TEXT, args.timeout)
    record['probe'] = result
    result['rollout'], result['rollout_wait_s'] = await wait_for_text(
        rollout, result['text'], args.rollout_wait if result['outcome'] != 'error-reply' else 0)
    record['verdict'] = busy_verdict(result)
    record['summary'] = [
        f'Task "{state.get("title")}" status before the probe: {status}',
        f'start-turn while busy -> {result["outcome"]}'
        + (f'; exact error text: {result.get("error")!r}' if result.get('error') else ''),
        f'Raw reply: {json.dumps(result["raw_reply"], ensure_ascii=False)[:300]}',
        f'Probe message in the rollout file: {"yes" if result["rollout"]["found"] else "no"}']


def busy_verdict(result) -> str:
    outcome, error = result['outcome'], result.get('error')
    if outcome == 'error-reply' and result.get('busy_classifier'):
        return f'PASS: the busy error {error!r} is classified as busy, so the relay re-queues the message.'
    if outcome == 'error-reply':
        return (f'ACTION: the busy error {error!r} does NOT match BUSY_ERROR_HINTS; pin it in '
                'spark_session_relay/codex/ipc.py and the fake (Task 12 Step 6).')
    if outcome == 'success':
        return ('ACCEPTED WHILE BUSY: Codex took a second turn while one was running (see the rollout: '
                'queued or steered). The relay\'s idle check before every write is what protects the user\'s turns.')
    return f'NO ANSWER while busy ({outcome}: {error}); the relay treats this as uncertain.'


class FollowStats:
    """Counts stream frames per interval and the runtime status transitions they show."""

    def __init__(self, thread_id, clock=time.monotonic):
        self.thread_id, self.clock = thread_id, clock
        self.t0 = clock()
        self.intervals, self.events = [], []
        self.stream_status, self.poll_status, self.screen = [], [], []
        self.change_types, self.patch_heads = Counter(), Counter()
        self.samples = []
        self.total_frames = self.total_bytes = self.max_frame = 0
        self._reset()

    def _reset(self):
        self.frames, self.bytes, self.by_kind = 0, 0, Counter()

    def elapsed(self):
        return round(self.clock() - self.t0, 2)

    def frame(self, message, size):
        params = message.get('params') if isinstance(message.get('params'), dict) else {}
        mine = params.get('conversationId') == self.thread_id
        self.frames += 1
        self.bytes += size
        self.total_frames += 1
        self.total_bytes += size
        self.max_frame = max(self.max_frame, size)
        change = params.get('change') if isinstance(params.get('change'), dict) else {}
        kind = f'{message.get("method")}:{change.get("type", "-")}' + ('' if mine else ' (other task)')
        self.by_kind[kind] += 1
        if not mine or message.get('method') != STATE_METHOD:
            return
        self.change_types[str(change.get('type'))] += 1
        for patch in change.get('patches') or []:
            if isinstance(patch, dict):
                self.patch_heads[(patch_path(patch) or ['?'])[0]] += 1
        if change.get('type') != 'snapshot' and len(self.samples) < 3:
            self.samples.append(shape(change))
        status = runtime_status_in(change)
        if status and (not self.stream_status or self.stream_status[-1]['status'] != status):
            self.stream_status.append({'t_s': self.elapsed(), 'status': status})

    def polled(self, status):
        kind = status_type(status) or 'unknown'
        if not self.poll_status or self.poll_status[-1]['status'] != kind:
            self.poll_status.append({'t_s': self.elapsed(), 'status': kind})

    def on_screen(self, thread_id, on):
        if thread_id == self.thread_id:
            self.screen.append({'t_s': self.elapsed(), 'on_screen': on})

    def close_interval(self, held, on_screen):
        row = {'t_end_s': self.elapsed(), 'frames': self.frames, 'bytes': self.bytes,
               'by_kind': dict(self.by_kind), 'held': held, 'on_screen': on_screen}
        self.intervals.append(row)
        self._reset()
        return row


async def owner_or_none(client, thread_id):
    try:
        return await client.owner(thread_id)
    except IPCError:
        return None


async def cmd_follow(client, paths, args, record):
    await connect(client)
    thread_id = await resolve_thread(client, args.thread)
    record['thread_id'] = thread_id
    record['task_row'] = task_row(paths, thread_id)
    owner, state = await held_state(client, thread_id)
    record['task'] = describe_state(state)
    record['on_screen_at_start'] = thread_id in client.on_screen()
    record['minutes'] = args.minutes
    stats = FollowStats(thread_id)
    client.on_frame = stats.frame
    client.on_screen_cb = stats.on_screen
    poller = GateClient(paths.codex_ipc_socket) if args.poll_seconds > 0 else None
    if poller is not None:
        poller.request_timeout = client.request_timeout
    await client.set_following(thread_id, owner, True)
    followed_as = client.client_id
    step = min(0.5, args.tick_seconds / 4, args.poll_seconds / 2 if poller else 0.5)
    end = stats.t0 + args.minutes * 60
    next_tick, next_poll = stats.t0 + args.tick_seconds, stats.t0
    interrupted, final_owner = False, None
    try:
        while time.monotonic() < end:
            now = time.monotonic()
            if poller is not None and now >= next_poll:
                current = await owner_or_none(poller, thread_id)
                stats.polled((await snapshot_status(poller, thread_id, current))[0] if current else 'not held')
                next_poll = now + args.poll_seconds
            if now >= next_tick:
                held = await owner_or_none(client, thread_id)
                if held and client.client_id != followed_as:
                    await client.set_following(thread_id, held, True)
                    followed_as = client.client_id
                    stats.events.append({'t_s': stats.elapsed(), 'event': 'reconnected; follow re-sent'})
                row = stats.close_interval(held is not None, thread_id in client.on_screen())
                print_interval(args.out, row, stats)
                next_tick += args.tick_seconds
            await asyncio.sleep(step)
    except asyncio.CancelledError:
        interrupted = True
        asyncio.current_task().uncancel()
    finally:
        if stats.frames or not stats.intervals:
            held = await owner_or_none(client, thread_id)
            row = stats.close_interval(held is not None, thread_id in client.on_screen())
            print_interval(args.out, row, stats)
        final_owner = await owner_or_none(client, thread_id)
        if final_owner and client.connected:
            try:
                await client.set_following(thread_id, final_owner, False)
            except IPCError:
                pass
        if poller is not None:
            await poller.stop()
        record.update(
            interrupted=interrupted, held_at_end=final_owner is not None, intervals=stats.intervals,
            totals={'frames': stats.total_frames, 'bytes': stats.total_bytes, 'max_frame_bytes': stats.max_frame},
            change_types=dict(stats.change_types), patch_heads=dict(stats.patch_heads),
            change_samples=stats.samples, status_transitions_stream=stats.stream_status,
            status_transitions_poll=stats.poll_status, on_screen_changes=stats.screen, events=stats.events)
    minutes = max(stats.elapsed() / 60, 1e-9)
    record['verdict'] = (f'{"HELD" if final_owner else "NOT HELD"} at the end; '
                         f'{stats.total_frames / minutes:.1f} frames/min, '
                         f'{stats.total_bytes / minutes / 1024:.1f} KiB/min; stream showed '
                         f'{len(stats.stream_status)} status changes, polling {len(stats.poll_status)}.')
    record['summary'] = [
        f'Followed "{state.get("title")}" for {stats.elapsed():.0f} s'
        + (' (stopped early with Ctrl+C)' if interrupted else ''),
        f'Frames: {stats.total_frames}  bytes: {stats.total_bytes}  largest: {stats.max_frame}',
        f'Status seen in the stream: {[s["status"] for s in stats.stream_status]}',
        f'Status seen by polling:   {[s["status"] for s in stats.poll_status]}',
        f'On-screen changes: {[s["on_screen"] for s in stats.screen]}',
        f'Owner discovery at the end: {"still held" if final_owner else "NOT held"}']


def print_interval(out, row, stats):
    status = stats.stream_status[-1]['status'] if stats.stream_status else '?'
    out(f'  {row["t_end_s"]:7.1f} s  frames {row["frames"]:4d}  bytes {row["bytes"]:8d}  '
        f'held {"yes" if row["held"] else "NO"}  on screen {"yes" if row["on_screen"] else "no"}  status {status}')


COMMANDS = {'versions': cmd_versions, 'probe': cmd_probe, 'start-turn': cmd_start_turn,
            'busy-turn': cmd_busy_turn, 'follow': cmd_follow}


def build_parser():
    common = argparse.ArgumentParser(add_help=False)
    common.add_argument('--thread', help='Codex task id (default: the task on screen in the Codex window)')
    common.add_argument('--results-dir', type=Path, default=RESULTS_DIR)
    common.add_argument('--request-timeout', type=float, default=CODEX_REQUEST_TIMEOUT_S)
    turn = argparse.ArgumentParser(add_help=False)
    turn.add_argument('--i-opened-a-scratch-task', dest='scratch_ok', action='store_true',
                      help='required: confirms the task is a scratch task the user opened for this gate')
    turn.add_argument('--timeout', type=float, default=CODEX_START_TURN_TIMEOUT_S, help='start-turn reply timeout')
    turn.add_argument('--rollout-wait', type=float, default=60.0, help='wait for the text in the rollout file')
    turn.add_argument('--finish-wait', type=float, default=180.0, help='wait for the turn to finish')
    turn.add_argument('--busy-wait', type=float, default=20.0)
    turn.add_argument('--poll', type=float, default=2.0)
    parser = argparse.ArgumentParser(prog='g1_codex_probe.py', description=__doc__.split('\n')[0])
    sub = parser.add_subparsers(dest='cmd', required=True)
    sub.add_parser('versions', parents=[common], help='read-only: versions and a wrong-version owner discovery')
    sub.add_parser('probe', parents=[common], help='read-only: owner discovery + one snapshot')
    sub.add_parser('start-turn', parents=[common, turn], help='ONE tiny turn into the scratch task')
    busy = sub.add_parser('busy-turn', parents=[common, turn], help='start-turn while the scratch task is busy')
    busy.add_argument('--make-busy', action='store_true', help='first start a `sleep 45` turn to make it busy')
    follow = sub.add_parser('follow', parents=[common], help='hold a follower subscription open')
    follow.add_argument('--minutes', type=float, default=10.0)
    follow.add_argument('--tick-seconds', type=float, default=60.0)
    follow.add_argument('--poll-seconds', type=float, default=15.0, help='0 turns snapshot polling off')
    return parser


async def amain(argv=None, *, paths=None, out=print) -> int:
    args = build_parser().parse_args(argv)
    args.out = out
    paths = paths or Paths.default()
    record = {'gate': 'G1', 'subcommand': args.cmd, 'spark-session-relay_version': VERSION, 'started_at': iso_now()}
    client = GateClient(paths.codex_ipc_socket)
    client.request_timeout = args.request_timeout
    code = EXIT_OK
    try:
        await COMMANDS[args.cmd](client, paths, args, record)
    except GateRefused as error:
        code, record['refused'] = EXIT_REFUSED, str(error)
    except GateFailed as error:
        code, record['error'] = EXIT_FAILED, str(error)
    except IPCError as error:
        code, record['error'] = EXIT_FAILED, f'Codex IPC: {error}'
    except asyncio.CancelledError:
        code, record['interrupted'] = EXIT_INTERRUPTED, True
        asyncio.current_task().uncancel()
    finally:
        await client.stop()
    record['finished_at'] = iso_now()
    path = write_record(args.results_dir, f'g1-{args.cmd}', record)
    for line in record.get('summary', []):
        out(line)
    if 'refused' in record:
        out(f'REFUSED: {record["refused"]}')
    if 'error' in record:
        out(f'ERROR: {record["error"]}')
    if 'verdict' in record:
        out(f'VERDICT: {record["verdict"]}')
    out(f'Saved: {path}')
    return code


def main(argv=None) -> int:
    return asyncio.run(amain(argv))


if __name__ == '__main__':
    sys.exit(main())
