"""Best-effort, read-only Codex observations. No message bodies leave SQLite."""
import asyncio
from contextlib import closing
import json
import sqlite3

from spark_agent_relay.model import CODEX_QUEUE_ACCEPTED, MsgState, Side
from spark_agent_relay.store import atomic_json_write

WAIT_INPUT_S = 60
QUEUE_WARN_S = 600
CODEX_WAKE_DELAY_S = 12
TURN_STATES = {'completed', 'interrupted', 'failed', 'inProgress', 'in_progress', 'running'}


def observe(home, thread, submissions):
    """Match every user item, including additional items in a running turn."""
    ids = set(submissions)
    if not ids:
        return {}
    observations = {}
    try:
        uri = (home / 'thread_history_1.sqlite').as_uri() + '?mode=ro'
        with closing(sqlite3.connect(uri, uri=True, timeout=0.2)) as db:
            rows = db.execute("""
                SELECT json_extract(i.item_json, '$.clientId'), t.status
                FROM thread_items i JOIN thread_turns t
                  ON t.thread_id = i.thread_id AND t.turn_id = i.turn_id
                WHERE i.thread_id = ? AND i.item_type = 'userMessage'
                ORDER BY i.rollout_ordinal DESC LIMIT 512""", (thread,))
            for client, state in rows:
                if client in ids:
                    observations.setdefault(client, state if state in TURN_STATES else 'observed')
    except (sqlite3.Error, OSError, ValueError):
        pass
    # Missing history alone is never evidence of a stall.
    if ids - observations.keys():
        try:
            uri = (home / 'queue_1.sqlite').as_uri() + '?mode=ro'
            with closing(sqlite3.connect(uri, uri=True, timeout=0.2)) as db:
                rows = db.execute("SELECT id FROM queued_items WHERE thread_id = ?", (thread,))
                queued = {row[0] for row in rows}
                for client, queue_id in submissions.items():
                    if queue_id in queued:
                        observations.setdefault(client, 'queued')
        except (sqlite3.Error, OSError, ValueError):
            pass
    return observations


class Monitor:
    def __init__(self, paths, store, clock, notify):
        self.paths, self.store, self.clock, self.notify = paths, store, clock, notify
        self.alerts = {}
        self.file = paths.state_dir / 'alerts.json'
        try:
            saved = json.loads(self.file.read_text())
            self.seen = {k for k in saved if isinstance(k, str)} if isinstance(saved, list) else set()
        except (OSError, ValueError):
            self.seen = set()

    def _ids(self, messages):
        return {m.uuid: self.store.target_for(m).get('queue_id') for m in messages}

    async def details(self, pair, msg):
        if msg is None:
            return {}
        info = {'seq': msg.seq, 'recipient': msg.recipient.value, 'state': msg.state.value}
        if msg.recipient is Side.ANTIGRAVITY and msg.state is not MsgState.QUEUED:
            if msg.state is MsgState.DISPATCHED:
                info.update(handoff='antigravity_notified', waiting=msg.detail, seconds=max(0, int(self.clock() - msg.state_at)))
            elif msg.state is MsgState.DELIVERED:
                info.update(handoff='antigravity_collected')
        elif msg.detail == CODEX_QUEUE_ACCEPTED:
            observed = await asyncio.to_thread(observe, self.paths.codex_home, pair.codex.id, self._ids([msg]))
            info.update(handoff='native_queue', turn=observed.get(msg.uuid, 'unknown'))
        elif msg.state is MsgState.QUEUED:
            info.update(waiting=msg.detail, seconds=max(0, int(self.clock() - msg.state_at)))
        elif msg.state is MsgState.DELIVERED:
            info['handoff'] = 'claude_inbox' if msg.recipient is Side.CLAUDE else (
                'manual' if msg.detail == 'collected by Codex' else 'desktop')
        if msg.about_id and msg.kind == 'message':
            parent = self.store.messages.get(msg.about_id)
            if parent and parent.pair_id == pair.id:
                info['in_reply_to'] = parent.seq
        replies = [m for m in self.store.messages_for(pair.id) if m.kind == 'message' and m.about_id == msg.id]
        info['replies'] = [{'seq': m.seq, 'state': m.state.value} for m in replies]
        return info

    def claim(self, key):
        """Persist before notifying or waking so a restart cannot repeat the action."""
        if key in self.seen:
            return False
        atomic_json_write(self.file, sorted(self.seen | {key}))
        self.seen.add(key)
        return True

    async def check(self, pair):
        """Return a confirmed, still-queued Codex handoff for the service to check."""
        seq = pair.seq
        messages = [m for m in self.store.messages_for(pair.id) if m.kind == 'message']
        # A crossed reply can leave the latest run before Desktop reads it.
        candidates = [m for m in messages if m.detail == CODEX_QUEUE_ACCEPTED]
        observed = {}
        if candidates:
            observed = await asyncio.to_thread(observe, self.paths.codex_home, pair.codex.id,
                                               self._ids(candidates))
        if pair.state != 'active' or pair.seq != seq:
            self.alerts.pop(pair.id, None)
            return
        self.alerts.pop(pair.id, None)
        queued = [m for m in candidates if observed.get(m.uuid) == 'queued']
        # A later response can finish earlier work, but even after a response in
        # the other direction a blocked relay write still needs attention.
        unanswered = {m.id for m in self.store.outstanding(pair)}
        pending = []
        latest_run = True
        for msg in reversed(messages):
            if msg.sender != messages[-1].sender:
                latest_run = False
            if (latest_run or msg.id in unanswered or observed.get(msg.uuid) == 'queued'
                    or msg.state in (MsgState.QUEUED, MsgState.HELD)
                    or (msg.recipient is Side.ANTIGRAVITY and msg.state in (MsgState.DISPATCHED, MsgState.UNCERTAIN))):
                pending.append(msg)
        for msg in reversed(pending):
            age = self.clock() - msg.state_at
            state = observed.get(msg.uuid)
            if msg.state is MsgState.QUEUED and msg.detail == 'waiting' and age >= WAIT_INPUT_S:
                label = 'Claude is waiting. Check the session for a prompt.'
            elif (msg.state in (MsgState.DISPATCHED, MsgState.UNCERTAIN)
                  and msg.recipient is Side.ANTIGRAVITY and age >= WAIT_INPUT_S):
                label = (f'Antigravity has not collected {pair.short_id}#{msg.seq}. Check for a prompt '
                         f'or ask that session to run ~/.local/bin/spark-agent-relay receive --ref {pair.short_id}#{msg.seq}')
            elif (msg.state is MsgState.QUEUED and age >= QUEUE_WARN_S
                  and (msg.detail == 'closed' or (msg.detail == 'busy' and msg.recipient is Side.ANTIGRAVITY))):
                label = (f'{msg.recipient.label} is still {msg.detail} for {pair.short_id}#{msg.seq}. '
                         'Check the session and its connection.')
            elif msg.state is MsgState.HELD:
                label = 'Claude inbox approval pending. Check the Claude session. Do not resend.'
            elif state in ('failed', 'interrupted'):
                label = f'Codex turn {state}. Check for partial work before continuing.'
            elif state == 'queued' and age >= QUEUE_WARN_S:
                label = (f'{pair.short_id}#{msg.seq} is still in the Codex queue. '
                         'Open the receiving task and check for a busy turn. Do not resend.')
            elif (msg.id in unanswered and msg.state is MsgState.DELIVERED and age >= QUEUE_WARN_S
                  and state not in ('running', 'inProgress', 'in_progress')):
                label = (f'No linked answer to {pair.short_id}#{msg.seq} from {msg.recipient.label} '
                         'after 10 minutes. Check progress before resending.')
            else:
                continue
            self.alerts.setdefault(pair.id, label)
            key = f'{msg.id}/{state or msg.detail}'
            if msg.recipient is Side.ANTIGRAVITY:
                key += f'/{msg.state_at}'
            if self.claim(key):
                self.notify(f'Spark Agent Relay · pair {pair.short_id}', label)

        if queued:
            first = queued[0]
            if (first.state is MsgState.DELIVERED and CODEX_WAKE_DELAY_S <= self.clock() - first.state_at
                    and f'{first.id}/wake' not in self.seen):
                return first
        return None
