"""Delivery queues, relay notices and restart recovery.

One worker task per (pair, recipient side) delivers that direction's messages and
notices strictly in seq order, so the two directions never wait for each other. The
queues are held in memory only. Before each write the worker asks the recipient's
transport whether it is idle: BUSY or CLOSED keeps the message waiting; IDLE writes,
and so does UNKNOWN (fail-open: a status the relay cannot read never holds a message).

Every state change is journaled by the Store first. A message whose write may have
happened is never written again: only a transport's FAILED(requeue=True) puts it back
in its queue. A journal write that fails (disk full) never stops a worker: the same
step is retried with backoff. A message's text lives in memory only, so after a
restart nothing that was waiting is sent; recover() tells each sender instead.
"""
import asyncio
import bisect
import hashlib
import logging
import uuid
from weakref import WeakValueDictionary
from typing import Callable, Optional

from spark_session_relay import envelope, rules
from spark_session_relay.config import CLAUDE_POLL_S, CODEX_POLL_MAX_S, CODEX_POLL_MIN_S, READINESS_TIMEOUT_S
from spark_session_relay.model import NOT_DELIVERED_STATES, Delivery, Message, MsgState, Readiness, Side
from spark_session_relay.store import Store
from spark_session_relay.transports import Transport, target_hook

log = logging.getLogger(__name__)

WAITING = frozenset({MsgState.ACCEPTED, MsgState.QUEUED})                     # not written yet
NOT_SENT = WAITING | {MsgState.DISPATCHING}                                    # has_queued()
WRITTEN = frozenset({MsgState.DELIVERED, MsgState.HELD, MsgState.UNCERTAIN})   # what a write can leave
FIRST_STATES = NOT_DELIVERED_STATES | WRITTEN | {MsgState.QUEUED, MsgState.DISPATCHED}              # wait_first()
LATE_RECEIPT = frozenset({MsgState.DELIVERED, MsgState.HELD})                  # a late Claude receipt may move these
WRITE_WHEN = frozenset({Readiness.IDLE, Readiness.UNKNOWN, Readiness.NATIVE_QUEUE})                    # legacy fail-open; native queue manages its own wait
QUEUE_POLL = {Side.ANTIGRAVITY: (2, 15), Side.CLAUDE: (CLAUDE_POLL_S, CLAUDE_POLL_S),                     # (first, longest) delay
              Side.CODEX: (CODEX_POLL_MIN_S, CODEX_POLL_MAX_S)}
RETRY_FIRST_S, RETRY_MAX_S = 5.0, 300.0                                        # a failed journal write is retried

PAIR_ENDED = 'the pair ended before it was delivered'
PAUSED = 'Spark Session Relay is paused'
DEFERRED = 'collection deferred during pause'
COLLECTING = 'waiting for the Codex recipient to confirm collection'
COLLECTED = 'collected by Codex'
SEND_ERROR = 'relay error while sending; the write may have happened'
RESTARTED = 'Spark Session Relay restarted before delivering it'
RESTARTED_MID_WRITE = 'Spark Session Relay restarted while sending it'
HELD_DETAIL = "Claude's inbox is holding it for approval"


def _backoff(first: float, longest: float):
    delay = first
    while True:
        yield delay
        delay = min(delay * 2, longest)


class Dispatcher:
    """Moves accepted messages and notices to their recipients and journals what happened."""

    def __init__(self, store: Store, transports: dict[Side, Transport], sleep=asyncio.sleep,
                 notify: Optional[Callable[[], None]] = None, paused: Optional[Callable[[], bool]] = None):
        self.store = store
        self.transports = transports
        self._sleep = sleep
        self._notify = notify                   # called after every change (board refresh)
        self._paused = paused                   # the user's off switch: while it says True, nothing is written
        self.readiness_timeout = READINESS_TIMEOUT_S   # a longer readiness check counts as UNKNOWN
        self.on_first_failed: Optional[Callable[[Message], None]] = None   # set by the service
        self._queues: dict[tuple, list] = {}    # (pair_id, side) -> sorted [(seq, msg_id)]
        self._gates = WeakValueDictionary()  # (app, endpoint) shared by both incoming links
        self._workers: dict[tuple, asyncio.Task] = {}
        self._writing: set[str] = set()         # msg ids from DISPATCHING until their outcome is journaled
        self._waiters: dict[str, set] = {}      # msg_id -> futures of wait_first() callers
        self._paused_reads = set()  # references whose notification reached an agent during a pause
        self._reminders = {}  # message id -> generation of the requested reread wake
        self._stopped = False
        for transport in transports.values():
            transport.on_receipt = self.on_receipt

    # ---- lifecycle -------------------------------------------------------------------------------
    async def stop(self) -> None:
        """Cancel every worker. A write cut short stays DISPATCHING for the next start's recover()."""
        self._stopped = True
        workers = list(self._workers.values())
        for task in workers:
            task.cancel()
        await asyncio.gather(*workers, return_exceptions=True)
        self._workers.clear()
        self._queues.clear()
        for msg_id in list(self._waiters):
            self._resolve(msg_id, self.store.messages[msg_id].state)

    def recover(self) -> None:
        """After a restart: the text of anything not yet written is gone, so nothing is sent again.
        A message never written is not delivered (RESTARTED); one cut off mid-write is uncertain. Either way
        its sender gets one 'restart' notice, or, for a starter's lone first message, on_first_failed ends
        the pair. Unwritten notices can be reconstructed from metadata. seq numbers are never reused (the Store keeps them)."""
        for pair_id in list(self.store.pairs):
            pair = self.store.pairs[pair_id]
            if pair.state == 'active' and pair.requires_seq and not pair.seq:
                # A crash between link creation and the first accepted message
                # must not leave a slot occupied with no possible reference.
                self.store.end_pair(pair_id, 'relay', 'interrupted before the first message')
                continue
            for msg in self.store.messages_for(pair_id):
                if msg.state is MsgState.HELD and msg.recipient is Side.CLAUDE:
                    restore = getattr(self.transports[Side.CLAUDE], 'restore_receipt', None)
                    if restore:
                        host = self.store.pairs[pair_id].claude.id
                        try:
                            restored = restore(host, msg, self.store.target_for(msg))
                        except (OSError, ValueError):
                            restored = False
                        if not restored:
                            self._restarted(msg, MsgState.UNCERTAIN, RESTARTED_MID_WRITE, uncertain=True)
                elif (msg.recipient is Side.ANTIGRAVITY and
                      msg.state in (MsgState.DISPATCHED, MsgState.DISPATCHING, MsgState.UNCERTAIN)):
                    # Only a reference crossed the socket. Collection journals DELIVERED
                    # before returning text. Only a confirmed pause warrants a new wake.
                    if msg.kind == 'notice':
                        self._restore_notice(msg)
                        if msg.body:
                            if msg.detail == DEFERRED:
                                self._set(msg, MsgState.QUEUED, DEFERRED)
                                self.submit(msg.id)
                            elif msg.state is MsgState.DISPATCHING:
                                self._set(msg, MsgState.DISPATCHED, 'notification unconfirmed after restart')
                            continue
                    elif self.store.pairs[pair_id].state == 'ended':
                        self._set(msg, MsgState.CANCELLED, PAIR_ENDED)
                        continue
                    self._restarted(msg, MsgState.FAILED, RESTARTED, uncertain=False)
                elif msg.state is MsgState.QUEUED and msg.detail == COLLECTING:
                    self._restarted(msg, MsgState.UNCERTAIN, RESTARTED_MID_WRITE, uncertain=True)
                elif msg.state in WAITING:
                    if msg.kind == 'notice' and not msg.body:
                        self._restore_notice(msg)
                    if msg.body:
                        self.submit(msg.id)
                    else:
                        self._restarted(msg, MsgState.FAILED, RESTARTED, uncertain=False)
                elif msg.state is MsgState.DISPATCHING:
                    self._restarted(msg, MsgState.UNCERTAIN, RESTARTED_MID_WRITE, uncertain=True)

    def _restore_notice(self, msg):
        pair = self.store.pairs[msg.pair_id]
        about = self.store.messages.get(msg.about_id)
        fields = {}
        if msg.notice_kind == 'ended' and pair.state == 'ended':
            pass
        elif msg.notice_kind == 'not_delivered' and not about and msg.recipient is Side.CLAUDE:
            fields['ambiguous'] = True
        elif (about and about.pair_id == pair.id and
              msg.notice_kind in ('not_delivered', 'restart', 'uncertain')):
            fields.update(to=about.recipient, seq=about.seq)
            if msg.notice_kind == 'restart':
                fields['uncertain'] = about.state is MsgState.UNCERTAIN
            elif msg.notice_kind == 'not_delivered':
                fields['reason'] = about.detail or about.state.value
        else:
            return
        text = envelope.notice_text(pair, msg.notice_kind, **fields)
        if hashlib.sha256(text.encode('utf-8', 'surrogatepass')).hexdigest() == msg.sha256:
            msg.body = text
        elif msg.notice_kind == 'uncertain' and fields['to'] is Side.ANTIGRAVITY:
            # A queued pre-3.2.2 notice has the earlier wording's digest.
            old = envelope.notice_text(pair, msg.notice_kind, legacy=True, **fields)
            if hashlib.sha256(old.encode('utf-8', 'surrogatepass')).hexdigest() == msg.sha256:
                msg.body = old

    def restore_queued(self, msg_id: str, body: str) -> None:
        """Use a user-supplied copy only for an untouched queued Codex reply with the recorded digest."""
        msg = self.store.messages.get(msg_id)
        if (msg is None or msg.kind != 'message' or msg.recipient is not Side.CODEX
                or msg.state is not MsgState.QUEUED or msg.detail != Readiness.CLOSED.value
                or self.store.pairs[msg.pair_id].state != 'active'
                or hashlib.sha256(body.encode('utf-8')).hexdigest() != msg.sha256):
            raise ValueError('the copy does not match an uncollected, queued Codex reply')
        msg.body = body

    # ---- queries ---------------------------------------------------------------------------------
    def has_queued(self, pair_id: str, to: Side) -> bool:
        """An agent message to `to` that is not written yet."""
        return any(m.kind == 'message' and m.recipient is Side(to) and m.state in NOT_SENT
                   for m in self.store.messages_for(pair_id))

    # ---- commands --------------------------------------------------------------------------------
    def collect_codex(self, pair_id: str) -> tuple[Message, str] | None:
        return self.collect_next_codex([self.store.pairs[pair_id]])

    def collect_next_codex(self, pairs):
        """Claim one link head atomically. An interrupted collection always wins."""
        if self._stopped or self._is_paused():
            return None
        heads = []
        for pair in pairs:
            for _, ident in self._queues.get((pair.id, Side.CODEX), ()):
                msg = self.store.messages[ident]
                if msg.state not in NOT_SENT:
                    continue
                if msg.state in WAITING:
                    heads.append(msg)
                break
        if not heads:
            return None
        msg = min(heads, key=lambda m: (m.detail != COLLECTING, m.created_at, m.pair_id, m.seq))
        if msg.detail != COLLECTING:
            self._set(msg, MsgState.QUEUED, COLLECTING)
        return msg, self._text(msg)

    def acknowledge_codex(self, pair_id: str, seq: int) -> bool:
        for msg in self.store.messages_for(pair_id):
            if msg.seq != seq or msg.recipient is not Side.CODEX:
                continue
            if msg.state is MsgState.DELIVERED and msg.detail == COLLECTED:
                return True
            if msg.state is MsgState.QUEUED and msg.detail == COLLECTING:
                self._set(msg, MsgState.DELIVERED, COLLECTED)
                return True
            break
        return False

    def collect_antigravity(self, msg):
        text = self._text(msg)
        if msg.state is not MsgState.DELIVERED:
            self._set(msg, MsgState.DELIVERED, 'collected by Antigravity')
        self._paused_reads.discard(msg.id)
        self._reminders.pop(msg.id, None)
        return text

    def defer_antigravity(self, msg):
        # A verified receive attempt confirms the wake arrived, even during
        # an in-flight agentapi call. Retry only the notification after resume.
        self._paused_reads.add(msg.id)
        # Notice text is recoverable after restart. Preserve the blocked read
        # too, including for an ended pair that upkeep no longer monitors.
        if msg.kind == 'notice' and msg.state in (MsgState.DISPATCHED, MsgState.DISPATCHING, MsgState.UNCERTAIN):
            if msg.detail != DEFERRED:
                self._set(msg, msg.state, DEFERRED, info={'ag_announced': True})

    def resume_antigravity(self):
        for ident in tuple(self._paused_reads):
            msg = self.store.messages[ident]
            if msg.state is MsgState.DISPATCHING:
                continue  # _after_write will handle a resume that raced the response
            try:
                if msg.state in (MsgState.DISPATCHED, MsgState.UNCERTAIN):
                    self._set(msg, MsgState.QUEUED, DEFERRED)
                    self.submit(msg.id)
                elif msg.state is MsgState.DELIVERED:
                    self._reminders[msg.id] = object()
                    self.submit(msg.id)
            except OSError as error:
                log.warning('could not resume %s (%s), upkeep will retry', ident, type(error).__name__)
                continue
            self._paused_reads.discard(ident)

    def submit(self, msg_id: str) -> None:
        """Queue an accepted message or notice for its (pair, recipient) worker, starting it if needed."""
        msg = self.store.messages.get(msg_id)
        if self._stopped or msg is None or (msg.state not in WAITING and msg.id not in self._reminders):
            return
        key = (msg.pair_id, msg.recipient)
        queue = self._queues.setdefault(key, [])
        if (msg.seq, msg.id) not in queue:
            bisect.insort(queue, (msg.seq, msg.id))
        head = self.store.messages[queue[0][1]]
        if head is not msg and head.state is not MsgState.ACCEPTED and msg.state is MsgState.ACCEPTED:
            # Behind a message that already waits or is being written: it waits too (wait_first answers now).
            reason = head.detail if head.state is MsgState.QUEUED else 'busy'
            self._set(msg, MsgState.QUEUED, Readiness.CLOSED.value if reason == COLLECTING else reason)
        if key not in self._workers:
            self._workers[key] = asyncio.get_running_loop().create_task(self._work(key))

    async def wait_first(self, msg_id: str, timeout: float) -> MsgState:
        """The message's first outcome, for the CLI: DELIVERED, HELD, UNCERTAIN, QUEUED (only once the
        recipient was found busy or closed) or a NOT_DELIVERED state; the current state on timeout.

        The caller must call store.mark_reported(msg_id) right after this returns, with no await in
        between. A message that settles before that is reported by the CLI; one that fails after it gets
        a 'not_delivered' notice. So the sender hears about it exactly once.
        """
        msg = self.store.messages[msg_id]
        if msg.state in FIRST_STATES:
            return msg.state
        future = asyncio.get_running_loop().create_future()
        self._waiters.setdefault(msg_id, set()).add(future)
        try:
            first = await asyncio.wait_for(future, timeout)
        except TimeoutError:
            first = msg.state
        finally:
            waiters = self._waiters.get(msg_id)
            if waiters is not None:
                waiters.discard(future)
                if not waiters:
                    del self._waiters[msg_id]
        return msg.state if msg.state in FIRST_STATES else first

    def reconcile(self) -> None:
        """Safety net for the upkeep tick: a waiting message gets its worker back, and a write left
        DISPATCHING by a worker that failed becomes uncertain (never written again)."""
        if self._stopped:
            return
        if self._paused_reads and not self._is_paused():
            self.resume_antigravity()
        for msg in list(self.store.messages.values()):
            if msg.state in WAITING or msg.id in self._reminders:
                self.submit(msg.id)
            elif msg.state is MsgState.DISPATCHING and msg.id not in self._writing:
                self._lost_write(msg)

    def cancel_pair(self, pair_id: str) -> list[Message]:
        """Cancel the pair's agent messages that are not written yet and return them (seq order). The
        service tells their senders, so no notice is sent here. Notices still go out, and a write in
        progress finishes."""
        cancelled = [m for m in self.store.messages_for(pair_id) if m.kind == 'message' and (m.state in WAITING or (
                         m.recipient is Side.ANTIGRAVITY and m.state in (MsgState.DISPATCHED, MsgState.UNCERTAIN)))]
        for msg in cancelled:
            self._set(msg, MsgState.CANCELLED, PAIR_ENDED)
        for side in Side:
            queue = self._queues.get((pair_id, side))
            if queue:
                queue[:] = [e for e in queue if self.store.messages[e[1]].state is not MsgState.CANCELLED]
        return cancelled

    def notice(self, pair_id: str, recipient: Side, kind: str, about: Message | None = None, **fields) -> Message:
        """Accept and submit one relay notice: a titled line built now by envelope.notice_text (`fields` as it
        documents; ValueError for an unknown kind, before anything is journaled). It goes out on an ended pair
        too. Like a message's, its text is kept in memory only."""
        text = envelope.notice_text(self.store.pairs[pair_id], kind, **fields)
        msg = Message(id=str(uuid.uuid4()), uuid=str(uuid.uuid4()), pair_id=pair_id, seq=0, sender=None,
                      recipient=Side(recipient), kind='notice', body=text,
                      sha256=hashlib.sha256(text.encode('utf-8', 'surrogatepass')).hexdigest(), req_id=None,
                      created_at=0.0, notice_kind=kind, about_id=about.id if about is not None else None)
        self.store.accept(msg)
        self._changed()
        self.submit(msg.id)
        return msg

    def on_receipt(self, msg_id: str, state: MsgState) -> None:
        """A Claude receipt that came after deliver() returned: a held message delivered after
        all, held after all, or refused, dropped, denied or expired. It is journaled, and a sender who was
        already told the first outcome hears about a failure once."""
        msg = self.store.messages.get(msg_id)
        state = MsgState(state)
        if msg is None or msg.state not in LATE_RECEIPT or state is msg.state:
            return
        if state in NOT_DELIVERED_STATES:
            self._finish(msg, state, f'the Claude inbox reported it {state.value}')
        elif state in LATE_RECEIPT:
            self._set(msg, state, HELD_DETAIL if state is MsgState.HELD else '')

    # ---- worker: one per (pair, recipient side) --------------------------------------------------
    async def _work(self, key):
        """Deliver the queue head by head. A failure never stops the worker: a head that was not written
        is tried again with backoff; one whose write may have happened leaves the queue as uncertain."""
        me = asyncio.current_task()
        queue = self._queues[key]
        retry = _backoff(RETRY_FIRST_S, RETRY_MAX_S)
        try:
            while queue:
                msg = self.store.messages[queue[0][1]]
                try:
                    done = await self._deliver_head(key, msg)
                except Exception as error:
                    log.error('delivery of %s to %s failed (%s)', msg.id, key[1].value, type(error).__name__)
                    if msg.state is MsgState.DISPATCHING:
                        queue[:] = [e for e in queue if e[1] != msg.id]
                        self._lost_write(msg)
                    else:
                        await self._sleep(next(retry))
                    continue
                retry = _backoff(RETRY_FIRST_S, RETRY_MAX_S)
                if done:
                    queue[:] = [e for e in queue if e[1] != msg.id]
        finally:
            if self._workers.get(key) is me:
                del self._workers[key]
                if not queue and self._queues.get(key) is queue:
                    del self._queues[key]

    async def _deliver_head(self, key, msg) -> bool:
        """Wait while the recipient is busy or closed, then write once. True when `msg` leaves the queue."""
        transport = self.transports[msg.recipient]
        endpoint = self.store.pairs[msg.pair_id].endpoint(msg.recipient).id
        delays = _backoff(*QUEUE_POLL[msg.recipient])
        gate = self._gates.setdefault((msg.recipient, endpoint), asyncio.Lock())
        while True:
            # No sleep or wait for collection inside the destination lock.
            async with gate:
                if not self._keep_waiting(msg):
                    return True
                if self._head(key) != msg.id:
                    return False
                if msg.detail == COLLECTING:
                    pass
                elif msg.recipient is Side.ANTIGRAVITY and self._awaiting_collection(endpoint, msg):
                    self._queue_all(key, 'awaiting Antigravity collection')
                else:
                    readiness = None if self._is_paused() else await self._readiness(transport, endpoint)
                    if not self._keep_waiting(msg):
                        return True
                    if self._head(key) != msg.id:
                        return False
                    paused = readiness is None or self._is_paused()
                    if msg.detail == COLLECTING:
                        continue
                    if paused or readiness not in WRITE_WHEN:
                        self._queue_all(key, PAUSED if paused else readiness.value)
                    elif msg.id in self._reminders:
                        await self._remind(msg, transport, endpoint)
                        if msg.id not in self._reminders:
                            return True
                    elif not (await self._write(msg, transport, endpoint)).requeue:
                        return msg.state not in WAITING and msg.id not in self._reminders
            await self._sleep(next(delays))

    def _awaiting_collection(self, endpoint, msg):
        # The sidecar acknowledges a wake before the app collects the body.
        # An idle index row during that gap must not trigger a second wake.
        return any(m.id != msg.id and m.kind == 'message' and m.recipient is Side.ANTIGRAVITY
                   and m.state in (MsgState.DISPATCHING, MsgState.DISPATCHED, MsgState.UNCERTAIN)
                   for pair in self.store.active_pairs_for(endpoint, Side.ANTIGRAVITY)
                   for m in self.store.messages_for(pair.id))

    async def _remind(self, msg, transport, endpoint):
        """Reuse the original reference without moving a collected message out of DELIVERED."""
        generation = self._reminders[msg.id]

        def journal(info):
            # The session can reread, close, or pause during the socket connect.
            if self._reminders.get(msg.id) is not generation or not self._keep_waiting(msg) or self._is_paused():
                raise ValueError('reminder no longer ready')
            self.store.set_target(msg.id, info, reminder=True)

        try:
            with target_hook(journal):
                delivery = await transport.deliver(endpoint, msg, self._text(msg))
            if delivery.requeue:
                return
        except Exception as error:
            log.warning('unconfirmed reread reminder for %s (%s)', msg.id, type(error).__name__)
        if self._reminders.get(msg.id) is generation:
            del self._reminders[msg.id]

    async def _write(self, msg, transport, endpoint) -> Delivery:
        """Journal DISPATCHING, write once (the transport journals its exact target through the hook),
        then journal the outcome. Nothing awaits between the idle answer and the DISPATCHING journal."""
        text = self._text(msg)
        self._writing.add(msg.id)
        try:
            self._set(msg, MsgState.DISPATCHING, info={'target': endpoint})
            try:
                with target_hook(lambda info: self.store.set_target(msg.id, info)):
                    delivery = await transport.deliver(endpoint, msg, text)
            except Exception as error:
                log.error('delivery of %s raised %s; treating it as uncertain', msg.id, type(error).__name__)
                delivery = Delivery(MsgState.UNCERTAIN, SEND_ERROR)
            await self._journal_outcome(msg, delivery)
            return delivery
        finally:
            self._writing.discard(msg.id)

    async def _journal_outcome(self, msg, delivery):
        """While the journal cannot be written (disk full) the message stays DISPATCHING in memory too, and
        the same outcome is retried: it is never written again."""
        delays = _backoff(RETRY_FIRST_S, RETRY_MAX_S)
        while True:
            try:
                if delivery.requeue:
                    self._requeue(msg, delivery.detail)
                else:
                    self._after_write(msg, delivery)
                return
            except OSError as error:
                if msg.state is not MsgState.DISPATCHING:
                    log.error('%s settled, but a follow-up could not be journaled (%s)', msg.id, type(error).__name__)
                    return
                log.error('could not journal the outcome of %s (%s); retrying', msg.id, type(error).__name__)
            await self._sleep(next(delays))

    def _keep_waiting(self, msg) -> bool:
        """True while `msg` still waits. An agent message whose pair has ended is cancelled (a safety net:
        the service cancels a pair's waiting messages when it ends it)."""
        if msg.id in self._reminders:
            if msg.kind == 'notice' or self.store.pairs[msg.pair_id].state == 'active':
                return True
            del self._reminders[msg.id]
            return False
        if msg.state not in WAITING:
            return False
        if msg.kind == 'message' and self.store.pairs[msg.pair_id].state == 'ended':
            self._finish(msg, MsgState.CANCELLED, PAIR_ENDED)
            return False
        return True

    def _queue_all(self, key, reason):
        """The recipient cannot be written to now: refresh the reason on transitions only."""
        for _seq, msg_id in list(self._queues.get(key, ())):
            msg = self.store.messages[msg_id]
            if msg.state in WAITING and msg.detail not in (COLLECTING, reason):
                self._set(msg, MsgState.QUEUED, reason)

    def _requeue(self, msg, detail):
        if msg.state is MsgState.DELIVERED:
            return  # a successful collection supersedes a late transport failure
        if msg.kind == 'message' and self.store.pairs[msg.pair_id].state == 'ended':
            self._finish(msg, MsgState.CANCELLED, PAIR_ENDED)
        else:
            self._set(msg, MsgState.QUEUED, detail or Readiness.BUSY.value)

    def _after_write(self, msg, delivery):
        if msg.recipient is Side.ANTIGRAVITY:
            if msg.state is MsgState.DELIVERED:
                return  # session collected before agentapi returned
            if msg.kind == 'message' and self.store.pairs[msg.pair_id].state != 'active':
                self._set(msg, MsgState.CANCELLED, PAIR_ENDED)
                return
            if msg.id in self._paused_reads:
                self._set(msg, MsgState.DISPATCHED, DEFERRED)
                if not self._is_paused():
                    self.resume_antigravity()
                return
            if delivery.state is MsgState.DISPATCHED:
                self._set(msg, delivery.state, delivery.detail)
                return
        if delivery.state in NOT_DELIVERED_STATES:
            self._finish(msg, delivery.state, delivery.detail, delivery.info)
        else:                                   # anything unexpected counts as uncertain
            state = delivery.state if delivery.state in WRITTEN else MsgState.UNCERTAIN
            self._set(msg, state, delivery.detail, delivery.info)
            if state is MsgState.UNCERTAIN:
                self._tell_sender(msg, 'uncertain')

    def _lost_write(self, msg):
        """A write whose outcome was lost: uncertain, never sent again (reconcile retries a failed journal)."""
        try:
            self._set(msg, MsgState.UNCERTAIN, SEND_ERROR)
            self._tell_sender(msg, 'uncertain')
        except OSError as error:
            log.error('could not journal %s as uncertain (%s); upkeep retries', msg.id, type(error).__name__)

    # ---- outcomes --------------------------------------------------------------------------------
    def _finish(self, msg, state, detail, info=None):
        self._set(msg, state, detail, info)
        self._tell_sender(msg)

    def _restarted(self, msg, state, detail, uncertain):
        if msg.kind == 'message' and not msg.reported:
            self.store.mark_reported(msg.id)    # no CLI waits across a restart: the sender is told by notice
        self._set(msg, state, detail)
        self._tell_sender(msg, 'restart', uncertain=uncertain)

    def _tell_sender(self, msg, kind='not_delivered', **fields):
        """`msg` has just ended not delivered (or, at a restart, uncertain). A sender whose CLI is still
        waiting hears it from the CLI; otherwise it gets one notice. A starter's lone first message goes to
        on_first_failed instead: the service ends the pair and tells the starter."""
        if msg.kind != 'message' or not msg.reported:
            return
        pair = self.store.pairs[msg.pair_id]
        if self.on_first_failed is not None and rules.first_message_failed(pair, msg, self.store.messages_for(pair.id)):
            try:
                self.on_first_failed(msg)
                return
            except Exception as error:
                log.error('could not end pair %s after its first message failed (%s); notifying the starter',
                          pair.short_id, type(error).__name__)
        if kind == 'not_delivered':
            fields['reason'] = msg.detail or msg.state.value
        self.notice(pair.id, msg.sender, kind, about=msg, to=msg.recipient, seq=msg.seq, **fields)

    def _set(self, msg, state, detail='', info=None) -> None:
        """Journal a state change (the Store writes the journal first, then updates `msg`)."""
        self.store.set_state(msg.id, state, detail, info)
        if state in FIRST_STATES:
            self._resolve(msg.id, state)
        self._changed()

    def _resolve(self, msg_id, state):
        for future in self._waiters.pop(msg_id, ()):
            if not future.done():
                future.set_result(state)

    # ---- small helpers ---------------------------------------------------------------------------
    def _head(self, key):
        queue = self._queues.get(key)
        return queue[0][1] if queue else None

    def _text(self, msg) -> str:
        """A notice's text was built when it was accepted; a message gets its title line now."""
        if msg.kind == 'notice':
            return msg.body
        pair = self.store.pairs[msg.pair_id]
        return envelope.message_text(pair, msg, pair.endpoint(msg.sender).title)

    async def _readiness(self, transport, endpoint) -> Readiness:
        """The transport's readiness; UNKNOWN when it fails or takes longer than readiness_timeout."""
        try:
            return await asyncio.wait_for(transport.readiness(endpoint), self.readiness_timeout)
        except TimeoutError:
            log.info('readiness check took over %g s; treating it as unknown', self.readiness_timeout)
            return Readiness.UNKNOWN
        except Exception as error:
            log.info('readiness check failed (%s); treating it as unknown', type(error).__name__)
            return Readiness.UNKNOWN

    def _is_paused(self) -> bool:
        if self._paused is None:
            return False
        try:
            return bool(self._paused())
        except Exception as error:
            log.warning('pause check failed (%s); treating the relay as paused', type(error).__name__)
            return True

    def _changed(self):
        if self._notify is not None:
            try:
                self._notify()
            except Exception as error:
                log.warning('change notification failed: %s', type(error).__name__)
