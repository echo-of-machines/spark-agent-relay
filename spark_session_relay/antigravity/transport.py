"""Antigravity Desktop metadata and notification transport. No transcript access."""
import asyncio
from contextlib import closing
from dataclasses import dataclass
from datetime import datetime
import json
import sqlite3
from urllib.parse import unquote, urlsplit
import uuid

from spark_session_relay.model import Delivery, MsgState, Readiness, Side
from spark_session_relay.transports import journal_target


@dataclass(frozen=True)
class Session:
    id: str
    title: str
    cwd: str
    updated: float
    idle: bool


class IndexUnavailable(Exception):
    """A failed read gives no evidence about conversation identity."""


def sessions(paths, endpoint=None, *, strict=False):
    sql = """SELECT conversation_id, title, workspace_uris, last_modified_time, status, not_fully_idle
             FROM conversation_summaries WHERE source = '' AND app_data_dir = 'antigravity'
             AND nesting_depth = 0 AND parent_conversation_id = '' AND killed = 0 AND battle_id = ''"""
    params = ()
    if endpoint is not None:
        if not endpoint.startswith('ag:'):
            return []
        sql += ' AND conversation_id = ?'
        params = (endpoint[3:],)
    result = []
    try:
        uri = paths.antigravity_db.as_uri() + '?mode=ro'
        with closing(sqlite3.connect(uri, uri=True, timeout=0.02 if strict else 0.15)) as db:
            for ident, title, raw, stamp, status, busy in db.execute(sql + ' ORDER BY last_modified_time DESC', params):
                try:
                    if str(uuid.UUID(ident)) != ident:
                        continue
                    folders = json.loads(raw or '[]')
                    uri = urlsplit(folders[0]) if folders else None
                    cwd = unquote(uri.path) if uri and uri.scheme == 'file' and not uri.netloc else ''
                    updated = datetime.fromisoformat(stamp).timestamp()
                    result.append(Session('ag:' + ident, title, cwd, updated,
                                          status == 'CASCADE_RUN_STATUS_IDLE' and not busy))
                except (TypeError, AttributeError, KeyError, ValueError, OverflowError):
                    continue
    except (sqlite3.Error, OSError) as error:
        if strict:
            raise IndexUnavailable from error
        return []
    return result


class _JournalFailure(Exception):
    """The target could not be recorded. No wake bytes have been written."""


class AntigravityTransport:
    side = Side.ANTIGRAVITY
    on_receipt = None

    def __init__(self, paths):
        self.paths = paths
        self.online = False
        self.cached = []

    def session(self, endpoint):
        rows = sessions(self.paths, endpoint)
        return rows[0] if rows else None

    def gone_for_good(self, endpoint):
        """One observation only. An empty or unreadable index cannot confirm deletion."""
        if not endpoint.startswith('ag:'):
            return False
        try:
            uri = self.paths.antigravity_db.as_uri() + '?mode=ro'
            with closing(sqlite3.connect(uri, uri=True, timeout=0.15)) as db:
                # Read both facts in the same SQLite snapshot during a possible rebuild.
                populated, present = db.execute(
                    'SELECT EXISTS(SELECT 1 FROM conversation_summaries), '
                    'EXISTS(SELECT 1 FROM conversation_summaries WHERE conversation_id = ? AND killed IS NOT 1)',
                    (endpoint[3:],)).fetchone()
                return bool(populated) and not present
        except (sqlite3.Error, OSError, ValueError):
            return False

    def describe(self, endpoint):
        return next((dict(title=s.title, cwd=s.cwd) for s in self.cached if s.id == endpoint), None)

    async def _request(self, payload, msg=None):
        async with asyncio.timeout(15 if msg else 1):
            reader, writer = await asyncio.open_unix_connection(self.paths.antigravity_socket, limit=100)
            try:
                if msg is not None:
                    try:
                        journal_target(dict(transport='antigravity', target='ag:' + payload['target']))
                    except (OSError, ValueError) as exc:
                        raise _JournalFailure from exc
                writer.write(json.dumps(payload).encode() + b'\n')
                await writer.drain()
                return await reader.readline()
            finally:
                writer.close()

    async def start(self):
        await self.refresh()

    async def stop(self):
        self.online = False

    async def refresh(self):
        try:
            self.online = await self._request({}) == b'ready\n'
        except (OSError, ValueError):
            self.online = False
        self.cached = await asyncio.to_thread(sessions, self.paths) if self.online else []
        return self.cached

    async def readiness(self, endpoint_id):
        row = next((s for s in await self.refresh() if s.id == endpoint_id), None)
        if not row:
            return Readiness.CLOSED
        return Readiness.IDLE if row.idle else Readiness.BUSY

    async def deliver(self, endpoint_id, msg, text):
        # The app persists agentapi arguments. Only pass the destination and a
        # reference. The addressed session collects the body through the daemon.
        row = await asyncio.to_thread(self.session, endpoint_id)
        if row is None or not row.idle:
            return Delivery(MsgState.FAILED, 'busy' if row else 'closed', requeue=True)
        ref = f'{msg.pair_id.replace("-", "")[:4]}#{msg.seq}'
        try:
            answer = await self._request(dict(target=endpoint_id[3:], ref=ref, notice=msg.kind == 'notice'), msg)
        except _JournalFailure:
            return Delivery(MsgState.FAILED, 'could not journal Antigravity target', requeue=True)
        except (FileNotFoundError, ConnectionRefusedError):
            return Delivery(MsgState.FAILED, 'closed', requeue=True)
        except (OSError, ValueError):
            answer = b''
        if answer == b'accepted\n':
            return Delivery(MsgState.DISPATCHED, 'Antigravity notified, awaiting collection')
        if answer == b'failed\n':
            return Delivery(MsgState.FAILED, 'Antigravity could not start agentapi')
        return Delivery(MsgState.UNCERTAIN, 'Antigravity notification unconfirmed')
