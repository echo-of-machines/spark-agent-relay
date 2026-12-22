"""Read-only input for the desktop monitor. No browser, proxies, redirects or API credentials."""
from dataclasses import dataclass
import http.client
import json
from threading import Event, Thread

from spark_session_relay.config import BOARD_HOST, BOARD_PORT

APP_ID = 'local.sparksessionrelay.Monitor'
APPS = ('claude', 'codex', 'antigravity')
MAX_BYTES = 4 * 1024 * 1024
RETRY_SECONDS = 5
STREAM_TIMEOUT = 15  # the board sends a heartbeat at least every five seconds
NETWORK_ERRORS = (OSError, http.client.HTTPException, ValueError, RecursionError)


def fetch_status(host=BOARD_HOST, port=BOARD_PORT, timeout=2.0):
    conn = http.client.HTTPConnection(host, port, timeout=timeout)
    try:
        conn.request('GET', '/status.json')
        response = conn.getresponse()
        body = response.read(MAX_BYTES + 1)
        if len(body) > MAX_BYTES:
            raise http.client.HTTPException('Oversized status')
        return response.status, body
    finally:
        conn.close()


def _obj(value):
    return value if isinstance(value, dict) else {}


def _text(value, default=''):
    return value.strip() if isinstance(value, str) and value.strip() else default


def version(data):
    return _text(_obj(_obj(data).get('relay')).get('version'))


@dataclass(frozen=True)
class Link:
    code: str
    endpoints: tuple
    since: float
    alert: str
    waiting: str


@dataclass(frozen=True)
class Group:
    title: str
    missing: str
    links: tuple


@dataclass(frozen=True)
class Snapshot:
    groups: tuple
    apps: tuple
    paused: bool
    degraded: bool

    @property
    def count(self):
        return sum(len(group.links) for group in self.groups)


def _apps(data):
    inbox = _obj(data.get('claude_inbox')).get('configured')
    codex = _obj(data.get('codex'))
    ag = _obj(data.get('antigravity'))
    if inbox == 'open':
        claude = ('inbox open', 'ok')
    elif inbox == 'closed':
        claude = ('inbox closed', 'bad')
    elif inbox == 'conditional':
        claude = ('varies by mode', 'unknown')
    else:
        claude = ('inbox unknown', 'unknown')

    def status(online):
        if online is True:
            return ('connected', 'ok')
        return ('offline', 'bad') if online is False else ('unknown', 'unknown')

    task = status(codex.get('reachable'))
    if task[1] == 'ok' and codex.get('warning'):
        task = ('check pending', 'warn')
    return claude, task, status(ag.get('online'))


def decode(body):
    """Keep connection data only. Never render other session lists, raw diagnostics or markup."""
    data = json.loads(body)
    if not version(data).startswith('3.') or not isinstance(data.get('pairs'), list):
        raise ValueError('Unexpected Spark Session Relay status')
    teams, singles = {}, []
    for row in data['pairs']:
        row = _obj(row)
        members = tuple((app, _text(row[app], 'Untitled')) for app in APPS if app in row)
        if len(members) != 2:
            continue
        since = row.get('since')
        if type(since) not in (int, float) or not 0 < since < 1e12:
            since = 0
        waiting = row.get('waiting_for')
        names = [app.capitalize() for app, _ in members if isinstance(waiting, list) and app in waiting]
        link = Link(_text(row.get('short'), '—'), members, since,
                    _text(row.get('attention')).split('. ')[0], ' and '.join(names))
        team = row.get('team')
        if type(team) is int and team > 0:
            teams.setdefault(team, []).append(link)
        else:
            singles.append(link)
    groups = []
    for team, links in teams.items():
        apps = [app for link in links for app, _ in link.endpoints]
        ends = [app.capitalize() for app in APPS if apps.count(app) == 1]
        missing = ' and '.join(ends) + ' unlinked' if len(links) == len(ends) == 2 else ''
        groups.append(Group(f'Team {team}', missing, tuple(links)))
    if singles:
        groups.append(Group('Other connections' if teams else '', '', tuple(singles)))
    return Snapshot(tuple(groups), _apps(data), bool(data['relay'].get('paused')),
                    bool(data['relay'].get('degraded')))


def age(since, now):
    if not since:
        return ''
    minutes = int((now - since) // 60)
    if minutes < 1:
        return 'Just now'
    if minutes < 60:
        return f'{minutes} min'
    if minutes < 1440:
        return f'{minutes // 60} hr'
    days = minutes // 1440
    return '1 day' if days == 1 else f'{days} days'


def events(host=BOARD_HOST, port=BOARD_PORT, *, stopped=None):
    """The board emits one JSON line per update. Comments are keepalives."""
    conn = http.client.HTTPConnection(host, port, timeout=STREAM_TIMEOUT)
    try:
        conn.request('GET', '/events', headers={'Accept': 'text/event-stream'})
        resp = conn.getresponse()
        if resp.status != 200 or resp.headers.get_content_type() != 'text/event-stream':
            raise ValueError('Event stream unavailable')
        while stopped is None or not stopped.is_set():
            line = resp.readline(MAX_BYTES + 1)
            if not line:
                return
            if len(line) > MAX_BYTES or line.startswith(b': status unavailable'):
                raise ValueError('Invalid status event')
            if line.startswith(b'data:'):
                yield decode(line[5:])
    finally:
        conn.close()


class Feed:
    """Single reader, no overlapping polls. The GTK main thread never waits for a network read."""

    def __init__(self, publish):
        self.publish = publish
        self.stopped = Event()

    def start(self):
        Thread(target=self.run, name='Spark Session Relay monitor', daemon=True).start()

    def stop(self):
        self.stopped.set()

    def run(self):
        while not self.stopped.is_set():
            try:
                for snapshot in events(stopped=self.stopped):
                    if self.stopped.is_set():
                        return
                    self.publish('live', snapshot)
            except NETWORK_ERRORS:
                pass
            if self.stopped.is_set():
                return
            try:
                status, body = fetch_status()
                if status != 200:
                    raise ValueError('Status unavailable')
                mode, snapshot = 'polling', decode(body)
            except NETWORK_ERRORS:
                mode, snapshot = 'offline', None
            if self.stopped.is_set():
                return
            self.publish(mode, snapshot)
            self.stopped.wait(RETRY_SECONDS)
