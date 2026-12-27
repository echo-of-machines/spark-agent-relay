"""Best-effort wake of an existing Desktop queue. Never submit text or start a turn here."""
from contextlib import closing
from functools import lru_cache
import logging
import os
import re
import sqlite3
import subprocess
from threading import Thread

from spark_agent_relay.procfs import Proc

log = logging.getLogger(__name__)
THREAD = re.compile(r'[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}')


@lru_cache(maxsize=4)
def _supports_wake(bundle, stamp):
    # Desktop has no capability handshake for this route. Require positive evidence
    # of both parsing and handling it, and invalidate the probe on app updates.
    with bundle.open('rb') as source:
        data = source.read(64 * 1024 * 1024)
    return all(marker in data for marker in
               (b'case"threads"', b'"wake"', b'kind:"wakeQueuedThread"', b'wakeQueuedThread:', b'thread/queue/list'))


def _running(paths):
    proc = Proc(paths.proc_root)
    for entry in paths.proc_root.iterdir():
        if not entry.name.isdigit():
            continue
        pid = int(entry.name)
        if proc.exe(pid) != paths.chatgpt_exe:
            continue
        try:
            if entry.stat().st_uid != os.getuid() or not (entry / 'exe').samefile(paths.chatgpt_exe):
                continue
        except OSError:
            continue
        args = proc.cmdline(pid)
        if args and not any(arg.startswith('--type=') for arg in args):
            return True
    return False


def ready(paths, task_row, thread, queue_id, client_id):
    """Read-only checks in a worker. Missing or changed app data means leave the queue alone."""
    if not THREAD.fullmatch(thread) or not queue_id or not client_id:
        return False
    try:
        row = task_row(thread)
        if not row or row['archived'] or row['source'] != 'vscode' or row['sandbox'] != 'full':
            return False
        home = paths.codex_home
        history = (home / 'thread_history_1.sqlite').as_uri() + '?mode=ro'
        with closing(sqlite3.connect(history, uri=True, timeout=0.2)) as db:
            latest = db.execute('SELECT status FROM thread_turns WHERE thread_id=? '
                                'ORDER BY rollout_ordinal DESC LIMIT 1', (thread,)).fetchone()
            if latest != ('completed',):
                return False
        if not _running(paths):
            return False
        bundle = paths.chatgpt_exe.parent / 'resources/app.asar'
        stat = bundle.stat()
        if not _supports_wake(bundle, (stat.st_ino, stat.st_size, stat.st_mtime_ns)):
            return False
        # Only wake when our unchanged receipt is at the head. A thread-level wake
        # must not be used to start an unrelated user's queued draft ahead of it.
        queue = (home / 'queue_1.sqlite').as_uri() + '?mode=ro'
        with closing(sqlite3.connect(queue, uri=True, timeout=0.2)) as db:
            head = db.execute("SELECT id, json_extract(payload_json, '$.UserInput.client_id') "
                              "FROM queued_items WHERE thread_id=? ORDER BY queue_order LIMIT 1",
                              (thread,)).fetchone()
            return head == (queue_id, client_id)
    except (OSError, sqlite3.Error, ValueError):
        return False


def request(paths, thread):
    """Address the installed app directly. Neither a prompt nor a navigation URL is a fallback."""
    if not THREAD.fullmatch(thread):
        return
    try:
        child = subprocess.Popen(
            [str(paths.chatgpt_exe), f'codex://threads/wake/{thread}'],
            cwd=paths.home, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL, start_new_session=True)
        # Reap the short-lived URL handler without blocking relay upkeep or
        # killing Desktop if its original process closed during the check.
        Thread(target=child.wait, daemon=True).start()
    except OSError as error:
        log.warning('Codex queue wake unavailable (%s)', type(error).__name__)
