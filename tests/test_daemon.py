"""Tests for spark_agent_relay.daemon: environment scrub, self-check, lock, degraded mode, start/stop order,
signals and --diagnose.

Everything runs on a Paths.for_test tree with a fake /proc. The transports, Claude discovery and
identity are the shared fakes unless a test checks the real wiring; the board binds an ephemeral
port on 127.0.0.1.
"""
import asyncio
import contextlib
import errno
import io
import json
import logging
import logging.handlers
import os
import signal
import site
import socket
import stat
import subprocess
import sys
import tempfile
import threading
import time
import unittest
import uuid
from pathlib import Path
from unittest import mock

import aiohttp

from spark_agent_relay import daemon
from spark_agent_relay.board import BoardEvents
from spark_agent_relay.claude.transport import ClaudeTransport
from spark_agent_relay.codex.transport import CodexTransport
from spark_agent_relay.config import EXIT_NOT_ALLOWED, EXIT_OK, EXIT_UNAVAILABLE, VERSION
from spark_agent_relay.identity import IdentityResolver
from spark_agent_relay.model import Caller, MsgState, Side
from spark_agent_relay.procfs import Proc
from spark_agent_relay.store import Store
from tests.fakes import (FakeClaudeDiscovery, FakeClaudeTransport, FakeCodexTransport, StubIdentity, api_request,
                         claude_session, codex_task, load_cli_module, make_engine_exe, make_file, new_message,
                         new_pair, proc_self_status, relayd_process, set_proc_cmdline, test_paths, write_proc)

ROOT = Path(__file__).resolve().parent.parent
CLAUDE_ID = 'local_6f1c2d3e-4a5b-4c6d-8e7f-001122334455'
CODEX_ID = '019a3b2c-4d5e-7f60-8a9b-0c1d2e3f4a5b'
WHOAMI = {'req_id': None, 'args': {}}


def fake_parts(**extra):
    """Overrides for build()/run(): fake transports, discovery and identity, an ephemeral board port."""
    discovery = FakeClaudeDiscovery()
    discovery.sessions.append(claude_session(CLAUDE_ID, title='Claude login work'))
    codex = FakeCodexTransport()
    codex.task_list.append(codex_task(CODEX_ID, title='Fix login bug'))
    parts = {'discovery': discovery, 'claude': FakeClaudeTransport(), 'codex': codex,
             'identity': StubIdentity(Caller(Side.CLAUDE, CLAUDE_ID, 'Claude login work', 0)),
             'notifier': lambda title, body: None, 'board_port': 0, 'pid': 7000}
    parts.update(extra)
    return parts


class CountingEvents(BoardEvents):
    def __init__(self):
        super().__init__()
        self.published = 0

    def publish(self):
        self.published += 1
        super().publish()


async def board_get(address, path, host='127.0.0.1:7789'):
    async with aiohttp.ClientSession() as session:
        async with session.get(f'http://{address[0]}:{address[1]}{path}', headers={'Host': host}) as response:
            body = await response.read()
            return response.status, body


async def board_first_event(address):
    """The board's first /events item (status, line): proves the change stream works, not just the page."""
    async with aiohttp.ClientSession() as session:
        async with session.get(f'http://{address[0]}:{address[1]}/events', headers={'Host': '127.0.0.1:7789'}) as response:
            if response.status != 200:
                return response.status, b''
            while True:
                line = await asyncio.wait_for(response.content.readline(), 2)
                if line.startswith(b'data: ') or not line:
                    return response.status, line


def corrupt_journal(paths) -> str:
    """A journal whose first line is garbage (not a torn LAST line): Store.open() raises StoreCorrupt."""
    pair_id = str(uuid.uuid4())
    make_file(paths.journal_dir / f'{pair_id}.jsonl', '{not json\n{"t": 1.0, "ev": "pair_ended", "by": "user"}\n')
    return pair_id


class TempCase(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.paths = test_paths(self._tmp.name)
        self.proc = Proc(self.paths.proc_root)

    def tearDown(self):
        self._tmp.cleanup()

    def log_text(self):
        path = self.paths.logs_dir / daemon.LOG_NAME
        return path.read_text() if path.exists() else ''


# ---- step 1: environment ---------------------------------------------------------------------------

class ScrubTests(TempCase):
    def test_agent_variables_are_removed_and_others_kept(self):
        env = {'CLAUDE_CODE_SESSION_ID': 'x', 'CLAUDECODE': '1', 'CODEX_THREAD_ID': 't', 'CODEX_SANDBOX': 'seatbelt',
               'OPENAI_API_KEY': 'k', 'ANTHROPIC_API_KEY': 'k', 'ANTHROPIC_BASE_URL': 'u', 'HOME': '/home/demo',
               'PATH': '/usr/bin:/bin', 'XDG_RUNTIME_DIR': '/run/user/1000', 'MY_CLAUDE_NOTES': 'kept'}
        removed = daemon.scrub_env(env)
        self.assertEqual(sorted(env), ['HOME', 'MY_CLAUDE_NOTES', 'PATH', 'XDG_RUNTIME_DIR'])
        self.assertEqual(removed, sorted(['CLAUDE_CODE_SESSION_ID', 'CLAUDECODE', 'CODEX_THREAD_ID', 'CODEX_SANDBOX',
                                          'OPENAI_API_KEY', 'ANTHROPIC_API_KEY', 'ANTHROPIC_BASE_URL']))

    def test_main_scrubs_first(self):
        env = {'CODEX_THREAD_ID': 't', 'HOME': '/home/demo'}
        daemon.main(['--diagnose'], paths=self.paths, overrides=fake_parts(), environ=env, stdout=io.StringIO())
        self.assertEqual(env, {'HOME': '/home/demo'})


# ---- step 2: refuse to run inside an agent app or a sandbox -----------------------------------------

class RefusalTests(TempCase):
    def test_a_relayd_under_systemd_may_run(self):
        relayd_process(self.paths)
        self.assertIsNone(daemon.refusal(self.paths, self.proc, 7000))

    def test_under_a_claude_engine(self):
        relayd_process(self.paths, parent_exe=make_engine_exe(self.paths))
        self.assertIn('Claude Code session', daemon.refusal(self.paths, self.proc, 7000))

    def test_under_a_deleted_claude_engine(self):
        relayd_process(self.paths, parent_exe=str(make_engine_exe(self.paths)) + ' (deleted)')
        self.assertIn('Claude Code session', daemon.refusal(self.paths, self.proc, 7000))

    def test_under_the_codex_app_server(self):
        relayd_process(self.paths, parent_exe=self.paths.codex_exe)
        set_proc_cmdline(self.paths, 6900, [str(self.paths.codex_exe), 'app-server'])
        self.assertIn('Codex app-server', daemon.refusal(self.paths, self.proc, 7000))

    def test_any_runtime_further_up_counts(self):
        engine = make_engine_exe(self.paths)
        write_proc(self.paths, 100, ppid=1, exe=self.paths.claude_desktop_exe)
        write_proc(self.paths, 6000, ppid=100, exe=engine)
        write_proc(self.paths, 6900, ppid=6000, exe='/usr/bin/bash')
        write_proc(self.paths, 7000, ppid=6900, exe='/usr/bin/python3.14')
        proc_self_status(self.paths)
        self.assertIn('Claude Code session', daemon.refusal(self.paths, self.proc, 7000))

    def test_under_the_apps_themselves(self):
        for exe, label in ((self.paths.chatgpt_exe, 'ChatGPT'), (self.paths.claude_desktop_exe, 'Claude Desktop'),
                           ('/opt/tools/codex', 'codex'),
                           ('/snap/antigravity/98/opt/antigravity/antigravity', 'Antigravity'),
                           ('/snap/antigravity/101/opt/antigravity/antigravity-app', 'Antigravity')):
            relayd_process(self.paths, parent_exe=exe)
            self.assertIn(label, daemon.refusal(self.paths, self.proc, 7000))

    def test_a_seccomp_filter_means_a_sandbox(self):
        relayd_process(self.paths, seccomp=2)
        self.assertIn('seccomp', daemon.refusal(self.paths, self.proc, 7000))

    def test_no_new_privs_means_a_sandbox(self):
        relayd_process(self.paths, no_new_privs=1)
        self.assertIn('NoNewPrivs', daemon.refusal(self.paths, self.proc, 7000))

    def test_what_cannot_be_read_is_refused(self):
        relayd_process(self.paths)
        (self.paths.proc_root / 'self' / 'status').unlink()
        self.assertIn('process status', daemon.refusal(self.paths, self.proc, 7000))
        proc_self_status(self.paths)
        self.assertIn('process tree', daemon.refusal(self.paths, self.proc, 7123))

    def test_main_refuses_with_exit_3_logs_it_and_takes_no_lock(self):
        relayd_process(self.paths, parent_exe=make_engine_exe(self.paths))
        err = io.StringIO()
        code = daemon.main([], paths=self.paths, overrides=fake_parts(), environ={}, stderr=err)
        self.assertEqual(code, daemon.EXIT_REFUSED)
        self.assertIn('refuses to run here', err.getvalue())
        self.assertIn('relayd refuses to run: it was started from inside a Claude Code session', self.log_text())
        self.assertFalse(self.paths.lock_file.exists())
        self.assertFalse(self.paths.api_socket.exists())


# ---- step 3: the lock -----------------------------------------------------------------------------

class LockTests(TempCase):
    def test_one_holder_at_a_time(self):
        first = daemon.take_lock(self.paths)
        self.assertIsNotNone(first)
        try:
            self.assertIsNone(daemon.take_lock(self.paths))
            self.assertEqual(self.paths.lock_file.read_text(), f'{os.getpid()}\n')
            self.assertEqual(stat.S_IMODE(self.paths.lock_file.stat().st_mode), 0o600)
            self.assertEqual(stat.S_IMODE(self.paths.relay_runtime.stat().st_mode), 0o700)
        finally:
            os.close(first)
        again = daemon.take_lock(self.paths)
        self.assertIsNotNone(again)
        os.close(again)

    def test_a_held_lock_means_already_running_and_nothing_is_touched(self):
        relayd_process(self.paths)
        held = daemon.take_lock(self.paths)
        make_file(self.paths.api_socket, 'stale')
        out = io.StringIO()
        try:
            code = daemon.main([], paths=self.paths, overrides=fake_parts(), environ={}, stdout=out)
        finally:
            os.close(held)
        self.assertEqual(code, EXIT_OK)
        self.assertIn('already running', out.getvalue())
        self.assertEqual(self.paths.api_socket.read_text(), 'stale')      # only the lock holder may remove it
        self.assertIn('another relayd holds the lock', self.log_text())

    def test_an_unsafe_runtime_directory_is_refused(self):
        elsewhere = Path(self._tmp.name) / 'elsewhere'
        elsewhere.mkdir()
        self.paths.relay_runtime.symlink_to(elsewhere)
        with self.assertRaises(PermissionError):
            daemon.take_lock(self.paths)
        relayd_process(self.paths)
        self.assertEqual(daemon.main([], paths=self.paths, overrides=fake_parts(), environ={},
                                     stderr=io.StringIO()), EXIT_UNAVAILABLE)


# ---- logging --------------------------------------------------------------------------------------

class LoggingTests(TempCase):
    def test_relayd_log_rotates_daily_and_keeps_14(self):
        undo = daemon.setup_logging(self.paths)
        try:
            [handler] = [h for h in logging.getLogger('spark_agent_relay').handlers
                         if isinstance(h, logging.handlers.TimedRotatingFileHandler)]
            self.assertEqual((handler.when, handler.backupCount), ('MIDNIGHT', 14))
            logging.getLogger('spark_agent_relay.service').info('pair %s created', '7f3a')
            handler.flush()
        finally:
            undo()
        path = self.paths.logs_dir / 'relayd.log'
        self.assertIn('pair 7f3a created', path.read_text())
        self.assertEqual(stat.S_IMODE(path.stat().st_mode), 0o600)
        self.assertEqual(stat.S_IMODE(self.paths.logs_dir.stat().st_mode), 0o700)
        self.assertNotIn(handler, logging.getLogger('spark_agent_relay').handlers)

    def test_an_unusable_log_folder_falls_back_to_stderr(self):
        self.paths.state_dir.rmdir()
        make_file(self.paths.state_dir, 'not a folder')
        with contextlib.redirect_stderr(io.StringIO()) as err:
            undo = daemon.setup_logging(self.paths)
            try:
                kinds = [type(h) for h in logging.getLogger('spark_agent_relay').handlers]
                self.assertIn(logging.StreamHandler, kinds)
            finally:
                undo()
        self.assertIn('cannot write relayd.log (FileExistsError); logging to stderr', err.getvalue())


# ---- build, start and stop -------------------------------------------------------------------------

class RelaydCase(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.paths = test_paths(self._tmp.name)
        self.lock = daemon.take_lock(self.paths)
        self.relay = None

    async def asyncTearDown(self):
        if self.relay is not None:
            await self.relay.stop()
        os.close(self.lock)
        self._tmp.cleanup()

    async def start(self, **extra):
        self.parts = fake_parts(**extra)
        self.relay = daemon.build(self.paths, overrides=self.parts)
        await self.relay.start()
        return self.relay

    async def api(self, op, payload=WHOAMI):
        status, answer = await api_request(self.paths.api_socket, 'POST', f'/v1/{op}', payload)
        self.assertEqual(status, 200)
        return answer


class StartStopTests(RelaydCase):
    async def test_full_start_and_clean_stop(self):
        make_file(self.paths.api_socket, 'left over by a crashed relayd')
        relay = await self.start()
        info = self.paths.api_socket.lstat()
        self.assertTrue(stat.S_ISSOCK(info.st_mode))
        self.assertEqual(stat.S_IMODE(info.st_mode), 0o600)
        self.assertTrue(self.parts['claude'].started and self.parts['codex'].started)

        _status, pong = await api_request(self.paths.api_socket, 'GET', '/v1/ping')
        self.assertEqual((pong['result'], pong['data']), ('pong', {'version': VERSION, 'degraded': None}))
        answer = await self.api('whoami')
        self.assertEqual((answer['exit'], answer['result']), (EXIT_OK, 'whoami'))
        self.assertEqual(self.parts['identity'].calls, [(os.getpid(), 'whoami')])

        status, body = await board_get(relay.board_address, '/status.json')
        self.assertEqual(status, 200)
        snapshot = json.loads(body)
        self.assertEqual(snapshot['relay']['version'], VERSION)
        self.assertNotIn('claude_sessions', snapshot)
        self.assertNotIn('codex_tasks', snapshot)
        self.assertNotIn('Claude login work', json.dumps(snapshot))
        status, _ = await board_get(relay.board_address, '/status.json', host=f'127.0.0.1:{relay.board_address[1]}')
        self.assertEqual(status, 421)                           # only 127.0.0.1:7789 / localhost:7789

        await relay.stop()
        self.relay = None
        self.assertFalse(self.paths.api_socket.exists())
        self.assertTrue(self.parts['claude'].stopped and self.parts['codex'].stopped)
        self.assertTrue(relay.events.closed)
        with self.assertRaises(OSError):
            await asyncio.open_connection(*relay.board_address)
        await relay.stop()                                      # twice is fine

    async def test_wiring_of_the_service(self):
        relay = await self.start()
        self.assertEqual(self.parts['claude'].on_native_reply, relay.service.on_native_reply)
        self.assertEqual(self.parts['claude'].on_receipt, relay.dispatcher.on_receipt)     # late Claude receipts
        self.assertEqual(relay.service.on_change, relay.events.publish)
        self.assertIs(relay.service.notifier, self.parts['notifier'])
        self.assertIs(relay.transports[Side.CODEX], self.parts['codex'])
        self.assertIsNone(relay.service.degraded)

    async def test_the_service_counts_open_board_streams_live(self):
        # A newly connected board tab gets a fresh Codex list at the next upkeep tick.
        relay = await self.start()
        self.assertIsNotNone(relay.service.viewers)
        self.assertEqual(relay.service.viewers(), 0)
        first, second = relay.events.subscribe(), relay.events.subscribe()
        self.assertEqual(relay.service.viewers(), 2)
        relay.events.unsubscribe(first)
        self.assertEqual(relay.service.viewers(), 1)
        relay.events.unsubscribe(second)
        self.assertEqual(relay.service.viewers(), relay.events.stream_count)

    def journal_before_the_restart(self):
        """A pair whose first message was delivered, a second one cut off mid-write and a third still waiting."""
        store = Store(self.paths)
        store.open()
        pair = store.create_pair(new_pair(claude_id=CLAUDE_ID, codex_id=CODEX_ID), None)
        first, cut, waiting = (store.accept(new_message(pair, Side.CLAUDE, f'Message {n} for the Codex task.'))
                               for n in (1, 2, 3))
        store.set_state(first.id, MsgState.DELIVERED)
        store.set_state(cut.id, MsgState.DISPATCHING, info={'target': CODEX_ID})
        return pair, cut, waiting

    async def until(self, check, what):
        for _ in range(300):
            if check():
                return
            await asyncio.sleep(0.01)
        self.fail(f'timed out waiting for {what}')

    async def test_recovery_runs_after_the_transports_start_and_before_the_api_binds(self):
        pair, cut, waiting = self.journal_before_the_restart()
        order = []
        codex = FakeCodexTransport()
        codex.start = lambda: order.append('codex started') or asyncio.sleep(0)
        self.parts = fake_parts(codex=codex)
        relay = self.relay = daemon.build(self.paths, overrides=self.parts)
        recover = relay.dispatcher.recover
        relay.dispatcher.recover = lambda: order.append(('recover', self.paths.api_socket.exists())) or recover()
        await relay.start()
        self.assertEqual(order, ['codex started', ('recover', False)])
        messages = relay.service.store.messages
        self.assertEqual((messages[cut.id].state, messages[waiting.id].state), (MsgState.UNCERTAIN, MsgState.FAILED))

    async def test_nothing_from_before_the_restart_is_sent_again_and_the_sender_is_told(self):
        pair, cut, waiting = self.journal_before_the_restart()
        relay = await self.start()
        claude = self.parts['claude']
        await self.until(lambda: len(claude.sent) == 2, 'two restart notes to the Claude session')
        self.assertEqual(self.parts['codex'].sent, [])
        self.assertIn('Your message #2 to Codex task "Codex task" may or may not have arrived', claude.sent[0][2])
        self.assertIn('Your message #3 to Codex task "Codex task" was not delivered because Spark Agent Relay restarted',
                      claude.sent[1][2])
        self.assertEqual(relay.service.store.pairs[pair.id].state, 'active')

    async def test_a_first_message_lost_at_a_restart_ends_the_pair(self):
        store = Store(self.paths)
        store.open()
        pair = store.create_pair(new_pair(claude_id=CLAUDE_ID, codex_id=CODEX_ID), None)
        store.accept(new_message(pair, Side.CLAUDE))
        relay = await self.start()
        pair = relay.service.store.pairs[pair.id]
        self.assertEqual((pair.state, pair.ended_by), ('ended', 'relay'))
        claude = self.parts['claude']
        await self.until(lambda: claude.sent, 'the end note to the starter')
        self.assertIn('Spark Agent Relay ended the conversation: your first message #1 was not delivered', claude.sent[0][2])
        self.assertEqual(self.parts['codex'].sent, [])

    async def test_the_tick_loop_runs_service_upkeep(self):
        events = CountingEvents()
        await self.start(tick_s=0.01, events=events)
        for _ in range(300):
            if len(self.parts['codex'].tasks_calls) >= 2:
                break
            await asyncio.sleep(0.01)
        self.assertGreaterEqual(len(self.parts['codex'].tasks_calls), 2)     # tick() refreshes the Codex list
        self.assertGreater(events.published, 0)
        self.assertTrue(self.paths.cache_file.exists())                    # tick() writes pairs.json

    async def test_api_changes_publish_to_the_board(self):
        events = CountingEvents()
        await self.start(events=events)
        before = events.published
        answer = await self.api('admin', {'req_id': 'r-1', 'args': {'action': 'pause'}})
        self.assertEqual(answer['result'], 'paused')
        self.assertGreater(events.published, before)

    async def test_a_busy_board_port_is_logged_not_fatal(self):
        taken = socket.socket()
        taken.bind(('127.0.0.1', 0))
        taken.listen(1)
        try:
            with self.assertLogs('spark_agent_relay.daemon', 'ERROR') as logs:
                relay = await self.start(board_port=taken.getsockname()[1])
            self.assertIn('status board not started', '\n'.join(logs.output))
            self.assertIsNone(relay.board_address)
            self.assertEqual((await self.api('whoami'))['result'], 'whoami')
        finally:
            taken.close()

    async def test_the_board_is_retried_at_each_tick_until_the_port_is_free(self):
        taken = socket.socket()
        taken.bind(('127.0.0.1', 0))
        taken.listen(1)
        port = taken.getsockname()[1]
        try:
            with self.assertLogs('spark_agent_relay.daemon', 'INFO') as logs:
                relay = await self.start(board_port=port, tick_s=0.01)
                await asyncio.sleep(0.2)                       # about 20 ticks while the port is held
                self.assertIsNone(relay.board_address)
                taken.close()                                  # the user stops whatever held it
                for _ in range(300):
                    if relay.board_address:
                        break
                    await asyncio.sleep(0.01)
        finally:
            taken.close()
        self.assertEqual(relay.board_address, ('127.0.0.1', port))
        text = '\n'.join(logs.output)
        self.assertEqual(text.count('status board not started'), 1, text)     # logged once, not per tick
        self.assertIn(f'status board up on 127.0.0.1:{port}', text)
        status, body = await board_get(relay.board_address, '/status.json')
        self.assertEqual((status, json.loads(body)['relay']['version']), (200, VERSION))
        status, line = await board_first_event(relay.board_address)     # the failed tries did not close it
        self.assertEqual(status, 200)
        self.assertTrue(line.startswith(b'data: '), line)

    async def test_unknown_overrides_are_rejected(self):
        with self.assertRaises(ValueError):
            daemon.build(self.paths, overrides={'claud': FakeClaudeTransport()})

    async def test_run_serves_until_stopped(self):
        parts = fake_parts()
        stop = asyncio.Event()
        task = asyncio.create_task(daemon.run(self.paths, overrides=parts, stop=stop, signals=False))
        for _ in range(500):
            if self.paths.api_socket.exists():
                break
            await asyncio.sleep(0.01)
        self.assertEqual((await self.api('whoami'))['result'], 'whoami')
        stop.set()
        await asyncio.wait_for(task, 10)
        self.assertFalse(self.paths.api_socket.exists())
        self.assertTrue(parts['claude'].stopped and parts['codex'].stopped)


class RealWiringTests(RelaydCase):
    async def test_the_real_parts_are_wired_and_bind_only_temp_sockets(self):
        relay = daemon.build(self.paths, overrides={'board_port': 0, 'notifier': lambda title, body: None})
        self.relay = relay
        claude, codex = relay.transports[Side.CLAUDE], relay.transports[Side.CODEX]
        self.assertIsInstance(claude, ClaudeTransport)
        self.assertIsInstance(codex, CodexTransport)
        self.assertIsInstance(relay.resolver, IdentityResolver)
        self.assertEqual(claude.on_native_reply, relay.service.on_native_reply)
        await relay.start()
        info = self.paths.reply_socket.lstat()
        self.assertTrue(stat.S_ISSOCK(info.st_mode))
        self.assertEqual(stat.S_IMODE(info.st_mode), 0o600)
        self.assertFalse(codex.version_status()['reachable'])           # no Codex Desktop in the temp tree
        # This test process is not in the fake /proc: the real identity check refuses it.
        answer = await self.api('whoami')
        self.assertEqual(answer['exit'], EXIT_NOT_ALLOWED)
        # A late receipt from the real Claude transport reaches the dispatcher.
        store = relay.service.store
        pair = store.create_pair(new_pair(claude_id=CLAUDE_ID, codex_id=CODEX_ID), None)
        msg = store.accept(new_message(pair, Side.CODEX))
        store.set_state(msg.id, MsgState.HELD)
        claude.on_receipt(msg.id, MsgState.DELIVERED)
        self.assertEqual(store.messages[msg.id].state, MsgState.DELIVERED)
        await relay.stop()
        self.relay = None
        self.assertFalse(self.paths.reply_socket.exists())
        self.assertFalse(self.paths.api_socket.exists())


# ---- desktop notifications (The user can switch them off) -----------------------------------

class NotificationSwitchTests(RelaydCase):
    def flag(self):
        return self.paths.state_dir / 'notifications-off'

    async def test_the_off_switch_file_is_read_at_every_notification(self):
        sent = []
        notify = daemon.gated_notifier(self.paths, send=lambda title, body: sent.append(title))
        notify('Spark Agent Relay: new conversation', 'a · b')
        self.flag().write_text('')
        notify('Spark Agent Relay: conversation ended', 'a · b')
        self.flag().unlink()
        notify('Spark Agent Relay: new conversation', 'c · d')
        self.assertEqual(sent, ['Spark Agent Relay: new conversation', 'Spark Agent Relay: new conversation'])

    async def test_the_real_notifier_honours_the_off_switch_without_a_restart(self):
        parts = fake_parts()
        del parts['notifier'], parts['pid']                    # the production notifier
        relay = daemon.build(self.paths, overrides=parts)
        with mock.patch.object(daemon.subprocess, 'Popen') as popen:
            self.flag().write_text('')
            relay.service.notifier('Spark Agent Relay: new conversation', 'a · b')
            self.assertEqual(popen.call_count, 0)
            self.flag().unlink()
            relay.service.notifier('Spark Agent Relay: new conversation', 'a · b')
        self.assertEqual(popen.call_count, 1)
        self.assertEqual(popen.call_args.args[0][:2], ['notify-send', '--app-name=Spark Agent Relay'])


# ---- degraded mode --------------------------------------------------------------------------------

class DegradedTests(RelaydCase):
    async def test_a_corrupt_journal_gives_a_degraded_relay(self):
        pair_id = corrupt_journal(self.paths)
        with self.assertLogs('spark_agent_relay.daemon', 'ERROR'):
            relay = await self.start()
        short = pair_id.replace('-', '')[:4]
        self.assertTrue(relay.service.degraded.startswith(f'journal of pair {short}: line 1 is not a JSON object. '),
                        relay.service.degraded)
        self.assertNotIn(pair_id, relay.service.degraded)
        self.assertFalse(self.parts['claude'].started or self.parts['codex'].started)

        for op in ('whoami', 'send', 'admin'):
            answer = await self.api(op, {'req_id': 'r-' + op, 'args': {'body': 'hello', 'action': 'list'}})
            self.assertEqual((answer['exit'], answer['result']), (EXIT_UNAVAILABLE, 'degraded'))
            self.assertIn(f'journal of pair {short}', answer['text'])
            self.assertTrue(answer['text'].splitlines()[-1].startswith('NEXT: '))
        self.assertEqual(self.parts['identity'].calls, [])               # nothing to attribute

        _status, pong = await api_request(self.paths.api_socket, 'GET', '/v1/ping')
        self.assertEqual((pong['result'], pong['data']['degraded']), ('pong', relay.service.degraded))
        status, body = await board_get(relay.board_address, '/status.json')
        snapshot = json.loads(body)
        self.assertEqual((status, snapshot['relay']['degraded']), (200, relay.service.degraded))
        self.assertEqual(set(snapshot), {'relay', 'claude_inbox', 'codex', 'pairs'})
        self.assertEqual(snapshot['codex'], {'reachable': False, 'warning': 'not checked while Spark Agent Relay is degraded'})
        self.assertEqual(snapshot['claude_inbox']['configured'], 'unknown')
        self.assertNotIn(pair_id, body.decode())

    async def test_an_unusable_state_folder_gives_a_degraded_relay(self):
        self.paths.state_dir.rmdir()
        make_file(self.paths.state_dir, 'not a folder')
        with mock.patch.object(daemon, 'STORE_RETRY_S', 0), self.assertLogs('spark_agent_relay.daemon', 'ERROR'):
            relay = await self.start()
        self.assertIn('state folder is not usable', relay.service.degraded)
        self.assertIn(f'EEXIST: File exists ({self.paths.state_dir})', relay.service.degraded)
        answer = await self.api('status')
        self.assertEqual(answer['exit'], EXIT_UNAVAILABLE)

    async def test_a_brief_disk_error_at_start_is_retried_not_degraded(self):
        full = OSError(errno.ENOSPC, 'No space left on device')
        with mock.patch.object(daemon, 'STORE_RETRY_S', 0), \
                mock.patch.object(daemon, '_write_check', side_effect=[full, None]) as check, \
                self.assertLogs('spark_agent_relay.daemon', 'WARNING') as logs:
            relay = await self.start()
        self.assertEqual(check.call_count, 2)
        self.assertIsNone(relay.service.degraded)
        self.assertIn('ENOSPC', '\n'.join(logs.output))
        self.assertEqual((await self.api('whoami'))['result'], 'whoami')

    async def test_a_lasting_disk_error_names_the_cause_and_how_to_restart(self):
        full = OSError(errno.ENOSPC, 'No space left on device')
        with mock.patch.object(daemon, 'STORE_RETRY_S', 0), \
                mock.patch.object(daemon, '_write_check', side_effect=full) as check, \
                self.assertLogs('spark_agent_relay.daemon', 'WARNING') as logs:
            relay = await self.start()
        self.assertEqual(check.call_count, daemon.STORE_OPEN_TRIES)
        reason = relay.service.degraded
        self.assertIn(f'writing a test file in {self.paths.journal_dir} failed', reason)
        self.assertIn('ENOSPC: No space left on device', reason)
        self.assertIn('the disk is full', reason)
        self.assertIn('systemctl --user stop spark-agent-relay', reason)
        self.assertIn('the next spark-agent-relay call', reason)
        self.assertIn('ENOSPC', '\n'.join(logs.output))
        answer = await self.api('send', {'req_id': 'r-1', 'args': {'body': 'hello'}})
        self.assertEqual(answer['exit'], EXIT_UNAVAILABLE)
        self.assertIn('ENOSPC', answer['text'])
        self.assertIn('systemctl --user stop spark-agent-relay', answer['text'])
        self.assertIn('do not restart', answer['text'].splitlines()[-1])
        status, body = await board_get(relay.board_address, '/status.json')
        self.assertIn('systemctl --user stop spark-agent-relay', json.loads(body)['relay']['degraded'])

    async def test_a_corrupt_journal_is_not_retried(self):
        corrupt_journal(self.paths)
        with mock.patch.object(daemon, '_write_check') as check, self.assertLogs('spark_agent_relay.daemon', 'ERROR'):
            relay = await self.start()
        self.assertEqual(check.call_count, 0)
        self.assertIn('systemctl --user stop spark-agent-relay', relay.service.degraded)


# ---- main(): signals ------------------------------------------------------------------------------

class SignalTests(TempCase):
    def test_sigterm_stops_relayd_cleanly(self):
        relayd_process(self.paths)
        make_file(self.paths.api_socket, 'left over')
        cli = load_cli_module('spark_agent_relay_cli_daemon_test')
        seen = {}

        def poke():
            deadline = time.monotonic() + 10
            while time.monotonic() < deadline and not seen.get('ping'):
                seen['ping'] = cli.ping(str(self.paths.api_socket))
                time.sleep(0.05)
            os.kill(os.getpid(), signal.SIGTERM)

        def not_ready(signum, frame):
            raise RuntimeError('SIGTERM arrived before relayd installed its handler')
        previous = signal.signal(signal.SIGTERM, not_ready)
        helper = threading.Thread(target=poke)
        try:
            helper.start()
            code = daemon.main(['--foreground'], paths=self.paths, overrides=fake_parts(), environ={})
        finally:
            helper.join()
            signal.signal(signal.SIGTERM, previous)
        self.assertTrue(seen['ping'])
        self.assertEqual(code, EXIT_OK)
        self.assertFalse(self.paths.api_socket.exists())
        log_text = self.log_text()
        self.assertIn(f'relayd {VERSION} up', log_text)
        self.assertIn('relayd stopped', log_text)
        lock = daemon.take_lock(self.paths)                  # released
        self.assertIsNotNone(lock)
        os.close(lock)


# ---- --diagnose -----------------------------------------------------------------------------------

class DiagnoseTests(TempCase):
    KEYS = ['relay_version', 'python', 'aiohttp', 'relay', 'state_dir', 'journals', 'paused',
            'claude_engine_versions', 'claude_sessions', 'claude_inbox', 'codex_reachable', 'codex_installed',
            'codex_last_verified', 'codex_warning', 'codex_held_tasks', 'codex_queueable_tasks',
            'antigravity_helper', 'antigravity_sessions', 'desktop_notifications']

    def parts(self):
        parts = fake_parts()
        parts['discovery'].sessions.append(claude_session(title='Second session', pid=4343))
        parts['codex'].task_list.append(codex_task(title='Closed task', held=False))
        return parts

    def test_diagnose_unset_inbox_depends_on_mode(self):
        parts = self.parts()
        parts['discovery'].policy = {'value': 'hold', 'source': 'default'}
        out = io.StringIO()
        self.assertEqual(daemon.main(['--diagnose'], paths=self.paths, overrides=parts,
                                     environ={}, stdout=out), EXIT_OK)
        self.assertIn('claude_inbox: depends on session permission mode', out.getvalue())

    def test_diagnose_prints_a_read_only_report(self):
        out = io.StringIO()
        code = daemon.main(['--diagnose'], paths=self.paths, overrides=self.parts(), environ={}, stdout=out)
        self.assertEqual(code, EXIT_OK)
        lines = dict(line.split(': ', 1) for line in out.getvalue().splitlines())
        self.assertEqual(list(lines), self.KEYS)
        self.assertEqual(lines['relay'], 'not running')
        self.assertEqual((lines['claude_sessions'], lines['codex_held_tasks']), ('2', '1'))
        self.assertEqual(lines['claude_engine_versions'], '2.1.288')
        self.assertTrue(lines['claude_inbox'].startswith('accept (source: user)'))
        self.assertEqual((lines['codex_reachable'], lines['codex_installed']), ('True', '26.930.61225'))
        self.assertEqual(lines['state_dir'], str(self.paths.state_dir))
        flag = self.paths.state_dir / 'notifications-off'
        self.assertEqual(lines['desktop_notifications'], f'on (create {flag} to switch them off)')
        # read-only: no lock, no log, no journal folder, no socket
        for path in (self.paths.lock_file, self.paths.logs_dir, self.paths.journal_dir, self.paths.api_socket):
            self.assertFalse(path.exists(), path)

    def test_diagnose_shows_notifications_switched_off(self):
        flag = make_file(self.paths.state_dir / 'notifications-off', '')
        out = io.StringIO()
        daemon.main(['--diagnose'], paths=self.paths, overrides=self.parts(), environ={}, stdout=out)
        lines = dict(line.split(': ', 1) for line in out.getvalue().splitlines())
        self.assertEqual(lines['desktop_notifications'], f'off ({flag} exists)')

    def test_diagnose_sees_a_running_relay(self):
        async def scenario():
            lock = daemon.take_lock(self.paths)
            relay = daemon.build(self.paths, overrides=fake_parts())
            await relay.start()
            try:
                return await daemon.diagnose(self.paths, overrides=self.parts())
            finally:
                await relay.stop()
                os.close(lock)
        report = asyncio.run(scenario())
        self.assertEqual(report['relay'], 'running')
        self.assertEqual(report['journals'], 0)

    def test_diagnose_names_a_degraded_relay(self):
        corrupt_journal(self.paths)

        async def scenario():
            lock = daemon.take_lock(self.paths)
            relay = daemon.build(self.paths, overrides=fake_parts())
            await relay.start()
            try:
                return await daemon.diagnose(self.paths, overrides=self.parts())
            finally:
                await relay.stop()
                os.close(lock)
        with self.assertLogs('spark_agent_relay.daemon', 'ERROR'):
            report = asyncio.run(scenario())
        self.assertTrue(report['relay'].startswith('running (degraded: journal of pair '), report['relay'])
        self.assertEqual(report['journals'], 1)


class ScriptTests(unittest.TestCase):
    def test_python_m_spark_agent_relay_daemon_runs_main(self):
        # HOME is a temp folder; aiohttp may live in the user's site-packages, so name that folder.
        with tempfile.TemporaryDirectory() as home:
            env = {'PATH': '/usr/bin:/bin', 'HOME': home, 'PYTHONDONTWRITEBYTECODE': '1',
                   'PYTHONPATH': site.getusersitepackages()}
            done = subprocess.run([sys.executable, '-m', 'spark_agent_relay.daemon', '--help'], cwd=ROOT, capture_output=True,
                                  text=True, timeout=60, env=env)
        self.assertEqual(done.returncode, 0, done.stderr)
        self.assertIn('--diagnose', done.stdout)
        self.assertIn('--foreground', done.stdout)


if __name__ == '__main__':
    unittest.main()
