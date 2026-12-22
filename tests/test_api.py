"""Tests for spark_session_relay.api: the agent API on a real temporary unix socket.

A stub service and a stub identity resolver stand in for the relay. The client is this
test process, so the API must report os.getpid() as the caller (SO_PEERCRED).
"""
import asyncio
import os
import stat
import tempfile
import unittest
from unittest.mock import patch
from pathlib import Path

from spark_session_relay import api, texts
from spark_session_relay.config import EXIT_NOT_ALLOWED, EXIT_OK, EXIT_RULES, EXIT_UNAVAILABLE, VERSION
from spark_session_relay.identity import SANDBOX_TEXT, IdentityError, IdentityUnavailable
from spark_session_relay.model import Caller, Side
from spark_session_relay.service import Result
from tests.fakes import StubIdentity, api_request

CLAUDE_ID = 'local_6f1c2d3e-4a5b-4c6d-8e7f-001122334455'
CALLER = Caller(Side.CLAUDE, CLAUDE_ID, 'Claude login work', 0)
DELIVERED = Result(EXIT_OK, 'delivered', 'Message #1 delivered.\nNEXT: end your turn.', {'seq': 1})


class StubService:
    """Records every handle() call and answers `result`, or raises `error`."""

    def __init__(self):
        self.calls = []
        self.result = DELIVERED
        self.error = None
        self.degraded = None

    async def handle(self, caller, op, args, req_id):
        self.calls.append((caller, op, args, req_id))
        if self.error is not None:
            raise self.error
        return self.result


class ApiCase(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.path = Path(self._tmp.name) / 'spark-session-relay' / 'api.sock'
        self.service = StubService()
        self.identity = StubIdentity(CALLER)
        self.changes = []
        app = api.build_api_app(self.service, self.identity, on_change=lambda: self.changes.append(1))
        self.runner = await api.start_api(app, self.path)

    async def asyncTearDown(self):
        await self.runner.cleanup()
        self._tmp.cleanup()

    async def post(self, op, payload=None, *, raw=None):
        status, answer = await api_request(self.path, 'POST', f'/v1/{op}', payload, raw=raw)
        self.assertEqual(status, 200, answer)
        self.assertEqual(set(answer), {'exit', 'result', 'text', 'data'})
        self.assertIn('NEXT: ', answer['text'].splitlines()[-1])     # identity texts carry it inline (T7)
        return answer


class RoutingTests(ApiCase):
    async def test_post_reaches_the_service_with_the_peer_pid_and_the_args(self):
        answer = await self.post('send', {'req_id': 'r-1', 'args': {'body': 'hello partner'}})
        self.assertEqual(answer, {'exit': EXIT_OK, 'result': 'delivered', 'text': DELIVERED.text, 'data': {'seq': 1}})
        self.assertEqual(self.identity.calls, [(os.getpid(), 'send')])
        [(caller, op, args, req_id)] = self.service.calls
        self.assertEqual((caller.side, caller.endpoint_id, caller.pid), (Side.CLAUDE, CLAUDE_ID, os.getpid()))
        self.assertEqual((op, args, req_id), ('send', {'body': 'hello partner'}, 'r-1'))

    async def test_the_op_comes_from_the_path(self):
        for op in ('whoami', 'admin', 'no-such-op'):
            await self.post(op, {'req_id': None, 'args': {}})
        self.assertEqual([c[1] for c in self.service.calls], ['whoami', 'admin', 'no-such-op'])
        self.assertEqual([c[1] for c in self.identity.calls], ['whoami', 'admin', 'no-such-op'])
        self.assertIsNone(self.service.calls[1][0].side)          # admin: any same-user caller

    async def test_missing_args_and_req_id_mean_none(self):
        await self.post('status', raw=b'')
        await self.post('status', {})
        self.assertEqual([(c[2], c[3]) for c in self.service.calls], [({}, None), ({}, None)])

    async def test_unicode_survives_both_ways(self):
        self.service.result = Result(EXIT_OK, 'delivered', 'Zugestellt — 完了.\nNEXT: END YOUR TURN NOW.', {})
        answer = await self.post('send', {'req_id': 'r-2', 'args': {'body': 'naïve — 日本語'}})
        self.assertEqual(self.service.calls[0][2], {'body': 'naïve — 日本語'})
        self.assertEqual(answer['text'], 'Zugestellt — 完了.\nNEXT: END YOUR TURN NOW.')

    async def test_ping_answers_without_identity(self):
        status, answer = await api_request(self.path, 'GET', '/v1/ping')
        self.assertEqual(status, 200)
        self.assertEqual(answer, {'exit': 0, 'result': 'pong', 'text': 'relay up',
                                  'data': {'version': VERSION, 'degraded': None}})
        self.assertEqual((self.identity.calls, self.service.calls), ([], []))

    async def test_ping_reports_a_degraded_relay(self):
        self.service.degraded = 'journal of pair 7f3a: line 2 is not a JSON object'
        _status, answer = await api_request(self.path, 'GET', '/v1/ping')
        self.assertEqual((answer['result'], answer['data']['degraded']),
                         ('pong', 'journal of pair 7f3a: line 2 is not a JSON object'))

    async def test_other_paths_and_methods_still_answer_json(self):
        for method, url in (('GET', '/v1/send'), ('POST', '/v2/send'), ('GET', '/'), ('PUT', '/v1/send'),
                            ('DELETE', '/v1/ping')):
            status, answer = await api_request(self.path, method, url, raw=b'{}')
            self.assertEqual(status, 200, (method, url))
            self.assertEqual((answer['exit'], answer['result']), (EXIT_RULES, 'usage'), (method, url))
            self.assertTrue(answer['text'].splitlines()[-1].startswith('NEXT: '))
        self.assertEqual(self.service.calls, [])

    async def test_the_socket_is_private(self):
        info = self.path.lstat()
        self.assertTrue(stat.S_ISSOCK(info.st_mode))
        self.assertEqual(stat.S_IMODE(info.st_mode), 0o600)
        self.assertEqual(stat.S_IMODE(self.path.parent.lstat().st_mode), 0o700)


class MalformedTests(ApiCase):
    async def test_malformed_requests_get_exit_2_and_reach_nobody(self):
        for raw in (b'not json', b'[1, 2]', b'"text"', b'{"args": [1]}', b'{"args": "x"}', b'{"req_id": 5}',
                    b'{"req_id": "' + b'r' * 300 + b'"}', b'\xff\xfe\x00', b'[' * 100000):
            answer = await self.post('send', raw=raw)
            self.assertEqual((answer['exit'], answer['result']), (EXIT_RULES, 'usage'), raw[:20])
        self.assertEqual((self.identity.calls, self.service.calls, self.changes), ([], [], []))

    async def test_an_oversized_body_gets_exit_2(self):
        answer = await self.post('send', {'req_id': 'r-3', 'args': {'body': 'x' * (api.BODY_MAX + 10)}})
        self.assertEqual((answer['exit'], answer['result']), (EXIT_RULES, 'too_large'))
        self.assertIn('512 KiB', answer['text'])
        self.assertEqual(self.service.calls, [])
        answer = await self.post('send', {'req_id': 'r-4', 'args': {'body': 'x' * 1000}})
        self.assertEqual(answer['result'], 'delivered')                 # the server is still fine

    async def test_a_body_just_under_the_limit_is_read(self):
        body = 'y' * (api.BODY_MAX - 200)
        await self.post('send', {'req_id': 'r-5', 'args': {'body': body}})
        self.assertEqual(self.service.calls[0][2]['body'], body)


class RefusalTests(ApiCase):
    async def test_temporary_index_failure_retries_identity_only(self):
        with patch.object(self.identity, 'resolve', side_effect=[IdentityUnavailable(), CALLER]) as resolve:
            answer = await self.post('send', {'args': {'body': 'one copy'}})
        self.assertEqual(resolve.call_count, 2)
        self.assertEqual(answer['exit'], EXIT_OK)
        self.assertEqual(len(self.service.calls), 1)

    async def test_persistent_index_failure_is_retryable_and_fails_closed(self):
        self.identity.error = IdentityUnavailable()
        answer = await self.post('receive', {'args': {'ref': 'aaaa#1'}})
        self.assertEqual(len(self.identity.calls), 2)
        self.assertEqual((answer['exit'], answer['result']), (EXIT_UNAVAILABLE, 'unavailable'))
        self.assertEqual((self.service.calls, self.changes), ([], []))

    async def test_identity_refusal_is_exit_6(self):
        self.identity.error = IdentityError(SANDBOX_TEXT)
        answer = await self.post('send', {'req_id': 'r-6', 'args': {'body': 'hi there'}})
        self.assertEqual(answer, {'exit': EXIT_NOT_ALLOWED, 'result': 'not_allowed', 'text': SANDBOX_TEXT, 'data': {}})
        self.assertEqual((self.service.calls, self.changes), ([], []))

    async def test_an_unexpected_service_error_is_exit_5_and_logs_no_content(self):
        self.service.error = RuntimeError('SECRET BODY TEXT')
        with self.assertLogs('spark_session_relay.api', 'ERROR') as logs:
            answer = await self.post('send', {'req_id': 'r-7', 'args': {'body': 'SECRET BODY TEXT'}})
        self.assertEqual(answer, {'exit': EXIT_UNAVAILABLE, 'result': 'error', 'text': texts.internal_error(),
                                  'data': {}})
        logged = '\n'.join(logs.output)
        self.assertIn('RuntimeError', logged)
        self.assertNotIn('SECRET', logged)

    async def test_a_resolver_crash_is_exit_5(self):
        self.identity.error = KeyError('boom')
        with self.assertLogs('spark_session_relay.api', 'ERROR'):
            answer = await self.post('whoami', {'req_id': None, 'args': {}})
        self.assertEqual((answer['exit'], answer['result']), (EXIT_UNAVAILABLE, 'error'))
        self.assertEqual(self.service.calls, [])

    async def test_a_result_that_is_not_json_safe_is_exit_5(self):
        self.service.result = Result(EXIT_OK, 'delivered', 'ok\nNEXT: stop.', {'when': object()})
        with self.assertLogs('spark_session_relay.api', 'ERROR'):
            answer = await self.post('status', {'req_id': None, 'args': {}})
        self.assertEqual((answer['exit'], answer['result']), (EXIT_UNAVAILABLE, 'error'))

    async def test_requests_are_logged_without_bodies(self):
        with self.assertLogs('spark_session_relay.api', 'INFO') as logs:
            await self.post('send', {'req_id': 'r-8', 'args': {'body': 'PRIVATE WORDS'}})
        logged = '\n'.join(logs.output)
        self.assertIn('send', logged)
        self.assertIn(str(os.getpid()), logged)
        self.assertNotIn('PRIVATE', logged)


class ChangeHookTests(ApiCase):
    async def test_on_change_follows_every_mutating_op_only(self):
        for op in ('whoami', 'find', 'status'):
            await self.post(op, {'req_id': None, 'args': {}})
        self.assertEqual(self.changes, [])
        for op in ('pair', 'send', 'end', 'admin'):
            await self.post(op, {'req_id': 'r-' + op, 'args': {}})
        self.assertEqual(len(self.changes), 4)

    async def test_on_change_runs_even_when_the_op_failed(self):
        self.service.error = RuntimeError('x')
        with self.assertLogs('spark_session_relay.api', 'ERROR'):
            await self.post('send', {'req_id': 'r-9', 'args': {'body': 'x'}})
        self.assertEqual(self.changes, [1])

    async def test_a_failing_hook_does_not_change_the_answer(self):
        def broken():
            raise OSError('board gone')
        await self.runner.cleanup()
        self.runner = await api.start_api(api.build_api_app(self.service, self.identity, on_change=broken), self.path)
        with self.assertLogs('spark_session_relay.api', 'WARNING'):
            answer = await self.post('send', {'req_id': 'r-10', 'args': {'body': 'x'}})
        self.assertEqual(answer['result'], 'delivered')

    async def test_no_hook_is_fine(self):
        await self.runner.cleanup()
        self.runner = await api.start_api(api.build_api_app(self.service, self.identity), self.path)
        answer = await self.post('end', {'req_id': 'r-11', 'args': {'reason': 'done'}})
        self.assertEqual(answer['result'], 'delivered')


class ConcurrencyTests(ApiCase):
    async def test_requests_are_handled_concurrently(self):
        gate = asyncio.Event()
        seen = []

        async def slow(caller, op, args, req_id):
            seen.append(op)
            if op == 'send':
                await gate.wait()
            return DELIVERED
        self.service.handle = slow
        first = asyncio.create_task(self.post('send', {'req_id': 'r-12', 'args': {'body': 'x'}}))
        while 'send' not in seen:
            await asyncio.sleep(0.01)
        answer = await self.post('status', {'req_id': None, 'args': {}})      # not stuck behind the send
        self.assertEqual(answer['result'], 'delivered')
        gate.set()
        self.assertEqual((await first)['result'], 'delivered')


if __name__ == '__main__':
    unittest.main()
