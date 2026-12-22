"""The native Codex queue uses a subprocess pipe and verifies its receipt."""
import json
from pathlib import Path
import tempfile
import unittest

from spark_session_relay.codex.queue import NativeQueue
from spark_session_relay.model import MsgState
from spark_session_relay.transports import target_hook
from tests.fakes import test_paths
from tests.test_codex_transport import HELD, message


FAKE = '''
import json
from pathlib import Path
import sys

if sys.argv[1:] == ["queue", "--help"]:
    raise SystemExit(0)
assert sys.argv[1:] == ["app-server", "--listen", "stdio://"]
request = json.loads(sys.stdin.readline())
assert request["method"] == "initialize"
print(json.dumps({"id": request["id"], "result": {}}), flush=True)
assert json.loads(sys.stdin.readline())["method"] == "initialized"
request = json.loads(sys.stdin.readline())
assert request["method"] == "thread/queue/add"
Path(__file__ + ".received").write_text(json.dumps(request["params"]))
__REPLY__
'''


class NativeQueueTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.paths = test_paths(self.tmp.name)
        self.paths.codex_exe.parent.mkdir(parents=True, exist_ok=True)
        self.queue = NativeQueue(self.paths)

    def install(self, reply):
        self.paths.codex_exe.write_text('#!/usr/bin/python3\n' + FAKE.replace('__REPLY__', reply))
        self.paths.codex_exe.chmod(0o700)

    async def test_uses_pipe_and_checks_the_receipt(self):
        self.install('print(json.dumps({"id":request["id"],"result":{"queuedSubmission":'
                     '{"id":"item-id","clientUserMessageId":request["params"]["clientUserMessageId"]}}}),flush=True)')
        await self.queue.start()
        self.assertTrue(self.queue.supported)
        msg = message()
        targets = []
        with target_hook(targets.append):
            result = await self.queue.deliver(HELD, msg, 'A private test message')
        self.assertEqual(result.state, MsgState.DELIVERED)
        self.assertEqual(result.info['queue_id'], 'item-id')
        params = json.loads(Path(str(self.paths.codex_exe) + '.received').read_text())
        self.assertEqual(params['input'][0]['text'], 'A private test message')
        self.assertEqual(params['clientUserMessageId'], msg.uuid)
        self.assertEqual(targets, [{'target': HELD, 'transport': 'codex_queue', 'client_message_id': msg.uuid}])

    async def test_eof_after_the_write_is_uncertain(self):
        self.install('raise SystemExit(0)')
        result = await self.queue.deliver(HELD, message(), 'test')
        self.assertEqual(result.state, MsgState.UNCERTAIN)
        self.assertFalse(result.requeue)

    async def test_unknown_method_preserves_manual_collection(self):
        self.install('print(json.dumps({"id":request["id"],"error":{"code":-32601}}), flush=True)')
        await self.queue.start()
        self.assertTrue(self.queue.supported)
        result = await self.queue.deliver(HELD, message(), 'test')
        self.assertEqual((result.state, result.requeue, result.detail), (MsgState.FAILED, True, 'closed'))
        self.assertFalse(self.queue.supported)
