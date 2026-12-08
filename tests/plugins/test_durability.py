"""Execution waits for durable prefixes and fails before external dispatch."""
import asyncio
import tempfile
import unittest
from unittest.mock import patch

from pydis.plugins import Durability, JsonlPersistence
from pydis.plugins.llm import LlmResponse, MockProvider
from pydis.plugins.persistence.writer import SessionWriter
from pydis.plugins.sessions import FunctionCall, Message
from pydis.plugins.tools import ToolDefinition
from tests.plugins.test_loops import harness


class DurabilityTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        # Require boundaries to drain; the background timer cannot satisfy tests.
        timer = patch.object(SessionWriter, 'delay', 3600)
        timer.start()
        self.addCleanup(timer.stop)
        self.app = await (harness().plugin(JsonlPersistence, {'directory': directory.name})
                          .plugin(Durability).build())
        self.addAsyncCleanup(self.app.aclose)
        self.ctx = self.app.ctx
        self.session = self.app.sessions.create('test', provider='test', model='test')
        await self.ctx.persistence.save(self.session)

    def disk(self):
        return self.ctx.persistence.codec.decode(self.ctx.persistence.path('test').read_bytes()).events

    async def test_request_tool_and_next_step_wait_for_durable_history(self):
        boundaries = []
        test = self

        class Provider:
            count = 0

            async def generate(self, request):
                records = test.disk()
                test.assertTrue(any(e.type == 'request/config' for e in records))
                test.assertTrue(any(e.type == 'user/message' for e in records))
                boundaries.append('model')
                self.count += 1
                if self.count == 1:
                    return LlmResponse((FunctionCall('read-1', 'read', '{}'),))
                test.assertTrue(any(e.type == 'tool/result' for e in records))
                return LlmResponse((Message('assistant', 'done'),))

        def read(arguments):
            self.assertEqual(self.disk()[-1].type, 'tool/call')
            boundaries.append('tool')
            return 'contents'

        def pre_step(session):
            # Registered after Durability: preceding history must already be stored.
            self.assertEqual(self.disk(), tuple(session.events))

        self.ctx.on('loop/pre-step', pre_step)
        self.ctx.llm.register('test', Provider())
        self.ctx.tools.register(ToolDefinition('read', 'Read', {'type': 'object'}, read))
        self.assertEqual((await self.session.run('Read a file')).status, 'completed')
        self.assertEqual(boundaries, ['model', 'tool', 'model'])
        # Turn completion itself does not promise durable terminal records.
        self.assertNotEqual(self.disk(), tuple(self.session.events))
        await self.ctx.persistence.flush(self.session)
        self.assertEqual(self.disk(), tuple(self.session.events))

    async def test_request_flush_failure_prevents_model_dispatch(self):
        provider = MockProvider([LlmResponse((Message('assistant', 'unexpected'),))])
        self.ctx.llm.register('test', provider)
        original = JsonlPersistence.flush

        async def fail_request(persistence, session=None):
            if session is not None and session.events.latest(type='request/config') is not None:
                raise OSError('disk full')
            return await original(persistence, session)

        with patch.object(JsonlPersistence, 'flush', fail_request):
            with self.assertRaisesRegex(OSError, 'disk full'):
                await self.session.run('blocked')
        self.assertEqual(provider.requests, ())

    async def test_tool_flush_failure_prevents_tool_body(self):
        called = []
        self.ctx.tools.register(ToolDefinition('read', 'Read', {'type': 'object'}, lambda args: called.append(args) or 'bad'))
        with patch.object(JsonlPersistence, 'flush', side_effect=OSError('disk full')):
            with self.assertRaisesRegex(OSError, 'disk full'):
                await self.ctx.tools.execute(FunctionCall('read-1', 'read', '{}'), session=self.session)
        self.assertEqual(called, [])
        self.assertEqual(self.session.events[-1].type, 'tool/result')
        self.assertTrue(self.session.events[-1].data['is_error'])

    async def test_unsaved_session_fails_before_dispatch(self):
        session = self.app.sessions.create('unsaved', provider='test', model='test')
        provider = MockProvider([LlmResponse((Message('assistant', 'unexpected'),))])
        self.ctx.llm.register('test', provider)
        with self.assertRaisesRegex(ValueError, 'save or load'):
            await session.run('blocked')
        self.assertEqual(provider.requests, ())

    async def test_cancellation_from_request_hook_prevents_dispatch(self):
        provider = MockProvider([LlmResponse((Message('assistant', 'unexpected'),))])
        self.ctx.llm.register('test', provider)

        def cancel(session):
            asyncio.current_task().cancel()

        self.ctx.on('llm/request', cancel)
        with self.assertRaises(asyncio.CancelledError):
            await self.session.run('blocked')
        self.assertEqual(provider.requests, ())

    async def test_cancellation_from_tool_hook_prevents_body(self):
        called = []
        self.ctx.tools.register(ToolDefinition('read', 'Read', {'type': 'object'}, lambda args: called.append(args) or 'bad'))

        def cancel(call, session):
            asyncio.current_task().cancel()

        self.ctx.on('tools/execute', cancel)
        with self.assertRaises(asyncio.CancelledError):
            await self.ctx.tools.execute(FunctionCall('read-1', 'read', '{}'), session=self.session)
        self.assertEqual(called, [])
        self.assertEqual(self.session.events[-1].data['error']['code'], 'ABORTED_BEFORE_DISPATCH')
