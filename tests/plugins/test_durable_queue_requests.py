"""Persisted input admission, passive replay, and request configuration history."""
import asyncio
import tempfile
import unittest

from pydis.core import Fiber
from pydis.plugins import MessageQueue
from pydis.plugins.llm import MockProvider, LlmResponse, RequestConfig, ToolSchema
from pydis.plugins.llm.events import RequestConfigEvent
from pydis.plugins.message_queue.events import QueueAppendEvent, QueuePopEvent
from pydis.plugins.persistence import JsonlPersistence
from pydis.plugins.sessions import Message, SessionEvent
from pydis.plugins.tools import ToolDefinition
from tests.plugins.test_loops import harness


def response():
    return LlmResponse((Message('assistant', 'done'),))


class DurableQueueTests(unittest.IsolatedAsyncioTestCase):
    async def app(self, directory=None):
        builder = harness().plugin(MessageQueue)
        if directory:
            builder.plugin(JsonlPersistence, {'directory': directory, 'compression': 'zstd'})
        app = await builder.build()
        self.addAsyncCleanup(app.aclose)
        return app

    async def test_shutdown_preserves_pending_and_reload_is_passive(self):
        with tempfile.TemporaryDirectory() as directory:
            app = await self.app(directory)
            session = app.sessions.create('test', provider='mock', model='mock')
            queue = session.queue
            queue.push('q1', max_steps=2)
            queue.push('q2', max_steps=3)
            await queue.close()  # Before its consumer has entered a turn.
            await app.ctx.persistence.save(session)
            await app.aclose()
            restored_app = await self.app(directory)
            provider = MockProvider([response(), response()])
            restored_app.ctx.llm.register('mock', provider)
            restored = await restored_app.ctx.persistence.load('test')
            self.assertFalse(restored.queue.empty())
            await asyncio.sleep(0)
            self.assertEqual(provider.requests, ())
            self.assertEqual([e.max_steps for e in restored.queue.pending()], [2, 3])
            restored.queue.resume()
            await restored.idle()
            self.assertEqual([e.items[0].content for e in restored.events if e.type == 'user/message'], ['q1', 'q2'])
            self.assertTrue(restored.queue.empty())
            await restored_app.ctx.persistence.flush(restored)
            await restored_app.aclose()
            final_app = await self.app(directory)
            final = await final_app.ctx.persistence.load('test')
            self.assertTrue(final.queue.empty())
            self.assertEqual(sum(e.type == 'queue/pop' for e in final.events), 2)

    async def test_cleared_entries_do_not_return_on_replay(self):
        app = await self.app()
        session = app.sessions.create('test', provider='mock', model='mock')
        session.queue.push('discard')
        session.queue.clear()
        await session.idle()
        replay = app.sessions.create('copy', events=session.events)
        self.assertTrue(replay.queue.empty())
        self.assertEqual(session.events[-1].data['reason'], 'cleared')

    async def test_queue_ids_and_fifo_admission_are_validated_on_replay(self):
        app = await self.app()
        session = app.sessions.create('test', provider='mock', model='mock')
        session.append(QueueAppendEvent('one', id='q1'))
        session.append(QueueAppendEvent('two', id='q2'))
        for bad in [QueueAppendEvent('duplicate', id='q1'), QueuePopEvent(['missing'], reason='cleared'),
                    QueuePopEvent(['q1'], reason='admitted', turn=1)]:
            with self.assertRaises(ValueError):
                session.append(bad)
        session.append('turn/start', {'turn': 1})
        with self.assertRaises(ValueError):
            session.append(QueuePopEvent(['q2'], reason='admitted', turn=1))
        session.append(QueuePopEvent(['q1'], reason='admitted', turn=1))
        replay = app.sessions.create('copy', events=session.events)
        self.assertEqual([e.id for e in replay.queue.pending()], ['q2'])
        with self.assertRaisesRegex(ValueError, 'unfinished turn'):
            await replay.run('unsafe retry')

    async def test_admission_failure_keeps_input_pending(self):
        app = await self.app()
        session = app.sessions.create('test', provider='mock', model='mock')
        session.append('turn/start', {'turn': 1})
        session.queue.push('keep')
        with self.assertRaisesRegex(ValueError, 'unfinished turn'):
            await session.idle()
        self.assertEqual([e.message for e in session.queue.pending()], ['keep'])
        self.assertFalse(any(e.type == 'queue/pop' for e in session.events))

    async def test_admission_observer_shutdown_preserves_queue_boundary(self):
        for boundary in ('turn/start', 'queue/pop'):
            with self.subTest(boundary=boundary):
                app = await self.app()
                owner = Fiber()
                self.addAsyncCleanup(owner.aclose)
                session = app.sessions.create('test', provider='mock', model='mock')
                provider = MockProvider([response()])
                app.ctx.llm.register('mock', provider)
                queue = app.ctx.extend(fiber=owner).message_queue.get(session)
                app.ctx.on('session/event', lambda s, e: owner.close() if e.type == boundary else None)
                queue.push('queued input')
                with self.assertRaisesRegex(RuntimeError, 'queued turn was cancelled'):
                    await asyncio.wait_for(queue.idle(), timeout=1)
                self.assertEqual(queue.empty(), boundary == 'queue/pop')
                self.assertFalse(session.loop.active())
                self.assertEqual(provider.requests, ())
                replay = app.sessions.create('copy', events=session.events)
                self.assertEqual(replay.queue.empty(), boundary == 'queue/pop')


class RequestRecordTests(unittest.IsolatedAsyncioTestCase):
    async def test_request_config_reason_cannot_leak_into_generation_completion(self):
        from pydis.plugins.loops.generation import GenerationFinished
        app = await harness().build()
        self.addAsyncCleanup(app.aclose)
        class Broken:
            async def generate(self, request):
                raise OSError('provider failed before its first update')
        app.ctx.llm.register('broken',Broken())
        updates=[]
        app.ctx.on('session/generation',lambda session,id,update: updates.append(update))
        session=app.sessions.create('broken',provider='broken',model='bench')
        with self.assertRaises(OSError):
            await session.run('hello')
        completion=next(update for update in updates if isinstance(update,GenerationFinished))
        self.assertEqual(completion.status,'failed')
        self.assertIsNone(completion.reason)
        self.assertEqual(session.events.latest(type='request/config').reason,'initial')

    async def test_configs_only_record_changes_including_after_resume(self):
        app = await harness().build()
        self.addAsyncCleanup(app.aclose)
        provider = MockProvider([response() for _ in range(4)])
        app.ctx.llm.register('mock', provider)
        session = app.sessions.create('test', provider='mock', model='mock')
        await session.run('one')
        await session.run('two')
        self.assertEqual(sum(e.type == 'request/config' for e in session.events), 1)
        app.ctx.tools.register(ToolDefinition('read', 'Read a file', {'type': 'object'}, lambda args: 'ok'))
        await session.run('three')
        configs = [e for e in session.events if e.type == 'request/config']
        self.assertEqual([e.data['reason'] for e in configs], ['initial', 'change'])
        self.assertEqual(configs[-1].config.tools, provider.requests[-1].tools)
        previous = session.events.latest(type='request/config')
        restored = app.sessions.create('restored', events=session.events)
        await restored.run('four')
        self.assertEqual(restored.events.latest(type='request/config'), previous)
        self.assertEqual(restored.events.latest(type='request/config').reason, 'change')
        self.assertEqual(sum(e.type == 'request/config' for e in restored.events), 2)

    def test_config_replay_rejects_incomplete_and_duplicate_tool_schemas(self):
        tool = ToolSchema('read', '', {'type': 'object'})
        config = RequestConfig(provider='mock', model='mock', tools=(tool,))
        event = RequestConfigEvent(config, reason='initial')
        restored = SessionEvent.from_dict(event.to_dict())
        self.assertEqual(restored.to_dict(), event.to_dict())
        self.assertEqual(restored.config, config)
        with self.assertRaises(ValueError):
            RequestConfig('mock', 'mock', tools=(tool, tool))
        record = event.to_dict()
        del record['data']['config']['model']
        with self.assertRaises((ValueError, TypeError)):
            SessionEvent.from_dict(record)
        record = event.to_dict()
        record['data']['config']['unexpected'] = True
        with self.assertRaises(ValueError):
            SessionEvent.from_dict(record)
