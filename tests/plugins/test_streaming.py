"""Transient generation delivery and durable completion remain separate."""
import asyncio
import unittest

from pydis.harness import Harness
from pydis.plugins import LlmRuntime
from pydis.plugins.llm import MockProvider, LlmResponse, TextDelta, ToolArgumentsDelta
from pydis.plugins.sessions import Message, FunctionCall
from pydis.plugins.loops import GenerationStarted, GenerationFinished
from tests.plugins.test_loops import harness


class StreamingTests(unittest.IsolatedAsyncioTestCase):
    async def test_mock_stream_and_nonstream_have_equal_final_results(self):
        result = LlmResponse((Message('assistant', 'Hello world'), FunctionCall('c1', 'echo', '{"x":1}')))
        app = await Harness().plugin(LlmRuntime).build()
        self.addAsyncCleanup(app.aclose)
        provider = MockProvider([result, result], chunk_size=3)
        app.ctx.llm.register('mock', provider)
        plain = await app.ctx.llm.generate(provider='mock', model='mock', input=())
        updates = []
        streamed = await app.ctx.llm.generate(provider='mock', model='mock', input=(), on_update=updates.append)
        self.assertEqual(streamed, plain)
        self.assertEqual(''.join(x.text for x in updates if isinstance(x, TextDelta)), 'Hello world')
        self.assertEqual(''.join(x.text for x in updates if isinstance(x, ToolArgumentsDelta)), '{"x":1}')
        self.assertTrue(all(request.on_update is None for request in provider.requests))

    async def test_callback_lifetime_and_failure(self):
        saved = []
        class Provider:
            async def generate(self, request):
                saved.append(request.on_update)
                request.on_update(TextDelta('m', 0, 'Hi'))
                return LlmResponse((Message('assistant', 'Hi'),))
        app = await Harness().plugin(LlmRuntime).build()
        self.addAsyncCleanup(app.aclose)
        app.ctx.llm.register('mock', Provider())
        await app.ctx.llm.generate(provider='mock', model='mock', input=(), on_update=lambda update: None)
        with self.assertRaises(RuntimeError):
            saved[0](TextDelta('m', 0, 'late'))
        error = ValueError('observer failed')
        def fail(update):
            raise error
        with self.assertRaises(ValueError) as raised:
            await app.ctx.llm.generate(provider='mock', model='mock', input=(), on_update=fail)
        self.assertIs(raised.exception, error)
        async def invalid(update):
            pass
        with self.assertRaises(TypeError):
            await app.ctx.llm.generate(provider='mock', model='mock', input=(), on_update=invalid)

    async def test_loop_publishes_progress_then_commits_once(self):
        app = await harness().build()
        self.addAsyncCleanup(app.aclose)
        app.ctx.llm.register('mock', MockProvider([LlmResponse((Message('assistant', 'Hello'),))], chunk_size=1))
        session = app.sessions.create(provider='mock', model='mock')
        seen = []
        def observe(actual, generation, update):
            self.assertIs(actual, session)
            seen.append((generation, update))
            expected = (Message('user', 'Hi'),)
            if isinstance(update, GenerationFinished):
                expected += (Message('assistant', 'Hello'),)
                self.assertEqual(session.events[update.event_seq].type, 'assistant/message')
            self.assertEqual(app.ctx.projection.view(session).items, expected)
        app.ctx.on('session/generation', observe)
        await session.run('Hi')
        self.assertIsInstance(seen[0][1], GenerationStarted)
        self.assertEqual(seen[-1][1], GenerationFinished('completed', 'stop', 6))
        self.assertEqual(len({identity for identity, update in seen}), 1)
        self.assertEqual(len([update for identity, update in seen if isinstance(update, TextDelta)]), 5)
        self.assertEqual(app.ctx.projection.view(session).items, (Message('user', 'Hi'), Message('assistant', 'Hello')))
        self.assertEqual(len([event for event in session.events if event.type == 'assistant/message']), 1)

    async def test_cancelled_partial_text_is_committed_as_interrupted(self):
        started = asyncio.Event()
        class Provider:
            async def generate(self, request):
                request.on_update(TextDelta('m', 0, 'Partial'))
                started.set()
                await asyncio.Event().wait()
        app = await harness().build()
        self.addAsyncCleanup(app.aclose)
        app.ctx.llm.register('mock', Provider())
        session = app.sessions.create(provider='mock', model='mock')
        updates = []
        app.ctx.on('session/generation', lambda session, generation, update: updates.append(update))
        task = asyncio.create_task(session.run('Hi'))
        await started.wait()
        await session.loop.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        self.assertEqual(updates[-1], GenerationFinished('cancelled', 'aborted', 6))
        self.assertEqual(app.ctx.projection.view(session).items, (Message('user', 'Hi'), Message('assistant', 'Partial')))
        self.assertTrue(session.events[updates[-1].event_seq].data['interrupted'])

    async def test_generation_observer_failures_do_not_interrupt_execution(self):
        app = await harness().build()
        self.addAsyncCleanup(app.aclose)
        app.ctx.llm.register('mock', MockProvider([LlmResponse((Message('assistant', 'Hi'),))]))
        def fail(*args):
            raise ValueError('broken UI')
        app.ctx.on('session/generation', fail)
        with self.assertLogs(level='ERROR'):
            result = await app.sessions.create(provider='mock', model='mock').run('Hi')
        self.assertEqual(result.status, 'completed')

    async def test_concurrent_sessions_have_distinct_generations_and_scoped_observers(self):
        app = await harness().build()
        self.addAsyncCleanup(app.aclose)
        app.ctx.llm.register('mock', MockProvider([
            LlmResponse((Message('assistant', 'One'),)), LlmResponse((Message('assistant', 'Two'),)),
        ], chunk_size=1))
        first, second = app.sessions.create('one', provider='mock', model='mock'), app.sessions.create('two', provider='mock', model='mock')
        updates, isolated = [], []
        app.ctx.on('session/generation', lambda session, generation, update: updates.append((session, generation, update)))
        app.ctx.isolate('sessions').on('session/generation', lambda *args: isolated.append(args))
        await asyncio.gather(first.run('Hi'), second.run('Hi'))
        self.assertEqual(isolated, [])
        first_ids = {generation for session, generation, update in updates if session is first}
        second_ids = {generation for session, generation, update in updates if session is second}
        self.assertEqual(len(first_ids), 1)
        self.assertEqual(len(second_ids), 1)
        self.assertTrue(first_ids.isdisjoint(second_ids))

    async def test_generation_finished_carries_provider_reason(self):
        from pydis.plugins.llm import ResponseFinished, ResponseUpdate
        app = await harness().build()
        self.addAsyncCleanup(app.aclose)
        app.ctx.llm.register('mock', MockProvider([
            LlmResponse((Message('assistant', 'prefix'),), finish=ResponseFinished(reason='max-tokens')),
        ]))
        updates = []
        app.ctx.on('session/generation', lambda session, generation, update: updates.append(update))
        result = await app.sessions.create(provider='mock', model='mock').run('Hi')
        self.assertEqual(result.status, 'max_tokens')
        self.assertEqual(updates[-1], GenerationFinished('completed', reason='max-tokens', event_seq=6))
        self.assertEqual(sum(isinstance(x, GenerationFinished) for x in updates), 1)
        self.assertTrue(all(isinstance(x, ResponseUpdate) for x in updates[1:-1]))
        self.assertEqual(updates[-2], ResponseFinished(reason='max-tokens'))
