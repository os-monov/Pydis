"""Queue ordering, idle boundaries, scoped ownership and fail-stop recovery."""
import asyncio
import unittest

from pydis.core import Fiber
from pydis.plugins import MessageQueue
from pydis.plugins.llm import LlmResponse, MockProvider
from pydis.plugins.sessions import Message
from tests.plugins.test_loops import harness


def answer(text='done'):
    return LlmResponse((Message('assistant', text),))


class GatedProvider:
    def __init__(self):
        self.requests = asyncio.Queue()
        self.responses = asyncio.Queue()
        self.active = 0
        self.peak = 0
        self.finished = asyncio.Event()

    async def generate(self, request):
        self.active += 1
        self.peak = max(self.peak, self.active)
        self.requests.put_nowait(request)
        try:
            return await self.responses.get()
        finally:
            self.active -= 1
            self.finished.set()

    async def next(self):
        return await asyncio.wait_for(self.requests.get(), 2)


class MessageQueueTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.harness = await harness().plugin(MessageQueue).build()
        self.addAsyncCleanup(self.harness.aclose)
        self.ctx = self.harness.ctx
        self.session = self.ctx.sessions.create('test', provider='mock', model='mock')

    async def idle(self, session=None):
        await asyncio.wait_for((session or self.session).idle(), 2)

    def gated(self):
        provider = GatedProvider()
        self.ctx.llm.register('mock', provider)
        return provider

    async def test_fifo_turns_and_history(self):
        provider = MockProvider([answer('first'), answer('second')])
        self.ctx.llm.register('mock', provider)
        self.session.queue.push('Analyze')
        self.session.queue.push('Summarize')
        self.assertEqual([e.type for e in self.session.events], ['model/selected', 'queue/append', 'queue/append'])
        await self.idle()
        self.assertTrue(self.session.queue.empty())
        self.assertEqual([e.items[0].content for e in self.session.events if e.type == 'user/message'],
                         ['Analyze', 'Summarize'])
        self.assertEqual([e.data['turn'] for e in self.session.events if e.type == 'turn/end'], [1, 2])
        self.assertEqual(provider.requests[1].input[-3:],
                         (Message('user', 'Analyze'), Message('assistant', 'first'), Message('user', 'Summarize')))

    async def test_empty_queue_is_not_idle_while_last_turn_runs(self):
        provider = self.gated()
        self.session.queue.push('Analyze')
        await provider.next()
        self.assertTrue(self.session.queue.empty())
        waiter = asyncio.create_task(self.session.idle())
        await asyncio.sleep(0)
        self.assertFalse(waiter.done())
        provider.responses.put_nowait(answer())
        await asyncio.wait_for(waiter, 2)
        self.assertEqual(self.session.events[-1].type, 'turn/end')
        self.assertIsNone(self.session.loop._task)

    async def test_push_during_active_turn_runs_after_it(self):
        provider = self.gated()
        self.session.queue.push('first')
        await provider.next()
        self.session.queue.push('second')
        provider.responses.put_nowait(answer())
        request = await provider.next()
        self.assertEqual(request.input[-1], Message('user', 'second'))
        self.assertEqual(provider.peak, 1)
        provider.responses.put_nowait(answer())
        await self.idle()

    async def test_queue_waits_for_direct_turn_and_clear_during_wait(self):
        provider = self.gated()
        direct = asyncio.create_task(self.session.run('direct'))
        await provider.next()
        self.session.queue.push('discard')
        await asyncio.sleep(0)
        self.session.queue.clear()
        self.session.queue.push('replacement')
        provider.responses.put_nowait(answer())
        await direct
        request = await provider.next()
        self.assertEqual(request.input[-1], Message('user', 'replacement'))
        self.assertEqual(provider.peak, 1)
        provider.responses.put_nowait(answer())
        await self.idle()

    async def test_cancelled_idle_waiter_does_not_cancel_work(self):
        provider = self.gated()
        self.session.queue.push('first')
        await provider.next()
        waiter = asyncio.create_task(self.session.idle())
        await asyncio.sleep(0)
        waiter.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await waiter
        self.assertEqual(provider.active, 1)
        provider.responses.put_nowait(answer())
        await self.idle()

    async def test_independent_sessions_execute_concurrently(self):
        provider = self.gated()
        other = self.ctx.sessions.create('other', provider='mock', model='mock')
        self.session.queue.push('one')
        other.queue.push('two')
        await provider.next()
        await provider.next()
        self.assertEqual(provider.peak, 2)
        provider.responses.put_nowait(answer())
        provider.responses.put_nowait(answer())
        await asyncio.gather(self.idle(), self.idle(other))

    async def test_failure_pauses_pending_and_idle_reports_until_clear(self):
        failure = ValueError('provider failed')
        provider = MockProvider([failure, answer()])
        self.ctx.llm.register('mock', provider)
        queue = self.session.queue
        queue.push('fail')
        queue.push('waiting')
        for _ in range(2):
            with self.assertRaises(ValueError) as caught:
                await self.idle()
            self.assertIs(caught.exception, failure)
        self.assertFalse(queue.empty())
        self.assertEqual(len(provider.requests), 1)
        with self.assertRaisesRegex(RuntimeError, 'clear pending'):
            queue.push('another')
        queue.clear()
        queue.push('retry')
        await self.idle()
        self.assertEqual(len(provider.requests), 2)
        self.assertEqual(provider.requests[-1].input[-1], Message('user', 'retry'))

    async def test_cancel_active_turn_pauses_followups(self):
        provider = self.gated()
        queue = self.session.queue
        queue.push('first')
        queue.push('second')
        await provider.next()
        await self.session.loop.cancel()
        with self.assertRaisesRegex(RuntimeError, 'cancelled'):
            await self.idle()
        self.assertFalse(queue.empty())
        self.assertEqual(provider.active, 0)

    async def test_close_before_worker_starts(self):
        provider = MockProvider([answer()])
        self.ctx.llm.register('mock', provider)
        queue = self.session.queue
        queue.push('never')
        await self.session.aclose()
        await asyncio.wait_for(queue.idle(), 2)
        self.assertEqual(provider.requests, ())
        self.assertTrue(queue.empty())
        self.assertIsNone(self.session._queue)
        with self.assertRaisesRegex(RuntimeError, 'closed'):
            queue.push('late')

    async def test_session_close_joins_active_and_discards_pending(self):
        provider = self.gated()
        queue = self.session.queue
        queue.push('first')
        queue.push('never')
        await provider.next()
        await asyncio.wait_for(self.session.aclose(), 2)
        self.assertTrue(provider.finished.is_set())
        self.assertEqual(provider.active, 0)
        self.assertTrue(queue.empty())
        self.assertIsNone(self.session._queue)

    async def test_queue_unload_preserves_session_and_loop(self):
        provider = self.gated()
        queue = self.session.queue
        queue.push('first')
        await provider.next()
        await asyncio.wait_for(self.ctx.message_queue.close(), 2)
        self.assertEqual(provider.active, 0)
        self.assertTrue(self.session.active())
        provider.responses.put_nowait(answer())
        result = await self.session.run('direct')
        self.assertEqual(result.status, 'completed')
        with self.assertRaisesRegex(RuntimeError, 'closed'):
            queue.push('late')

    async def test_bound_callers_share_queue_and_keep_turn_ownership(self):
        provider = self.gated()
        fiber = Fiber()
        ctx = self.ctx.extend(fiber=fiber)
        self.addAsyncCleanup(fiber.aclose)
        queue = ctx.message_queue.get(self.session)
        queue.push('child')
        await provider.next()
        self.session.queue.push('root')
        self.assertFalse(queue.empty())
        await fiber.aclose()
        with self.assertRaisesRegex(RuntimeError, 'cancelled'):
            await self.idle()
        self.assertEqual(provider.active, 0)
        self.assertTrue(self.session.active())
        self.session.queue.clear()
        self.session.queue.push('root retry')
        await provider.next()
        provider.responses.put_nowait(answer())
        await self.idle()

    async def test_invalid_inputs_are_rejected_before_admission(self):
        queue = self.session.queue
        for args in [dict(message=None), dict(message='x', max_steps=0),
                     dict(message='x', max_steps=True)]:
            with self.assertRaises((TypeError, ValueError)):
                queue.push(**args)
        self.assertTrue(queue.empty())
        self.assertEqual([e.type for e in self.session.events], ['model/selected'])

    async def test_session_owns_one_queue_across_bound_views(self):
        queue = self.session.queue
        self.assertIsNotNone(self.session._queue)
        self.assertIs(self.session.queue, queue)
        caller = self.ctx.extend()
        bound = caller.message_queue.get(self.session)
        self.assertIsNot(bound, queue)
        self.assertIs(bound.__dict__, self.session._queue.__dict__)
        self.assertIs(bound.loop.ctx, caller)

    async def test_another_provider_cannot_replace_a_live_queue(self):
        queue = self.session.queue
        isolated = self.ctx.isolate('message_queue')
        plugin = isolated.plugin(MessageQueue)
        await plugin.ready()
        with self.assertRaisesRegex(RuntimeError, 'another provider'):
            isolated.message_queue.get(self.session)
        await self.ctx.message_queue.close()
        self.assertIsNone(self.session._queue)
        replacement = isolated.message_queue.get(self.session)
        self.assertIsNot(replacement.__dict__, queue.__dict__)
        self.assertIs(self.session._queue, replacement)
        await plugin.aclose()
        self.assertIsNone(self.session._queue)

    async def test_missing_model_rejects_queue_and_direct_input_before_logging(self):
        session = self.ctx.sessions.create('log-only')
        self.assertIsNone(session.model)
        with self.assertRaisesRegex(ValueError, 'configure a model'):
            session.queue.push('queued')
        with self.assertRaisesRegex(ValueError, 'configure a model'):
            await session.run('direct')
        self.assertTrue(session.queue.empty())
        self.assertEqual(session.seq, 0)

    async def test_queue_and_direct_execution_use_same_committed_selection(self):
        provider = MockProvider([answer('queued'), answer('direct')])
        self.ctx.llm.register('chosen', provider)
        session = self.ctx.sessions.create('configured', provider='chosen', model='chosen')
        session.queue.push('first')
        await self.idle(session)
        await session.run('second')
        self.assertEqual(len(provider.requests), 2)
        self.assertTrue(all(request.model == 'chosen' for request in provider.requests))
        with self.assertRaises(AttributeError):
            session.model = 'different'
        with self.assertRaises(TypeError):
            session.queue.push('override', model='different')
        with self.assertRaises(TypeError):
            await session.run('override', model='different')

    async def test_independent_sessions_select_independent_models(self):
        first = MockProvider([answer('first model')])
        second = MockProvider([answer('second model')])
        self.ctx.llm.register('mock', first)
        self.ctx.llm.register('other', second)
        other = self.ctx.sessions.create('other-model', provider='other', model='other')
        self.session.queue.push('one')
        other.queue.push('two')
        await asyncio.gather(self.idle(), self.idle(other))
        self.assertEqual(len(first.requests), 1)
        self.assertEqual(len(second.requests), 1)

    async def test_other_store_session_is_rejected(self):
        other = await harness().build()
        self.addAsyncCleanup(other.aclose)
        with self.assertRaises(ValueError):
            self.ctx.message_queue.get(other.sessions.create('foreign', provider='mock', model='mock'))

    async def test_direct_run_and_idle_work_without_queue_plugin(self):
        other = await harness().build()
        self.addAsyncCleanup(other.aclose)
        session = other.sessions.create('plain', provider='mock', model='mock')
        with self.assertRaisesRegex(RuntimeError, 'install MessageQueue'):
            _ = session.queue
        provider = GatedProvider()
        other.ctx.llm.register('mock', provider)
        run = asyncio.create_task(session.run('direct'))
        await provider.next()
        waiter = asyncio.create_task(session.idle())
        await asyncio.sleep(0)
        self.assertFalse(waiter.done())
        provider.responses.put_nowait(answer())
        await run
        await asyncio.wait_for(waiter, 2)

    async def test_restored_session_gets_queue_lazily(self):
        provider = MockProvider([answer('one'), answer('two')])
        self.ctx.llm.register('mock', provider)
        await self.session.run('original')
        restored = self.ctx.sessions.create('restored', events=self.session.events)
        restored.queue.push('continue')
        await self.idle(restored)
        self.assertEqual(restored.events[-1].data['turn'], 2)
        self.assertEqual(provider.requests[-1].input[-3:],
                         (Message('user', 'original'), Message('assistant', 'one'), Message('user', 'continue')))

    async def test_dropped_queue_view_retains_accepted_work(self):
        self.ctx.llm.register('mock', MockProvider([answer()]))
        self.session.queue.push('run without retaining the queue')
        await self.idle()
        self.assertEqual(self.session.events[-1].type, 'turn/end')

    async def test_multiple_idle_waiters_include_followup_added_while_waiting(self):
        provider = self.gated()
        self.session.queue.push('first')
        await provider.next()
        waiters = [asyncio.create_task(self.session.idle()) for _ in range(2)]
        await asyncio.sleep(0)
        self.session.queue.push('second')
        provider.responses.put_nowait(answer())
        await provider.next()
        self.assertTrue(all(not waiter.done() for waiter in waiters))
        provider.responses.put_nowait(answer())
        await asyncio.wait_for(asyncio.gather(*waiters), 2)

    async def test_closed_pending_caller_never_reaches_provider(self):
        provider = self.gated()
        self.session.queue.push('root')
        await provider.next()
        owner = Fiber()
        caller = self.ctx.extend(fiber=owner)
        caller.message_queue.get(self.session).push('closed caller')
        await owner.aclose()
        provider.responses.put_nowait(answer())
        with self.assertRaises(RuntimeError):
            await self.idle()
        self.assertTrue(provider.requests.empty())
        self.assertEqual([e.items[0].content for e in self.session.events if e.type == 'user/message'], ['root'])

    async def test_loop_close_joins_queue_and_rejects_future_work(self):
        provider = self.gated()
        queue = self.session.queue
        queue.push('first')
        await provider.next()
        await asyncio.wait_for(self.session.loop.close(), 2)
        self.assertEqual(provider.active, 0)
        self.assertIsNone(self.session._queue)
        with self.assertRaisesRegex(RuntimeError, 'closed'):
            queue.push('late')

    async def test_session_owner_closure_joins_queue(self):
        provider = self.gated()
        owner = Fiber()
        caller = self.ctx.extend(fiber=owner)
        session = caller.sessions.create('owned', provider='mock', model='mock')
        queue = session.queue
        queue.push('first')
        queue.push('pending')
        await provider.next()
        await asyncio.wait_for(owner.aclose(), 2)
        self.assertEqual(provider.active, 0)
        self.assertFalse(session.active())
        self.assertTrue(queue.empty())
        self.assertIsNone(session._queue)
