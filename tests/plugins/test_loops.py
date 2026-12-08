"""Bounded turns, tool recording, independent sessions, failure and teardown."""
from tests.session_fixtures import append_item
import asyncio
import tempfile
import unittest

from pydis.core import Fiber
from pydis.harness import Harness
from pydis.plugins import Loops, LlmRuntime, Projection, Sessions, SystemPrompt, Tools, ToolCalls
from pydis.plugins.llm import LlmResponse, MockProvider
from pydis.plugins.persistence import JsonlPersistence
from pydis.plugins.sessions import FunctionCall, FunctionCallOutput, Message
from pydis.plugins.system_prompt import PromptSection
from pydis.plugins.tools import ToolDefinition


def harness():
    return (Harness().plugin(Loops).plugin(Sessions).plugin(Projection)
            .plugin(SystemPrompt).plugin(Tools).plugin(ToolCalls).plugin(LlmRuntime))


class LoopsTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.harness = await harness().build()
        self.addAsyncCleanup(self.harness.aclose)
        self.ctx = self.harness.ctx
        self.session = self.ctx.sessions.create('test', provider='mock', model='mock')
        self.ctx.system_prompt.section(PromptSection('identity', 'Be concise.'))

    def model(self, *responses):
        provider = MockProvider(responses)
        self.ctx.llm.register('mock', provider)
        return provider

    def tool(self, execute=lambda args: 'ok'):
        return self.ctx.tools.register(ToolDefinition('echo', 'Echo', {'type': 'object'}, execute))

    async def test_idle_loop_is_open_until_explicit_shutdown(self):
        loop = self.session.loop
        self.assertFalse(loop.active())
        self.assertFalse(loop.closed())
        self.model(LlmResponse((Message('assistant', 'done'),)))
        await loop.run('hello')
        self.assertFalse(loop.active())
        self.assertFalse(loop.closed())
        await loop.close()
        self.assertTrue(loop.closed())
        with self.assertRaisesRegex(RuntimeError, 'session loop is closed'):
            await loop.run('again')

    async def test_turn_start_observer_can_close_execution_owners(self):
        for target in ('caller', 'session', 'loops'):
            with self.subTest(target=target):
                app = await harness().build()
                self.addAsyncCleanup(app.aclose)
                owner = Fiber()
                self.addAsyncCleanup(owner.aclose)
                session = app.sessions.create(target, provider='mock', model='mock')
                provider = MockProvider([LlmResponse((Message('assistant', 'unexpected'),))])
                app.ctx.llm.register('mock', provider)
                loop = app.ctx.extend(fiber=owner).loops.get(session)
                shutdown = None

                def close_on_start(observed, event):
                    nonlocal shutdown
                    if event.type == 'turn/start':
                        if target == 'caller':
                            owner.close()
                        elif target == 'session':
                            session.remove()
                        else:
                            shutdown = asyncio.create_task(app.ctx.loops.close())

                app.ctx.on('session/event', close_on_start)
                with self.assertRaises(asyncio.CancelledError):
                    await loop.run('do not execute')
                if shutdown is not None:
                    await shutdown
                await asyncio.wait_for(loop.idle(), timeout=1)
                self.assertFalse(loop.active())
                self.assertIsNone(loop._task)
                self.assertEqual(provider.requests, ())
                self.assertFalse(any(event.type == 'user/message' for event in session.events))
                if session.active():
                    self.assertEqual(session.events[-1].data['status'], 'cancelled')

    async def test_text_turn_records_boundaries_and_complete_request(self):
        provider = self.model(LlmResponse((Message('assistant', 'Hello'),)))
        result = await self.session.run('Hi')
        self.assertEqual(result.status, 'completed')
        self.assertEqual(result.steps, 1)
        self.assertEqual(result.output, (Message('assistant', 'Hello'),))
        self.assertEqual([event.type for event in self.session.events], [
            'model/selected', 'turn/start', 'user/message', 'step/start', 'system/message', 'request/config', 'assistant/message', 'step/end', 'turn/end',
        ])
        self.assertEqual(provider.requests[0].input, (Message('system', 'Be concise.'), Message('user', 'Hi')))
        self.assertEqual(provider.requests[0].instructions, '')
        self.assertEqual(self.session.events[-1].data['status'], 'completed')

    async def test_tools_continue_and_emit_observations_after_recording(self):
        self.tool()
        observed = []
        self.ctx.on('tools/call', lambda call, session: observed.append(('call', call.call_id, session.seq)))
        self.ctx.on('tools/result', lambda call, result, session: observed.append(('result', result.call_id, session.seq)))
        provider = self.model(
            LlmResponse((FunctionCall('c1', 'echo', '{}'), FunctionCall('c2', 'echo', '{}'))),
            LlmResponse((Message('assistant', 'Done'),)),
        )
        result = await self.session.loop.run('Do it')
        self.assertEqual(result.steps, 2)
        self.assertEqual(provider.requests[1].input, (
            Message('system', 'Be concise.'), Message('user', 'Do it'),
            FunctionCall('c1', 'echo', '{}'), FunctionCall('c2', 'echo', '{}'),
            FunctionCallOutput('c1', 'ok'), FunctionCallOutput('c2', 'ok'),
        ))
        self.assertEqual([item[:2] for item in observed], [('call', 'c1'), ('result', 'c1'), ('call', 'c2'), ('result', 'c2')])
        self.assertEqual(provider.requests[0].tools[0].name, 'echo')

    async def test_tool_error_unknown_tool_and_invalid_arguments_continue(self):
        def broken(args):
            raise ValueError('failed')
        self.tool(broken)
        provider = self.model(
            LlmResponse((FunctionCall('c1', 'echo', '{}'), FunctionCall('c2', 'missing', '{}'),
                         FunctionCall('c3', 'echo', 'invalid'))),
            LlmResponse((Message('assistant', 'Handled'),)),
        )
        result = await self.session.loop.run('Try')
        self.assertEqual(result.status, 'completed')
        outputs = [item for item in provider.requests[1].input if isinstance(item, FunctionCallOutput)]
        self.assertEqual(len(outputs), 3)
        self.assertIn('failed', outputs[0].output)
        self.assertIn('Unknown tool', outputs[1].output)

    async def test_step_limit_records_results_without_extra_model_call(self):
        self.tool()
        provider = self.model(LlmResponse((FunctionCall('c1', 'echo', '{}'),)))
        result = await self.session.run('Loop', max_steps=1)
        self.assertEqual(result.status, 'step_limit')
        self.assertEqual(len(provider.requests), 1)
        self.assertEqual(self.session.events[-1].data['status'], 'step_limit')
        self.assertIsInstance(self.ctx.projection.view(self.session).items[-1], FunctionCallOutput)

    async def test_model_failure_retains_exception_and_records_failure(self):
        error = ValueError('model failed')
        self.model(error)
        with self.assertRaises(ValueError) as raised:
            await self.session.loop.run('Hi')
        self.assertIs(raised.exception, error)
        self.assertEqual(self.session.events[-2].data['status'], 'error')
        self.assertEqual(self.session.events[-1].data['status'], 'error')

    async def test_duplicate_call_ids_rejected_before_execution(self):
        executed = []
        self.tool(lambda args: executed.append(1) or 'ok')
        self.model(LlmResponse((FunctionCall('c1', 'echo', '{}'), FunctionCall('c1', 'echo', '{}'))))
        with self.assertRaises(ValueError):
            await self.session.loop.run('Hi')
        self.assertEqual(executed, [])
        self.assertEqual(self.ctx.projection.view(self.session).items, (Message('system', 'Be concise.'), Message('user', 'Hi')))

    async def test_same_session_rejected_but_other_sessions_run_concurrently(self):
        started, release = asyncio.Event(), asyncio.Event()
        class Provider:
            async def generate(self, request):
                if request.input[-1].content == 'wait':
                    started.set()
                    await release.wait()
                return LlmResponse((Message('assistant', 'ok'),))
        self.ctx.llm.register('mock', Provider())
        first = asyncio.create_task(self.session.loop.run('wait'))
        await started.wait()
        seq = self.session.seq
        with self.assertRaises(RuntimeError):
            await self.session.run('duplicate')
        self.assertEqual(self.session.seq, seq)
        other = self.ctx.sessions.create('other', provider='mock', model='mock')
        self.assertEqual((await other.loop.run('go')).status, 'completed')
        release.set()
        await first

    async def test_model_cancellation_joins_and_allows_later_turn(self):
        started, stopped = asyncio.Event(), asyncio.Event()
        class Provider:
            async def generate(self, request):
                started.set()
                try:
                    await asyncio.Event().wait()
                finally:
                    await asyncio.sleep(0)
                    stopped.set()
        registration = self.ctx.llm.register('mock', Provider())
        task = asyncio.create_task(self.session.loop.run('Hi'))
        await started.wait()
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        self.assertTrue(stopped.is_set())
        self.assertEqual(self.session.events[-1].data['status'], 'cancelled')
        registration.close()
        self.model(LlmResponse((Message('assistant', 'next'),)))
        await self.session.loop.run('again')
        self.assertEqual(self.session.events[-1].data['turn'], 2)

    async def test_tool_cancellation_records_terminal_result_and_joins(self):
        started, stopped = asyncio.Event(), asyncio.Event()
        async def callback(args):
            started.set()
            try:
                await asyncio.Event().wait()
            finally:
                await asyncio.sleep(0)
                stopped.set()
        self.tool(callback)
        self.model(LlmResponse((FunctionCall('c1', 'echo', '{}'),)))
        task = asyncio.create_task(self.session.loop.run('Hi'))
        await started.wait()
        await self.session.loop.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        self.assertTrue(stopped.is_set())
        item = self.ctx.projection.view(self.session).items[-1]
        self.assertEqual(item.call_id, 'c1')
        self.assertIn('cancelled', item.output)
        self.assertEqual(self.session.events[-1].data['status'], 'cancelled')

    async def test_caller_service_and_session_unload_cancel_active_turn(self):
        for cause in ('caller', 'service', 'session'):
            with self.subTest(cause=cause):
                app = await harness().build()
                self.addAsyncCleanup(app.aclose)
                session = app.sessions.create('s', provider='mock', model='mock')
                started, stopped = asyncio.Event(), asyncio.Event()
                class Provider:
                    async def generate(self, request):
                        started.set()
                        try:
                            await asyncio.Event().wait()
                        finally:
                            stopped.set()
                app.ctx.llm.register('mock', Provider())
                owner = Fiber()
                self.addAsyncCleanup(owner.aclose)
                ctx = app.ctx.extend(fiber=owner)
                task = asyncio.create_task(ctx.loops.get(session).run('Hi'))
                await started.wait()
                if cause == 'caller':
                    await owner.aclose()
                elif cause == 'service':
                    await app.ctx.loops.close()
                else:
                    session.remove()
                with self.assertRaises(asyncio.CancelledError):
                    await task
                self.assertTrue(stopped.is_set())

    async def test_invalid_input_or_incomplete_history_is_not_modified(self):
        for limit in (0, -1, True, 1.5):
            with self.assertRaises(ValueError):
                await self.session.loop.run('Hi', max_steps=limit)
        self.assertEqual([event.type for event in self.session.events], ['model/selected'])
        self.session.append('turn/start', {'turn': 1})
        with self.assertRaises(ValueError):
            await self.session.loop.run('Hi')
        self.assertEqual(self.session.seq, 2)
        other = self.ctx.sessions.create('dangling', provider='mock', model='mock')
        append_item(other, FunctionCall('x', 'echo', '{}'))
        with self.assertRaises(ValueError):
            await other.loop.run('Hi')
        self.assertEqual(other.seq, 2)

    async def test_restart_saved_session_continues_history_and_turn_number(self):
        with tempfile.TemporaryDirectory() as directory:
            app = await harness().plugin(JsonlPersistence, {'directory': directory}).build()
            self.addAsyncCleanup(app.aclose)
            session = app.sessions.create('saved', provider='mock', model='mock')
            app.ctx.llm.register('mock', MockProvider([LlmResponse((Message('assistant', 'first'),))]))
            await session.loop.run('one')
            await app.ctx.persistence.save(session)
            await app.aclose()
            resumed = await harness().plugin(JsonlPersistence, {'directory': directory}).build()
            self.addAsyncCleanup(resumed.aclose)
            session = await resumed.ctx.persistence.load('saved')
            provider = MockProvider([LlmResponse((Message('assistant', 'second'),))])
            resumed.ctx.llm.register('mock', provider)
            await session.loop.run('two')
            self.assertEqual(session.events[-1].data['turn'], 2)
            self.assertEqual(provider.requests[0].input, (
                Message('user', 'one'), Message('assistant', 'first'), Message('user', 'two'),
            ))
            await resumed.aclose()

    async def test_observer_failure_does_not_change_result(self):
        self.tool()
        def broken(*args):
            raise ValueError('observer failed')
        self.ctx.on('tools/call', broken)
        self.ctx.on('tools/result', broken)
        self.model(LlmResponse((FunctionCall('c1', 'echo', '{}'),)), LlmResponse(()))
        with self.assertLogs(level='ERROR'):
            result = await self.session.loop.run('Hi')
        self.assertEqual(result.status, 'completed')

    async def test_owner_shutdown_does_not_cancel_model_cleanup_twice(self):
        started, cleaning, release, stopped = (asyncio.Event() for _ in range(4))
        class Provider:
            async def generate(self, request):
                started.set()
                try:
                    await asyncio.Event().wait()
                finally:
                    cleaning.set()
                    await release.wait()
                    stopped.set()
        registration = self.ctx.llm.register('mock', Provider())
        owner = Fiber()
        self.addAsyncCleanup(owner.aclose)
        caller = self.ctx.extend(fiber=owner)
        task = asyncio.create_task(caller.loops.get(self.session).run('Hi'))
        await started.wait()
        shutdown = asyncio.create_task(owner.aclose())
        await cleaning.wait()
        registration.close()
        await asyncio.sleep(0)
        release.set()
        await shutdown
        with self.assertRaises(asyncio.CancelledError):
            await task
        self.assertTrue(stopped.is_set())

    async def test_tool_recording_failure_stops_turn_and_blocks_unsafe_resume(self):
        self.tool()
        provider = self.model(LlmResponse((FunctionCall('c1', 'echo', '{}'),)))
        original_append = self.session.append
        def append(kind, data=None):
            if getattr(kind, 'type', kind) == 'tool/result':
                raise ValueError('storage veto')
            return original_append(kind, data)
        self.session.append = append
        with self.assertRaisesRegex(ValueError, 'storage veto'):
            await self.session.loop.run('Hi')
        self.session.append = original_append
        self.assertEqual(self.session.events[-1].data['status'], 'error')
        with self.assertRaisesRegex(ValueError, 'unresolved tool calls'):
            await self.session.loop.run('retry')
        self.assertEqual(len(provider.requests), 1)

    async def test_sessions_work_without_loops_and_attach_lazily_after_install(self):
        app = await (Harness().plugin(Sessions).plugin(Projection).plugin(SystemPrompt)
                     .plugin(Tools).plugin(ToolCalls).plugin(LlmRuntime).build())
        self.addAsyncCleanup(app.aclose)
        session = app.sessions.create('before', provider='mock', model='mock')
        append_item(session, Message('user', 'stored'))
        with self.assertRaisesRegex(RuntimeError, 'install Loops'):
            _ = session.loop
        with self.assertRaisesRegex(RuntimeError, 'install Loops'):
            await session.run('Hi')
        provider = app.ctx.plugin(Loops)
        await provider.ready()
        loop = session.loop
        self.assertIs(loop.session, session)
        self.assertIs(loop, session.loop)
        self.assertEqual(session.seq, 2)
        await provider.aclose()
        self.assertTrue(session.active())
        with self.assertRaises(RuntimeError):
            await loop.run('no')
        replacement = app.ctx.plugin(Loops)
        await replacement.ready()
        self.assertIsNot(session.loop, loop)

    async def test_session_aclose_joins_its_loop_without_cancelling_other_session(self):
        started = {name: asyncio.Event() for name in ('a', 'b')}
        cleaning, release = asyncio.Event(), asyncio.Event()
        class Provider:
            async def generate(self, request):
                name = request.input[-1].content
                started[name].set()
                try:
                    await asyncio.Event().wait()
                finally:
                    if name == 'a':
                        cleaning.set()
                        await release.wait()
        self.ctx.llm.register('mock', Provider())
        other = self.ctx.sessions.create('other', provider='mock', model='mock')
        first_loop, other_loop = self.session.loop, other.loop
        first = asyncio.create_task(first_loop.run('a'))
        second = asyncio.create_task(other_loop.run('b'))
        await asyncio.gather(*(event.wait() for event in started.values()))
        closing = asyncio.create_task(self.session.aclose())
        await cleaning.wait()
        self.assertFalse(closing.done())
        self.assertFalse(second.done())
        release.set()
        await closing
        with self.assertRaises(asyncio.CancelledError):
            await first
        self.assertTrue(other.active())
        await other_loop.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await second
        with self.assertRaises(RuntimeError):
            await first_loop.run('again')

    async def test_caller_bound_views_share_exclusion_but_not_caller_lifetime(self):
        started = asyncio.Event()
        class Provider:
            async def generate(self, request):
                started.set()
                await asyncio.Event().wait()
        registration = self.ctx.llm.register('mock', Provider())
        owner = Fiber()
        self.addAsyncCleanup(owner.aclose)
        caller = self.ctx.extend(fiber=owner)
        loop = self.session.loop
        view = caller.loops.get(self.session)
        self.assertIsNot(loop, view)
        task = asyncio.create_task(view.run('Hi'))
        await started.wait()
        with self.assertRaises(RuntimeError):
            await loop.run('duplicate')
        await owner.aclose()
        with self.assertRaises(asyncio.CancelledError):
            await task
        self.assertTrue(self.session.active())
        registration.close()
        self.model(LlmResponse(()))
        self.assertEqual((await loop.run('next')).status, 'completed')

    async def test_cancel_then_immediate_new_turn_does_not_cancel_replacement(self):
        started = asyncio.Event()
        class Provider:
            async def generate(self, request):
                if request.input[-1].content == 'wait':
                    started.set()
                    await asyncio.Event().wait()
                return LlmResponse(())
        self.ctx.llm.register('mock', Provider())
        loop = self.session.loop
        first = asyncio.create_task(loop.run('wait'))
        await started.wait()
        await loop.cancel()
        result = await loop.run('next')
        self.assertEqual(result.status, 'completed')
        with self.assertRaises(asyncio.CancelledError):
            await first

    async def test_session_creator_unload_joins_attached_loop(self):
        started, stopped = asyncio.Event(), asyncio.Event()
        class Provider:
            async def generate(self, request):
                started.set()
                try:
                    await asyncio.Event().wait()
                finally:
                    await asyncio.sleep(0)
                    stopped.set()
        self.ctx.llm.register('mock', Provider())
        owner = Fiber()
        self.addAsyncCleanup(owner.aclose)
        session = self.ctx.extend(fiber=owner).sessions.create('owned', provider='mock', model='mock')
        # First access through a different caller must not own the attachment.
        loop = self.ctx.loops.get(session)
        task = asyncio.create_task(loop.run('Hi'))
        await started.wait()
        await owner.aclose()
        self.assertTrue(stopped.is_set())
        self.assertIsNone(self.ctx.sessions.get('owned'))
        with self.assertRaises(asyncio.CancelledError):
            await task
