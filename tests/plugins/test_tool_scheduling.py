"""Observable batch order, rolling capacity, barriers and owned cancellation."""
import asyncio
import unittest

from pydis.harness import Harness
from pydis.plugins import Sessions, Tools, ToolCalls
from pydis.plugins.sessions import FunctionCall
from pydis.plugins.tools import ToolDefinition, ToolsSettings
from pydis.core.config import ValidationError


def call(index, name='work'):
    return FunctionCall(str(index), name, '{"index":%d}' % index)


def definition(callback, *, name='work', concurrent=True):
    return ToolDefinition(name, '', {'type': 'object'}, callback, concurrent=concurrent)


class ToolSchedulingTests(unittest.IsolatedAsyncioTestCase):
    async def build(self, *, native=True, **settings):
        builder = Harness().plugin(Sessions).plugin(Tools, settings)
        if native:
            builder.plugin(ToolCalls)
        harness = await builder.build()
        self.addAsyncCleanup(harness.aclose)
        return harness.ctx

    async def test_rolling_capacity_and_ordered_results(self):
        ctx = await self.build(scheduling=True, concurrent=2)
        session = ctx.sessions.create('batch')
        started = [asyncio.Event() for _ in range(4)]
        release = [asyncio.Event() for _ in range(4)]
        observed = []
        async def work(args):
            i = args['index']
            started[i].set()
            await release[i].wait()
            return str(i)
        ctx.tools.register(definition(work))
        ctx.on('tools/result', lambda call, result, session: observed.append(call.call_id))
        task = asyncio.create_task(ctx.tools.execute(tuple(call(i) for i in range(4)), session=session))
        self.addAsyncCleanup(self.cancel, task)
        await asyncio.wait_for(started[1].wait(), 1)
        self.assertFalse(started[2].is_set())
        release[1].set()
        await asyncio.wait_for(started[2].wait(), 1)
        self.assertEqual(observed, [])  # Completion frees capacity, not history order.
        release[2].set()
        await asyncio.wait_for(started[3].wait(), 1)
        release[3].set()
        release[0].set()
        results = await task
        self.assertEqual([r.output for r in results], ['0', '1', '2', '3'])
        self.assertEqual(observed, ['0', '1', '2', '3'])
        events = [e for e in session.events if e.type == 'tool/result']
        self.assertEqual([e.call_id for e in events], observed)
        for event in events:
            self.assertEqual(session.events[event.call_seq].call.call_id, event.call_id)

    @staticmethod
    async def cancel(task):
        if not task.done():
            task.cancel()
        await asyncio.gather(task, return_exceptions=True)

    async def test_exclusive_barrier(self):
        ctx = await self.build(scheduling=True)
        active = set()
        trace = []
        async def work(args):
            i = args['index']
            if i == 2:
                self.assertFalse(active)
            else:
                self.assertNotIn(2, active)
            active.add(i)
            trace.append(('start', i))
            await asyncio.sleep(0)
            trace.append(('end', i))
            active.remove(i)
            return str(i)
        ctx.tools.register(definition(work))
        ctx.tools.register(definition(work, name='write', concurrent=False))
        await ctx.tools.execute((call(0), call(1), call(2, 'write'), call(3), call(4)))
        self.assertLess(trace.index(('end', 0)), trace.index(('start', 2)))
        self.assertLess(trace.index(('end', 1)), trace.index(('start', 2)))
        self.assertLess(trace.index(('end', 2)), trace.index(('start', 3)))

    async def test_disabled_scheduling_is_serial(self):
        ctx = await self.build()
        trace = []
        async def work(args):
            trace.append(('start', args['index']))
            await asyncio.sleep(0)
            trace.append(('end', args['index']))
            return 'ok'
        ctx.tools.register(definition(work))
        await ctx.tools.execute((call(0), call(1)))
        self.assertEqual(trace, [('start', 0), ('end', 0), ('start', 1), ('end', 1)])

    async def test_cancel_joins_running_and_records_skipped(self):
        ctx = await self.build(scheduling=True, concurrent=2)
        session = ctx.sessions.create('cancel')
        started = asyncio.Event()
        running = set()
        finished = []
        observed = []
        async def work(args):
            i = args['index']
            running.add(i)
            if len(running) == 2:
                started.set()
            try:
                await asyncio.Event().wait()
            finally:
                await asyncio.sleep(0)
                finished.append(i)
        ctx.tools.register(definition(work))
        ctx.on('tools/call', lambda call, session: observed.append(call.call_id))
        task = asyncio.create_task(ctx.tools.execute(tuple(call(i) for i in range(4)), session=session))
        await asyncio.wait_for(started.wait(), 1)
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        self.assertEqual(set(finished), {0, 1})
        self.assertEqual(observed, ['0', '1'])
        results = [e for e in session.events if e.type == 'tool/result']
        self.assertEqual([e.call_id for e in results], ['0', '1', '2', '3'])
        self.assertEqual([e.error['code'] for e in results],
                         ['ABORTED', 'ABORTED', 'ABORTED_BEFORE_DISPATCH', 'ABORTED_BEFORE_DISPATCH'])

    async def test_result_observer_replaces_future_registration(self):
        ctx = await self.build(scheduling=True, concurrent=1)
        old = ctx.tools.register(definition(lambda args: 'old'))
        def replace(call, result, session):
            if call.call_id == '0':
                old.close()
                ctx.tools.register(definition(lambda args: 'new', concurrent=False))
        ctx.on('tools/result', replace)
        results = await ctx.tools.execute((call(0), call(1)))
        self.assertEqual([r.output for r in results], ['old', 'new'])

    async def test_callback_errors_and_unknown_tools_are_results(self):
        ctx = await self.build(scheduling=True)
        def fail(args):
            raise ValueError('failed')
        ctx.tools.register(definition(fail))
        results = await ctx.tools.execute((call(0), call(1, 'missing')))
        self.assertTrue(all(r.error for r in results))

    async def test_invalid_batch_has_no_partial_admission(self):
        ctx = await self.build(scheduling=True)
        seen = []
        ctx.on('tools/call', lambda *args: seen.append(args))
        with self.assertRaises(TypeError):
            await ctx.tools.execute((call(0), 'invalid'))
        with self.assertRaises(ValueError):
            await ctx.tools.execute((call(0), call(0)))
        self.assertEqual(seen, [])
        self.assertEqual(await ctx.tools.execute(()), ())

    async def test_settings_and_metadata_validation(self):
        for values in ({'scheduling': 1}, {'concurrent': 0}, {'concurrent': True}, {'unknown': 1}):
            with self.subTest(values=values), self.assertRaises(ValidationError):
                ToolsSettings.from_mapping(values)
        with self.assertRaises(TypeError):
            definition(lambda args: 'ok', concurrent=1)
        self.assertNotIn('concurrent', definition(lambda args: 'ok').schema().to_dict())

    async def test_pinned_scheduler_differential(self):
        import json
        from pathlib import Path
        fixture = json.loads((Path(__file__).parents[1] / 'fixtures/tool-scheduler.json').read_text())
        for expected in fixture['cases']:
            with self.subTest(limit=expected['limit']):
                ctx = await self.build(scheduling=True, concurrent=expected['limit'])
                active = peak = 0
                overlap = False
                gate = asyncio.Event()
                starts, ends, commits = [], [], []
                async def work(args):
                    nonlocal active, peak, overlap
                    i = args['index']
                    if i == 3 and active:
                        overlap = True
                    active += 1
                    peak = max(peak, active)
                    starts.append(str(i))
                    if i == 0 and expected['limit'] > 1:
                        await gate.wait()
                    else:
                        await asyncio.sleep(0)
                    ends.append(str(i))
                    active -= 1
                    if i == 2:
                        gate.set()
                    return str(i)
                ctx.tools.register(definition(work))
                ctx.tools.register(definition(work, name='write', concurrent=False))
                ctx.on('tools/result', lambda call, result, session: commits.append(call.call_id))
                await ctx.tools.execute(tuple(call(i, 'write' if i == 3 else 'work') for i in range(5)))
                self.assertEqual(dict(limit=expected['limit'], starts=starts, ends=ends,
                                      commits=commits, peak=peak, barrierOverlap=overlap), expected)

    async def test_executor_failure_cancels_peers_and_records_rest(self):
        ctx = await self.build(native=False, scheduling=True, concurrent=2)
        started = asyncio.Event()
        joined = []
        class BrokenExecutor:
            def describe(self, definitions):
                return ()
            async def execute(self, definition, request):
                if request.call_id == '0':
                    await started.wait()
                    return 'invalid'
                started.set()
                try:
                    await asyncio.Event().wait()
                finally:
                    await asyncio.sleep(0)
                    joined.append(request.call_id)
        ctx.tools.executor.set(BrokenExecutor())
        ctx.tools.register(definition(lambda args: 'unused'))
        session = ctx.sessions.create('failure')
        with self.assertRaises(TypeError):
            await ctx.tools.execute(tuple(call(i) for i in range(3)), session=session)
        self.assertEqual(joined, ['1'])
        results = [e for e in session.events if e.type == 'tool/result']
        self.assertEqual([e.call_id for e in results], ['0', '1', '2'])
        self.assertTrue(all(e.is_error for e in results))

    async def test_cancel_from_admission_observer(self):
        ctx = await self.build(scheduling=True)
        invoked = []
        ctx.tools.register(definition(lambda args: invoked.append(args)))
        session = ctx.sessions.create('observer')
        ctx.on('tools/call', lambda *args: asyncio.current_task().cancel())
        with self.assertRaises(asyncio.CancelledError):
            await ctx.tools.execute((call(0), call(1)), session=session)
        self.assertEqual(invoked, [])
        self.assertEqual([e.error['code'] for e in session.events if e.type == 'tool/result'],
                         ['ABORTED_BEFORE_DISPATCH'] * 2)

    async def test_loop_projects_ordered_results_into_next_request(self):
        from pydis.plugins import Loops, LlmRuntime, Projection, SystemPrompt
        from pydis.plugins.llm import LlmResponse, MockProvider
        from pydis.plugins.sessions import Message, FunctionCallOutput
        harness = await (Harness().plugin(Loops).plugin(Sessions).plugin(Projection)
                         .plugin(SystemPrompt).plugin(Tools, {'scheduling': True, 'concurrent': 2})
                         .plugin(ToolCalls).plugin(LlmRuntime).build())
        self.addAsyncCleanup(harness.aclose)
        ctx = harness.ctx
        gate = asyncio.Event()
        async def work(args):
            if args['index'] == 0:
                await gate.wait()
            else:
                gate.set()
            return str(args['index'])
        ctx.tools.register(definition(work))
        provider = MockProvider((LlmResponse((call(0), call(1))),
                                 LlmResponse((Message('assistant', 'Done'),))))
        ctx.llm.register('mock', provider)
        session = ctx.sessions.create('loop', provider='mock', model='mock')
        result = await asyncio.wait_for(session.run('Work'), 1)
        self.assertEqual(result.status, 'completed')
        self.assertEqual([item for item in provider.requests[1].input if isinstance(item, FunctionCallOutput)],
                         [FunctionCallOutput('0', '0'), FunctionCallOutput('1', '1')])
        assistant = next(e for e in session.events if e.type == 'assistant/message')
        self.assertEqual([e.assistant_seq for e in session.events if e.type == 'tool/call'],
                         [assistant.seq, assistant.seq])

    async def test_registration_unload_stops_batch_and_joins_cleanup(self):
        ctx = await self.build(scheduling=True, concurrent=2)
        ready = asyncio.Event()
        started, finished = [], []
        async def work(args):
            started.append(args['index'])
            if len(started) == 2:
                ready.set()
            try:
                await asyncio.Event().wait()
            finally:
                await asyncio.sleep(0)
                finished.append(args['index'])
        registration = ctx.tools.register(definition(work))
        task = asyncio.create_task(ctx.tools.execute(tuple(call(i) for i in range(4))))
        await asyncio.wait_for(ready.wait(), 1)
        registration.close()
        await registration.closed()
        with self.assertRaises(asyncio.CancelledError):
            await task
        self.assertEqual(started, [0, 1])
        self.assertEqual(set(finished), {0, 1})

    async def test_cancel_from_final_result_observer_preserves_completed_result(self):
        ctx = await self.build(scheduling=True)
        ctx.tools.register(definition(lambda args: 'done'))
        session = ctx.sessions.create('final-observer')
        listener = ctx.on('tools/result', lambda *args: asyncio.current_task().cancel())
        with self.assertRaises(asyncio.CancelledError):
            await ctx.tools.execute(call(0), session=session)
        results = [e for e in session.events if e.type == 'tool/result']
        self.assertEqual(len(results), 1)
        self.assertEqual(results[0].output, 'done')
        self.assertFalse(results[0].is_error)
        listener.close()
        self.assertEqual((await ctx.tools.execute(call(1))).output, 'done')
