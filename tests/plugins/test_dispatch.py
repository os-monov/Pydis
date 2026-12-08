"""Dispatch strategies, failures, cancellation, and executed source comparisons."""
import asyncio
import json
from pathlib import Path
import unittest

from pydis.core import Context


class DispatchTests(unittest.TestCase):
    def test_bail_uses_identity_not_truthiness(self):
        for value in [0, '', [], {}, None, False]:
            with self.subTest(value=value):
                ctx = Context()
                ctx.on('query', lambda: value)
                ctx.on('query', lambda: 'fallback')
                result = ctx.bail('query')
                self.assertIs(result, value if value is not None and value is not False else 'fallback')

    def test_waterfall_can_veto_or_wrap_final_callback(self):
        ctx = Context()
        ctx.on('wrap', lambda value, next: next() + value)
        self.assertEqual(ctx.waterfall('wrap', 2, lambda: 3), 5)
        veto = ctx.on('wrap', lambda value, next: 'veto', prepend=True)
        self.assertEqual(ctx.waterfall('wrap', 2, lambda: self.fail('veto ignored')), 'veto')
        veto.close()

    def test_waterfall_validates_final_callback_and_guards_next(self):
        ctx = Context()
        for args in [(), (3,)]:
            with self.assertRaises(TypeError):
                ctx.waterfall('wrap', *args)
        calls = []
        def twice(next):
            next()
            return next()
        ctx.on('wrap', twice)
        with self.assertRaisesRegex(RuntimeError, 'multiple times'):
            ctx.waterfall('wrap', lambda: calls.append('final'))
        self.assertEqual(calls, ['final'])


class AsyncDispatchTests(unittest.IsolatedAsyncioTestCase):
    async def test_parallel_waits_for_siblings_and_orders_errors_by_registration(self):
        ctx = Context()
        gate = asyncio.Event()
        started = asyncio.Event()
        completed = []
        async def slow():
            started.set()
            await gate.wait()
            completed.append('slow')
            raise ValueError('first')
        def fast():
            raise RuntimeError('second')
        ctx.on('event', slow)
        ctx.on('event', fast)
        task = asyncio.create_task(ctx.parallel('event'))
        await started.wait()
        await asyncio.sleep(0)
        self.assertFalse(task.done())
        gate.set()
        with self.assertRaises(ExceptionGroup) as caught:
            await task
        self.assertEqual([str(e) for e in caught.exception.exceptions], ['first', 'second'])
        self.assertEqual(completed, ['slow'])

    async def test_parallel_ignores_returned_exception_objects(self):
        ctx = Context()
        ctx.on('event', lambda: ValueError('a value, not a raised error'))
        await ctx.parallel('event')

    async def test_listener_cancellation_is_grouped_without_canceling_siblings(self):
        ctx = Context()
        seen = []
        async def canceled():
            raise asyncio.CancelledError()
        async def sibling():
            await asyncio.sleep(0)
            seen.append('finished')
        ctx.on('event', canceled)
        ctx.on('event', sibling)
        with self.assertRaises(BaseExceptionGroup) as caught:
            await ctx.parallel('event')
        self.assertIsInstance(caught.exception.exceptions[0], asyncio.CancelledError)
        self.assertEqual(seen, ['finished'])

    async def test_canceling_parallel_joins_listener_finalizers(self):
        ctx = Context()
        started = asyncio.Event()
        finished = []
        async def listener():
            started.set()
            try:
                await asyncio.Future()
            finally:
                await asyncio.sleep(0)
                finished.append('closed')
        ctx.on('event', listener)
        ctx.on('event', listener)
        task = asyncio.create_task(ctx.parallel('event'))
        await started.wait()
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        self.assertEqual(finished, ['closed', 'closed'])

    async def test_serial_snapshot_and_cancellation(self):
        ctx = Context()
        started = asyncio.Event()
        finished = []
        async def listener():
            started.set()
            try:
                await asyncio.Future()
            finally:
                finished.append('closed')
        ctx.once('event', listener)
        ctx.on('event', lambda: finished.append('skipped'))
        task = asyncio.create_task(ctx.serial('event'))
        await started.wait()
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        self.assertEqual(finished, ['closed'])
        self.assertEqual(len(ctx.fiber.get_effects()), 1)

    async def test_serial_removal_during_await_does_not_change_snapshot(self):
        ctx = Context()
        started, gate = asyncio.Event(), asyncio.Event()
        out = []
        async def first():
            started.set()
            await gate.wait()
        ctx.on('event', first)
        second = ctx.on('event', lambda: out.append('second'))
        task = asyncio.create_task(ctx.serial('event'))
        await started.wait()
        second.close()
        ctx.on('event', lambda: out.append('new'))
        gate.set()
        await task
        self.assertEqual(out, ['second'])

    async def test_custom_awaitables_and_futures(self):
        class Immediate:
            def __await__(self):
                yield from ()
                return 0
        ctx = Context()
        ctx.on('event', lambda: Immediate())
        self.assertEqual(await ctx.serial('event'), 0)
        await ctx.parallel('event')
        future = asyncio.get_running_loop().create_future()
        future.set_result('future')
        ctx.on('future', lambda: future)
        self.assertEqual(await ctx.serial('future'), 'future')

    async def test_empty_dispatch_and_serial_failure(self):
        ctx = Context()
        self.assertIsNone(await ctx.parallel('empty'))
        self.assertIsNone(await ctx.serial('empty'))
        self.assertIsNone(ctx.bail('empty'))
        self.assertEqual(ctx.waterfall('empty', lambda: 4), 4)
        async def fail():
            raise ValueError('failed')
        ctx.on('event', fail)
        ctx.on('event', lambda: self.fail('must not continue'))
        with self.assertRaises(ValueError):
            await ctx.serial('event')

    async def test_async_waterfall_snapshot_and_cancellation(self):
        ctx = Context()
        started = asyncio.Event()
        closed = []
        async def wrap(next):
            started.set()
            try:
                return await next()
            finally:
                closed.append('wrapper')
        async def inner():
            try:
                await asyncio.Future()
            finally:
                closed.append('inner')
        ctx.on('wrap', wrap)
        pending = ctx.waterfall('wrap', inner)
        ctx.on('wrap', lambda next: self.fail('not in original snapshot'))
        task = asyncio.create_task(pending)
        await started.wait()
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        self.assertEqual(closed, ['inner', 'wrapper'])

    async def test_recorded_source_traces(self):
        fixture = json.loads((Path(__file__).parents[1] / 'fixtures/fiber.json').read_text())
        cases = [c for c in fixture['cases'] if c['name'].startswith('dispatch-')]
        self.assertEqual(len(cases), 5)
        for case in cases:
            with self.subTest(case=case['name']):
                ctx = Context()
                out = []
                if case['name'] == 'dispatch-bail':
                    for value in [0, '', False, None, 'handled']:
                        def first():
                            out.append('first')
                            return False
                        def second():
                            out.append('second')
                            return value
                        def third():
                            out.append('third')
                            return 'fallback'
                        handles = [ctx.on('query', cb) for cb in [first, second, third]]
                        out.append(ctx.bail('query'))
                        for handle in handles:
                            handle.close()
                elif case['name'] == 'dispatch-serial':
                    async def first(value):
                        out.append('start:' + value)
                        await asyncio.sleep(0)
                        out.append('end')
                        return False
                    def handled():
                        out.append('handled')
                        return 0
                    ctx.on('query', first)
                    ctx.on('query', lambda value: handled())
                    ctx.on('query', lambda value: out.append('skipped'))
                    out.append(await ctx.serial('query', 'request'))
                elif case['name'] == 'dispatch-parallel':
                    gate = asyncio.Event()
                    async def first():
                        out.append('first')
                        await gate.wait()
                        out.append('first-end')
                        raise ValueError('first-error')
                    def second():
                        out.append('second')
                        raise ValueError('second-error')
                    def third():
                        out.append('third')
                        gate.set()
                    for cb in [first, second, third]:
                        ctx.on('query', cb)
                    with self.assertRaises(ExceptionGroup) as caught:
                        await ctx.parallel('query')
                    out.extend(str(e) for e in caught.exception.exceptions)
                elif case['name'] == 'dispatch-waterfall':
                    def outer(value, next):
                        out.append('outer:' + value)
                        result = next()
                        out.append('outer-end')
                        return result + 1
                    def inner(value, next):
                        out.append('inner:' + value)
                        return next() * 2
                    def final():
                        out.append('final')
                        return 3
                    first, second = ctx.on('wrap', outer), ctx.on('wrap', inner)
                    out.append(ctx.waterfall('wrap', 'data', final))
                    first.close()
                    second.close()
                    def veto(next):
                        out.append('veto')
                        return 'stop'
                    handle = ctx.on('wrap', veto)
                    out.append(ctx.waterfall('wrap', lambda: out.append('skipped')))
                    handle.close()
                    def twice(next):
                        next()
                        return next()
                    ctx.on('wrap', twice)
                    with self.assertRaises(RuntimeError) as caught:
                        ctx.waterfall('wrap', lambda: out.append('one-final'))
                    out.append(str(caught.exception))
                else:
                    async def outer(value, next):
                        out.append('before:' + value)
                        result = await next()
                        out.append('after')
                        return result + 1
                    async def final():
                        out.append('final')
                        return 4
                    ctx.on('wrap', outer)
                    out.append(await ctx.waterfall('wrap', 'data', final))
                self.assertEqual(out, case['expected'])
                await ctx.fiber.aclose()
