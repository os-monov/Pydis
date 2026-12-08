"""Snapshot event dispatch, listener lifetimes, and Context-bound buses."""
import json
from pathlib import Path
import unittest
from unittest.mock import AsyncMock

from pydis.core import Context, EventsService, Fiber


class EventsTests(unittest.TestCase):
    def test_duplicates_have_independent_idempotent_handles(self):
        ctx = Context()
        seen = []
        callback = lambda value: seen.append(value)
        first = ctx.on('event', callback)
        second = ctx.on('event', callback)
        ctx.emit('event', 1)
        first.close()
        first.close()
        ctx.emit('event', 2)
        second.close()
        ctx.emit('event', 3)
        self.assertEqual(seen, [1, 1, 2])
        self.assertEqual(ctx.fiber.get_effects(), [])

    def test_prepend_order_arguments_and_ignored_results(self):
        ctx = Context()
        seen = []
        ctx.on('event', lambda *args: seen.append(('last', args)))
        ctx.on('event', lambda *args: seen.append(('middle', args)), prepend=True)
        ctx.on('event', lambda *args: seen.append(('first', args)), prepend=True)
        self.assertIsNone(ctx.emit('event', 1, 'two'))
        self.assertEqual(seen, [(name, (1, 'two')) for name in ['first', 'middle', 'last']])
        self.assertIsNone(ctx.emit('missing'))

    def test_async_listeners_register_but_sync_dispatch_rejects_results(self):
        ctx = Context()
        callback = AsyncMock()
        registration = ctx.on('event', callback)
        for dispatch in [ctx.emit, ctx.bail]:
            with self.assertRaises(TypeError):
                dispatch('event')
        callback.assert_not_awaited()
        registration.close()
        self.assertEqual(ctx.fiber.get_effects(), [])

    def test_unexpected_coroutine_result_is_closed_and_rejected(self):
        ctx = Context()
        seen = []
        async def work():
            seen.append('async')
        coroutine = work()
        ctx.on('event', lambda: coroutine)
        ctx.on('event', lambda: seen.append('later'))
        with self.assertRaises(TypeError):
            ctx.emit('event')
        self.assertIsNone(coroutine.cr_frame)
        self.assertEqual(seen, [])

    def test_isolated_default_bus_is_a_deliberate_python_bootstrap_adaptation(self):
        ctx = Context()
        isolated = ctx.isolate('events')
        isolated.provide('events', EventsService(isolated))
        seen = []
        ctx.on('event', lambda: seen.append('root'))
        isolated.on('event', lambda: seen.append('isolated'))
        ctx.emit('event')
        self.assertEqual(seen, ['root'])
        isolated.emit('event')
        self.assertEqual(seen, ['root', 'isolated'])

    def test_distinct_roots_have_independent_buses(self):
        first, second = Context(), Context()
        seen = []
        first.on('event', lambda: seen.append('first'))
        second.emit('event')
        self.assertEqual(seen, [])

    def test_recorded_synchronous_traces(self):
        fixture = json.loads((Path(__file__).parents[1] / 'fixtures/fiber.json').read_text())
        cases = [case for case in fixture['cases'] if case['name'] in {
            'events-mutation', 'events-once', 'events-failure', 'events-reentrant'}]
        self.assertEqual(len(cases), 4)
        for case in cases:
            with self.subTest(case=case['name']):
                ctx = Context()
                out = []
                if case['name'] == 'events-mutation':
                    added = False
                    def first():
                        nonlocal added
                        out.append('first')
                        remove.close()
                        if not added:
                            added = True
                            ctx.on('sample', lambda: out.append('new'))
                    ctx.on('sample', first)
                    remove = ctx.on('sample', lambda: out.append('removed'))
                    ctx.on('sample', lambda: out.append('prepend'), prepend=True)
                    ctx.emit('sample')
                    out.append('again')
                    ctx.emit('sample')
                elif case['name'] == 'events-once':
                    def once(value):
                        out.append(value)
                        ctx.emit('sample', 'nested')
                    ctx.once('sample', once)
                    ctx.on('sample', lambda value: out.append('regular:' + value))
                    ctx.emit('sample', 'outer')
                    ctx.emit('sample', 'again')
                elif case['name'] == 'events-failure':
                    def fail():
                        out.append('bad')
                        raise ValueError('failed')
                    ctx.once('sample', fail)
                    ctx.on('sample', lambda: out.append('later'))
                    with self.assertRaises(ValueError):
                        ctx.emit('sample')
                    out.append('error')
                    ctx.emit('sample')
                else:
                    nested = False
                    def recurse():
                        nonlocal nested
                        if not nested:
                            nested = True
                            ctx.emit('sample')
                    ctx.on('sample', recurse)
                    ctx.once('sample', lambda: out.append('once'))
                    ctx.emit('sample')
                    ctx.emit('sample')
                self.assertEqual(out, case['expected'])


class AsyncEventsTests(unittest.IsolatedAsyncioTestCase):
    async def test_listener_owner_is_caller_even_for_direct_service_access(self):
        ctx = Context()
        child = ctx.extend(fiber=Fiber())
        seen = []
        ctx.on('event', lambda: seen.append('root'))
        child.events.on('event', lambda: seen.append('child'))
        child.once('event', lambda: seen.append('once'))
        self.assertEqual(len(ctx.fiber.get_effects()), 1)
        self.assertEqual(len(child.fiber.get_effects()), 2)
        await child.fiber.aclose()
        ctx.emit('event')
        self.assertEqual(seen, ['root'])
        with self.assertRaises(RuntimeError):
            child.on('event', lambda: None)
        await ctx.fiber.aclose()
        ctx.emit('event')
        self.assertEqual(seen, ['root'])

    async def test_recorded_isolated_provided_bus(self):
        fixture = json.loads((Path(__file__).parents[1] / 'fixtures/fiber.json').read_text())
        expected = next(c['expected'] for c in fixture['cases'] if c['name'] == 'events-isolation')
        ctx = Context()
        ctx.provide('bus', EventsService(ctx))
        ctx.mixin('bus', {'on': 'subscribe', 'emit': 'publish'})
        isolated = ctx.isolate('bus')
        isolated.provide('bus', EventsService(isolated))
        out = []
        root_listener = ctx.subscribe('sample', lambda: out.append('root'))
        local = isolated.subscribe('sample', lambda: out.append('local'))
        ctx.publish('sample')
        isolated.publish('sample')
        local.close()
        isolated.publish('sample')
        ctx.publish('sample')
        root_listener.close()
        self.assertEqual(out, expected)
        await ctx.fiber.aclose()
