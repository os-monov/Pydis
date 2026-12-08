"""Context-based event filtering and source comparisons."""
import json
from pathlib import Path
import unittest

from pydis.core import Context, Fiber


class FilteringTests(unittest.IsolatedAsyncioTestCase):
    def test_filters_use_registration_context_not_emitter(self):
        ctx = Context()
        child = ctx.extend(fiber=Fiber())
        seen = []
        ctx.on('event', lambda: seen.append('root'))
        child.on('event', lambda: seen.append('child'))
        ctx.emit('event', filter=lambda owner: owner.fiber is child.fiber)
        child.emit('event', filter=lambda owner: owner is ctx)
        self.assertEqual(seen, ['child', 'root'])

    def test_filter_failure_prevents_all_callbacks_and_rejects_async_results(self):
        ctx = Context()
        ctx.on('event', lambda: self.fail('listener ran'))
        async def predicate(owner):
            return True
        with self.assertRaises(TypeError):
            ctx.emit('event', filter=predicate)
        def fail(owner):
            raise ValueError('filter')
        with self.assertRaisesRegex(ValueError, 'filter'):
            ctx.emit('event', filter=fail)

    async def test_filtering_preserves_once_registration_and_cleanup(self):
        ctx = Context()
        child = ctx.extend(fiber=Fiber())
        seen = []
        child.once('event', lambda: seen.append('once'))
        ctx.emit('event', filter=lambda owner: False)
        ctx.emit('event', filter=lambda owner: owner is child)
        ctx.emit('event')
        self.assertEqual(seen, ['once'])
        child.on('event', lambda: seen.append('removed'))
        await child.fiber.aclose()
        ctx.emit('event')
        self.assertEqual(seen, ['once'])
        await ctx.fiber.aclose()

    async def test_late_predicate_failure_prevents_delivery_in_all_modes(self):
        for mode in ['emit', 'bail', 'serial', 'parallel', 'waterfall']:
            with self.subTest(mode=mode):
                ctx = Context()
                child = ctx.extend()
                ctx.on('event', lambda *args: self.fail('selected listener ran'))
                child.on('event', lambda *args: self.fail('listener ran'))
                def predicate(owner):
                    if owner is child:
                        raise ValueError('selection failed')
                    return True
                args = (lambda: self.fail('terminal ran'),) if mode == 'waterfall' else ()
                with self.assertRaisesRegex(ValueError, 'selection failed'):
                    result = getattr(ctx, mode)('event', *args, filter=predicate)
                    if mode in ['serial', 'parallel']:
                        await result
                await ctx.fiber.aclose()

    async def test_empty_selection_and_unfiltered_dispatch(self):
        ctx = Context()
        seen = []
        ctx.on('event', lambda: seen.append('called'))
        for mode in ['emit', 'bail', 'serial', 'parallel']:
            result = getattr(ctx, mode)('event', filter=lambda owner: False)
            if mode in ['serial', 'parallel']:
                result = await result
            self.assertIsNone(result)
        self.assertEqual(ctx.waterfall('event', lambda: 'terminal', filter=lambda owner: False), 'terminal')
        ctx.emit('missing', filter=lambda owner: self.fail('no listener to filter'))
        self.assertEqual(seen, [])
        ctx.emit('event')
        self.assertEqual(seen, ['called'])
        await ctx.fiber.aclose()

    async def test_recorded_source_traces(self):
        fixture = json.loads((Path(__file__).parents[1] / 'fixtures/fiber.json').read_text())
        expected = {c['name']: c['expected'] for c in fixture['cases'] if c['name'].startswith('targeting-')}
        self.assertEqual(len(expected), 2)
        ctx = Context()
        child = ctx.extend()
        out = []
        ctx.on('sample', lambda: out.append('root'))
        child.on('sample', lambda: out.append('child'))
        for mode in ['emit', 'bail', 'serial', 'parallel']:
            out.append(mode)
            result = getattr(ctx, mode)('sample', filter=lambda owner: owner is child)
            if mode in ['serial', 'parallel']:
                await result
        def wrap(label):
            def listener(next):
                out.append(label)
                return next()
            return listener
        child.on('wrap', wrap('child-wrap'))
        ctx.on('wrap', wrap('root-wrap'))
        ctx.waterfall('wrap', lambda: out.append('final'), filter=lambda owner: owner is child)
        self.assertEqual(out, expected['targeting-modes'])
        await ctx.fiber.aclose()

        ctx = Context()
        out = []
        ctx.on('sample', lambda: out.append('first'))
        remove = ctx.on('sample', lambda: out.append('removed'))
        ctx.on('sample', lambda: out.append('last'))
        filtered = False
        def predicate(owner):
            nonlocal filtered
            if not filtered:
                filtered = True
                remove.close()
                ctx.on('sample', lambda: out.append('new'))
            return True
        ctx.emit('sample', filter=predicate)
        self.assertEqual(out, expected['targeting-filter-mutation'])
        await ctx.fiber.aclose()


class UnfilteredTests(unittest.IsolatedAsyncioTestCase):
    async def test_unfiltered_bypasses_predicate_but_not_event_name(self):
        ctx = Context()
        seen = []
        ctx.on('event', lambda: seen.append('audit'), unfiltered=True)
        def forbidden(owner):
            self.fail('predicate evaluated for unfiltered listener')
        ctx.emit('other', filter=forbidden)
        ctx.emit('event', filter=forbidden)
        self.assertEqual(seen, ['audit'])
        await ctx.fiber.aclose()

    async def test_once_prepend_duplicates_and_fiber_cleanup(self):
        ctx = Context()
        child = ctx.extend(fiber=Fiber())
        seen = []
        callback = lambda: seen.append('audit')
        first = child.on('event', callback, unfiltered=True)
        child.on('event', callback, unfiltered=True)
        child.once('event', lambda: seen.append('once'), prepend=True, unfiltered=True)
        ctx.emit('event', filter=lambda owner: False)
        self.assertEqual(seen, ['once', 'audit', 'audit'])
        first.close()
        ctx.emit('event', filter=lambda owner: False)
        self.assertEqual(seen, ['once', 'audit', 'audit', 'audit'])
        await child.fiber.aclose()
        ctx.emit('event', filter=lambda owner: False)
        self.assertEqual(len(seen), 4)
        await ctx.fiber.aclose()

    async def test_unfiltered_does_not_bypass_selection_errors(self):
        ctx = Context()
        ctx.on('event', lambda: self.fail('delivery before selection completed'), unfiltered=True)
        ctx.on('event', lambda: self.fail('ordinary callback ran'))
        def fail(owner):
            raise ValueError('predicate failed')
        with self.assertRaisesRegex(ValueError, 'predicate failed'):
            ctx.emit('event', filter=fail)
        await ctx.fiber.aclose()

    async def test_unfiltered_respects_bail_and_delivery_errors(self):
        ctx = Context()
        first = ctx.on('event', lambda: 0, unfiltered=True)
        ctx.on('event', lambda: self.fail('bail did not stop'), unfiltered=True)
        self.assertEqual(ctx.bail('event', filter=lambda owner: False), 0)
        self.assertEqual(await ctx.serial('event', filter=lambda owner: False), 0)
        first.close()
        def fail():
            raise ValueError('listener failed')
        ctx.on('event', fail, prepend=True, unfiltered=True)
        with self.assertRaisesRegex(ValueError, 'listener failed'):
            ctx.emit('event', filter=lambda owner: False)
        await ctx.fiber.aclose()

    async def test_recorded_source_trace(self):
        fixture = json.loads((Path(__file__).parents[1] / 'fixtures/fiber.json').read_text())
        expected = next(c['expected'] for c in fixture['cases'] if c['name'] == 'unfiltered-modes')
        ctx = Context()
        out = []
        ctx.on('sample', lambda: out.append('filtered'))
        ctx.on('sample', lambda: out.append('audit'), unfiltered=True)
        for mode in ['emit', 'bail', 'serial', 'parallel']:
            out.append(mode)
            result = getattr(ctx, mode)('sample', filter=lambda owner: False)
            if mode in ['serial', 'parallel']:
                await result
        def wrap(label):
            def callback(next):
                out.append(label)
                return next()
            return callback
        ctx.on('wrap', wrap('filtered-wrap'))
        ctx.on('wrap', wrap('audit-wrap'), unfiltered=True)
        ctx.waterfall('wrap', lambda: out.append('final'), filter=lambda owner: False)
        ctx.once('once', lambda: out.append('once'), unfiltered=True)
        ctx.emit('once', filter=lambda owner: False)
        ctx.emit('once', filter=lambda owner: False)
        self.assertEqual(out, expected)
        await ctx.fiber.aclose()
