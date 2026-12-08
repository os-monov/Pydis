"""Mixin forwarding, rollback, and grouped cleanup."""
import json
from pathlib import Path
import unittest

from pydis.core import Context, Fiber


class Counter:
    def __init__(self, value):
        self.value = value

    def read(self):
        return self.value


class MixinTests(unittest.TestCase):
    def test_member_list_and_none_target(self):
        ctx = Context()
        provision = ctx.provide('counter', Counter(1))
        mixin = ctx.mixin('counter', ['read', 'value'])
        self.assertEqual(ctx.read(), 1)
        ctx.value = 2
        self.assertEqual(ctx.counter.value, 2)
        ctx.set('counter', None)
        self.assertIsNone(ctx.read)
        with self.assertRaises(AttributeError):
            ctx.value = 3
        provision.close()
        self.assertIsNone(ctx.read)
        mixin.close()
        self.assertFalse(hasattr(ctx, 'read'))

    def test_rollback_preserves_existing_accessors_and_registration_count(self):
        ctx = Context()
        ctx.provide('counter', Counter(1))
        existing = ctx.accessor('collision', get=lambda caller: 10)
        before = ctx.fiber.get_effects()
        with self.assertRaises(ValueError):
            ctx.mixin('counter', {'read': 'temporary', 'value': 'collision'})
        self.assertFalse(hasattr(ctx, 'temporary'))
        self.assertEqual(ctx.collision, 10)
        self.assertEqual(ctx.fiber.get_effects(), before)
        existing.close()

    def test_mixin_groups_children_under_one_effect(self):
        ctx = Context()
        ctx.provide('counter', Counter(1))
        handle = ctx.mixin('counter', ['read', 'value'])
        self.assertEqual(len(handle.metadata.children), 2)
        self.assertIn(handle.metadata, ctx.fiber.get_effects())
        handle.close()
        handle.close()
        self.assertFalse(hasattr(ctx, 'read'))
        self.assertFalse(hasattr(ctx, 'value'))
        self.assertIsInstance(ctx.counter, Counter)

    def test_saved_bound_method_keeps_old_service_but_fresh_lookup_resolves_again(self):
        ctx = Context()
        ctx.provide('counter', Counter(1))
        ctx.mixin('counter', ['read'])
        saved = ctx.read
        ctx.set('counter', Counter(2))
        self.assertEqual(saved(), 1)
        self.assertEqual(ctx.read(), 2)


class AsyncMixinTests(unittest.IsolatedAsyncioTestCase):
    async def test_registrar_fiber_owns_forwarding_across_contexts(self):
        ctx = Context()
        owner = ctx.extend(fiber=Fiber())
        ctx.provide('counter', Counter(1))
        owner.mixin('counter', ['read'])
        self.assertEqual(ctx.read(), 1)
        await owner.fiber.aclose()
        self.assertFalse(hasattr(ctx, 'read'))
        self.assertIsInstance(ctx.counter, Counter)
        await ctx.fiber.aclose()

    async def test_recorded_forwarding_trace(self):
        fixture = json.loads((Path(__file__).parents[1] / 'fixtures/fiber.json').read_text())
        expected = next(c['expected'] for c in fixture['cases'] if c['name'] == 'mixin-forwarding')
        ctx = Context()
        ctx.provide('counter', Counter(1))
        isolated = ctx.isolate('counter')
        local = isolated.provide('counter', Counter(10))
        handle = ctx.mixin('counter', {'read': 'read_count', 'value': 'count'})
        out = [ctx.read_count(), isolated.read_count()]
        isolated.count = 20
        out.extend([ctx.count, isolated.count, isolated.read_count()])
        ctx.set('counter', Counter(2))
        out.append(ctx.read_count())
        with self.assertRaises(ValueError):
            ctx.mixin('counter', {'read': 'rolled_back', 'value': 'count'})
        out.extend(['conflict', not hasattr(ctx, 'rolled_back'), ctx.count])
        local.close()
        out.append(isolated.read_count is None)
        handle.close()
        out.extend([not hasattr(ctx, 'read_count'), not hasattr(isolated, 'count')])
        self.assertEqual(out, expected)
        await ctx.fiber.aclose()
