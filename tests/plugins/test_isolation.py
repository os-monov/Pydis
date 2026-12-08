"""Service scopes select implementations without changing lifecycle ownership."""
import json
from pathlib import Path
import unittest
from unittest.mock import patch

from pydis.core import Context, Fiber


class IsolationTests(unittest.TestCase):
    def test_isolation_creates_no_fiber_and_changes_only_one_service(self):
        ctx = Context()
        ctx.provide('storage', 'disk')
        logger = object()
        ctx.provide('logger', logger)
        with patch('pydis.core.context.Fiber', side_effect=AssertionError('new owner')):
            child = ctx.isolate('storage')
        self.assertIsNot(child, ctx)
        self.assertIs(child.fiber, ctx.fiber)
        self.assertIs(child.root, ctx)
        self.assertIsNone(child.get('storage'))
        with self.assertRaises(AttributeError):
            _ = child.storage
        self.assertIs(child.logger, logger)
        child.provide('storage', 'memory')
        self.assertEqual(ctx.storage, 'disk')
        self.assertEqual(child.storage, 'memory')

    def test_unrelated_services_provided_later_are_visible_in_nested_scopes(self):
        ctx = Context()
        child = ctx.isolate('storage').isolate('logger').extend()
        ctx.provide('clock', 'late')
        self.assertEqual(child.clock, 'late')
        ctx.provide('storage', 'hidden')
        self.assertIsNone(child.get('storage'))

    def test_nested_isolation_preserves_other_overrides(self):
        ctx = Context()
        child = ctx.isolate('storage')
        child.provide('storage', 'memory')
        nested = child.isolate('logger')
        nested.provide('logger', 'local')
        self.assertEqual(nested.storage, 'memory')
        self.assertIsNone(child.get('logger'))
        self.assertEqual(nested.extend().logger, 'local')
        sibling = child.isolate('storage')
        self.assertIsNone(sibling.get('storage'))

    def test_missing_scoped_writes_cannot_shadow_declared_services(self):
        ctx = Context()
        registration = ctx.provide('storage', 'disk')
        isolated = ctx.isolate('storage')
        for target in [isolated, ctx]:
            if target is ctx:
                registration.close()
            with self.assertRaises(ValueError):
                target.storage = 'not provided'
            self.assertNotIn('storage', target.__dict__)

    def test_falsy_values_do_not_fall_back_to_parent(self):
        ctx = Context()
        ctx.provide('storage', 'disk')
        for value in [None, False, 0, '']:
            child = ctx.isolate('storage')
            registration = child.provide('storage', value)
            self.assertIs(child.storage, value)
            self.assertEqual(ctx.storage, 'disk')
            registration.close()
            self.assertFalse(hasattr(child, 'storage'))

    def test_labels_are_identity_tokens(self):
        ctx = Context()
        for invalid in ['scope', 1, [], {}]:
            with self.subTest(label=invalid), self.assertRaises(TypeError):
                ctx.isolate('storage', invalid)
        a = ctx.isolate('storage', object())
        b = ctx.isolate('storage', object())
        a.provide('storage', 'a')
        self.assertIsNone(b.get('storage'))

    def test_reflection_methods_resolve_the_receiving_context_scope(self):
        ctx = Context()
        child = ctx.isolate('storage')
        ctx.reflect.provide('storage', 'disk')
        registration = child.reflect.provide('storage', 'memory')
        self.assertEqual(ctx.reflect.get('storage'), 'disk')
        self.assertEqual(child.reflect.get('storage'), 'memory')
        self.assertTrue(child.reflect.set('storage', 'updated'))
        self.assertEqual(child.storage, 'updated')
        registration.close()
        self.assertIsNone(child.reflect.get('storage'))
        self.assertEqual(ctx.storage, 'disk')

    def test_scope_records_do_not_allow_context_attribute_collisions(self):
        ctx = Context().isolate('storage')
        for name in ['reflect', 'isolate']:
            with self.assertRaises(ValueError):
                ctx.provide(name, object())


class AsyncIsolationTests(unittest.IsolatedAsyncioTestCase):
    async def test_shared_owner_closes_both_scopes(self):
        ctx = Context()
        child = ctx.isolate('storage')
        ctx.provide('storage', 'disk')
        child.provide('storage', 'memory')
        self.assertEqual(len(ctx.fiber.get_effects()), 2)
        await ctx.fiber.aclose()
        self.assertIsNone(ctx.get('storage'))
        self.assertIsNone(child.get('storage'))
        self.assertEqual(ctx.fiber.get_effects(), [])

    async def test_independent_owner_only_closes_its_scope(self):
        ctx = Context()
        child = ctx.extend(fiber=Fiber()).isolate('storage')
        ctx.provide('storage', 'disk')
        child.provide('storage', 'memory')
        await child.fiber.aclose()
        self.assertEqual(ctx.storage, 'disk')
        self.assertIsNone(child.get('storage'))
        with self.assertRaises(RuntimeError):
            child.provide('storage', 'again')
        await ctx.fiber.aclose()

    async def test_recorded_source_traces(self):
        fixture = json.loads((Path(__file__).parents[1] / 'fixtures/fiber.json').read_text())
        expected = {case['name']: case['expected'] for case in fixture['cases']
                    if case['name'].startswith('isolation-')}
        self.assertEqual(set(expected), {'isolation-basic', 'isolation-labels', 'isolation-ownership'})
        ctx = Context()
        isolated = ctx.isolate('storage')
        child = isolated.extend()
        disk = ctx.provide('storage', 'disk')
        clock = ctx.provide('clock', 'clock')
        out = [isolated is not ctx, isolated.fiber is ctx.fiber,
               isolated.root is ctx, isolated.get('storage') is None, child.clock]
        with self.assertRaises(ValueError):
            isolated.storage = 'bad'
        out.append('missing')
        memory = isolated.provide('storage', 'memory')
        out.extend([ctx.storage, child.storage, child.set('storage', 'updated'), isolated.storage, ctx.storage])
        nested = child.isolate('storage')
        out.extend([nested.get('storage') is None, nested.clock])
        memory.close()
        await memory.closed()
        out.extend([child.get('storage') is None, ctx.storage])
        replacement = isolated.provide('storage', 'replacement')
        memory.close()
        out.append(child.storage)
        replacement.close()
        disk.close()
        clock.close()
        self.assertEqual(out, expected['isolation-basic'])
        await ctx.fiber.aclose()

        ctx = Context()
        label = object()
        a, b = ctx.isolate('storage', label), ctx.isolate('storage', label)
        fresh = ctx.isolate('storage')
        registration = a.provide('storage', 'shared')
        out = [b.storage, fresh.get('storage') is None, ctx.get('storage') is None]
        with self.assertRaises(ValueError):
            b.provide('storage', 'duplicate')
        out.append('duplicate')
        b.storage = 'updated'
        out.extend([a.storage, a.isolate('storage', label).storage])
        out.append(ctx.isolate('alias', label).get('alias'))
        other = Context()
        separate = other.isolate('storage', label)
        out.append(separate.get('storage') is None)
        other_registration = separate.provide('storage', 'other-root')
        registration.close()
        await registration.closed()
        out.extend([b.get('storage') is None, separate.storage])
        other_registration.close()
        self.assertEqual(out, expected['isolation-labels'])
        await ctx.fiber.aclose()
        await other.fiber.aclose()

        ctx, owner = Context(), Context()
        disk = ctx.provide('storage', 'disk')
        isolated = ctx.extend(fiber=owner.fiber).isolate('storage')
        memory = isolated.provide('storage', 'memory')
        foreign = isolated.extend(fiber=ctx.fiber)
        with self.assertRaises(PermissionError):
            foreign.set('storage', 'bad')
        out = ['foreign', ctx.storage, foreign.storage]
        memory.close()
        await memory.closed()
        out.extend([isolated.get('storage') is None, ctx.storage])
        disk.close()
        self.assertEqual(out, expected['isolation-ownership'])
        await ctx.fiber.aclose()
        await owner.fiber.aclose()
