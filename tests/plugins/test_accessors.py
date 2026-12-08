"""Computed properties use the caller's context and the registrar's lifetime."""
import json
from pathlib import Path
import unittest

from pydis.core import Context, Fiber


class Storage:
    def __init__(self, name):
        self.name = name

    def read(self):
        return self.name


def set_storage_name(ctx, value):
    ctx.storage.name = value
    return True


class AccessorTests(unittest.TestCase):
    def test_getter_is_lazy_uncached_and_receives_the_calling_context(self):
        ctx = Context()
        seen = []
        def get(caller):
            seen.append(caller)
            return len(seen)
        registration = ctx.accessor('sequence', get=get)
        child = ctx.extend()
        self.assertEqual(seen, [])
        self.assertEqual(child.sequence, 1)
        self.assertEqual(ctx.sequence, 2)
        self.assertEqual(child.sequence, 3)
        self.assertEqual(seen, [child, ctx, child])
        registration.close()
        with self.assertRaises(AttributeError):
            _ = child.sequence

    def test_setter_receives_caller_and_does_not_create_local_attribute(self):
        ctx = Context()
        seen = []
        def set_value(caller, value):
            seen.append((caller, value))
            return True
        ctx.accessor('value', get=lambda caller: None, set=set_value)
        child = ctx.extend()
        child.value = 4
        self.assertEqual(seen, [(child, 4)])
        self.assertNotIn('value', child.__dict__)
        self.assertIsNone(child.value)

    def test_service_lookup_and_update_do_not_invoke_accessor_hooks(self):
        ctx = Context()
        def unexpected(*args):
            self.fail('service methods must not invoke accessor hooks')
        ctx.accessor('value', get=unexpected, set=unexpected)
        self.assertIsNone(ctx.get('value'))
        with self.assertRaises(ValueError):
            ctx.set('value', 3)

    def test_getter_and_setter_errors_propagate_without_unregistering(self):
        ctx = Context()
        error = RuntimeError('hook failed')
        def fail(*args):
            raise error
        registration = ctx.accessor('value', get=fail, set=fail)
        with self.assertRaises(RuntimeError) as caught:
            _ = ctx.value
        self.assertIs(caught.exception, error)
        with self.assertRaises(RuntimeError) as caught:
            ctx.value = 2
        self.assertIs(caught.exception, error)
        self.assertEqual(ctx.fiber.get_effects(), [registration.metadata])
        registration.close()
        self.assertFalse(hasattr(ctx, 'value'))

    def test_rejected_setter_does_not_implicitly_rollback_user_side_effects(self):
        ctx = Context()
        seen = []
        def reject(caller, value):
            seen.append(value)
            return False
        ctx.accessor('value', get=lambda caller: 0, set=reject)
        with self.assertRaises(AttributeError):
            ctx.value = 1
        self.assertEqual(seen, [1])
        self.assertEqual(ctx.value, 0)

    def test_registration_conflicts_do_not_leave_effects(self):
        ctx = Context()
        original = ctx.accessor('value', get=lambda caller: 1)
        for register in [lambda: ctx.accessor('value', get=lambda caller: 2),
                         lambda: ctx.provide('value', 3),
                         lambda: ctx.isolate('value').provide('value', 4)]:
            with self.assertRaises(ValueError):
                register()
            self.assertEqual(ctx.fiber.get_effects(), [original.metadata])
            self.assertEqual(ctx.value, 1)

    def test_context_attribute_conflicts_are_rejected(self):
        ctx = Context()
        ctx.custom = 1
        for name in ['fiber', 'reflect', 'accessor', 'get', '_private', 'custom']:
            with self.subTest(name=name), self.assertRaises(ValueError):
                ctx.accessor(name, get=lambda caller: None)
        self.assertEqual(ctx.fiber.get_effects(), [])

    def test_removed_accessor_can_be_replaced_without_stale_handle_removal(self):
        ctx = Context()
        old = ctx.accessor('value', get=lambda caller: 1)
        old.close()
        replacement = ctx.reflect.accessor('value', get=lambda caller: 2)
        old.close()
        self.assertEqual(ctx.value, 2)
        self.assertEqual(ctx.fiber.get_effects(), [replacement.metadata])

    def test_setter_can_delegate_to_service_ownership_check(self):
        ctx = Context()
        ctx.provide('storage', 'disk')
        ctx.accessor('storage_value', get=lambda caller: caller.storage,
                     set=lambda caller, value: caller.set('storage', value))
        foreign = ctx.extend(fiber=Fiber())
        with self.assertRaises(PermissionError):
            foreign.storage_value = 'forbidden'
        self.assertEqual(ctx.storage, 'disk')
        ctx.storage_value = 'updated'
        self.assertEqual(foreign.storage_value, 'updated')


class AsyncAccessorTests(unittest.IsolatedAsyncioTestCase):
    async def test_declaring_fiber_owns_accessor_across_all_contexts(self):
        ctx = Context()
        owner = ctx.extend(fiber=Fiber())
        owner.accessor('owner_value', get=lambda caller: caller)
        ctx.accessor('root_value', get=lambda caller: 1)
        self.assertIs(ctx.owner_value, ctx)
        await owner.fiber.aclose()
        self.assertFalse(hasattr(ctx, 'owner_value'))
        self.assertFalse(hasattr(owner, 'owner_value'))
        self.assertEqual(owner.root_value, 1)
        await ctx.fiber.aclose()
        self.assertFalse(hasattr(owner, 'root_value'))

    async def test_inactive_fiber_cannot_register_accessor(self):
        ctx = Context()
        await ctx.fiber.aclose()
        with self.assertRaises(RuntimeError):
            ctx.accessor('value', get=lambda caller: 1)
        self.assertFalse(hasattr(ctx, 'value'))
        self.assertNotIn('value', ctx.reflect.props)

    async def test_recorded_source_traces(self):
        fixture = json.loads((Path(__file__).parents[1] / 'fixtures/fiber.json').read_text())
        expected = {case['name']: case['expected'] for case in fixture['cases']
                    if case['name'].startswith('accessor-')}
        self.assertEqual(set(expected), {'accessor-forwarding', 'accessor-declarations'})
        ctx = Context()
        ctx.provide('storage', Storage('disk'))
        isolated = ctx.isolate('storage')
        isolated.provide('storage', Storage('memory'))
        read = ctx.accessor('read', get=lambda caller: caller.storage.read)
        value = ctx.accessor('storage_value', get=lambda caller: caller.storage.name,
                             set=set_storage_name)
        out = [ctx.read(), isolated.read(), ctx.get('read') is None]
        isolated.storage_value = 'updated'
        out.extend([ctx.storage_value, isolated.storage_value, isolated.read()])
        ctx.set('storage', Storage('replacement'))
        out.extend([ctx.read(), isolated.read()])
        read.close()
        await read.closed()
        out.extend([not hasattr(ctx, 'read'), not hasattr(isolated, 'read')])
        value.close()
        self.assertEqual(out, expected['accessor-forwarding'])
        await ctx.fiber.aclose()

        ctx = Context()
        out = []
        readonly = ctx.accessor('computed', get=lambda caller: 42)
        with self.assertRaises(AttributeError):
            ctx.computed = 1
        out.append('readonly')
        with self.assertRaises(ValueError):
            ctx.accessor('computed', get=lambda caller: 0)
        out.append('duplicate')
        with self.assertRaises(ValueError):
            ctx.provide('computed', 0)
        out.extend(['accessor-conflict', ctx.computed])
        reject = ctx.accessor('rejected', get=lambda caller: 0, set=lambda caller, value: False)
        with self.assertRaises(AttributeError):
            ctx.rejected = 1
        out.append('rejected')
        readonly.close()
        replacement = ctx.provide('computed', 7)
        readonly.close()
        out.append(ctx.computed)
        replacement.close()
        with self.assertRaises(ValueError):
            ctx.accessor('computed', get=lambda caller: 0)
        out.append('service-conflict')
        reject.close()
        self.assertEqual(out, expected['accessor-declarations'])
        await ctx.fiber.aclose()
