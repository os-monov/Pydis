"""Shared service lookup and effect-owned availability."""
import json
from pathlib import Path
import unittest
from unittest.mock import Mock

from pydis.core import Context, Fiber


class ServiceTests(unittest.TestCase):
    def test_lookup_preserves_identity_and_method_receiver(self):
        class Storage:
            def __init__(self):
                self.files = {'notes': 'contents'}

            def read(self, name):
                return self.files[name]

        ctx = Context()
        storage = Storage()
        registration = ctx.provide('storage', storage)
        self.assertIs(ctx.storage, storage)
        self.assertIs(ctx.get('storage'), storage)
        self.assertEqual(ctx.storage.read('notes'), 'contents')
        self.assertEqual(len(ctx.fiber.get_effects()), 1)
        registration.close()
        self.assertEqual(ctx.fiber.get_effects(), [])
        self.assertIsNone(ctx.get('storage'))
        with self.assertRaises(AttributeError):
            _ = ctx.storage

    def test_none_and_false_values_are_registered_not_missing(self):
        ctx = Context()
        for value in [None, False, 0, '']:
            registration = ctx.provide('value', value)
            self.assertIs(ctx.value, value)
            self.assertTrue(hasattr(ctx, 'value'))
            with self.assertRaisesRegex(ValueError, 'already registered'):
                ctx.provide('value', object())
            self.assertEqual(len(ctx.fiber.get_effects()), 1)
            registration.close()
            self.assertFalse(hasattr(ctx, 'value'))

    def test_new_roots_have_separate_namespaces(self):
        first, second = Context(), Context()
        first.provide('value', 1)
        second.provide('value', 2)
        self.assertEqual(first.value, 1)
        self.assertEqual(second.value, 2)

    def test_derived_contexts_share_services_before_and_after_registration(self):
        ctx = Context()
        before = ctx.extend()
        registration = before.provide('value', object())
        after = ctx.extend()
        self.assertIs(before.value, after.value)
        self.assertIs(ctx.value, after.value)
        registration.close()
        self.assertFalse(hasattr(before, 'value'))
        self.assertFalse(hasattr(after, 'value'))

    def test_registration_does_not_close_the_service_object(self):
        ctx = Context()
        service = Mock()
        ctx.provide('storage', service).close()
        service.close.assert_not_called()

    def test_context_attribute_collisions_are_rejected(self):
        ctx = Context()
        ctx.custom = 1
        for name in ['effect', 'provide', 'get', 'set', 'extend', 'fiber', 'root', '_services', 'custom']:
            with self.subTest(name=name), self.assertRaises(ValueError):
                ctx.provide(name, object())
        self.assertEqual(ctx.fiber.get_effects(), [])
        self.assertEqual(ctx.custom, 1)

    def test_direct_assignment_uses_shared_registration(self):
        ctx = Context()
        service = object()
        ctx.provide('storage', service)
        child = ctx.extend()
        replacement = object()
        child.storage = replacement
        self.assertIs(child.storage, replacement)
        self.assertIs(ctx.storage, replacement)
        self.assertNotIn('storage', child.__dict__)
        with self.assertRaises(AttributeError):
            del child.storage
        self.assertIs(ctx.storage, replacement)

    def test_set_requires_a_registration_and_does_not_create_one(self):
        ctx = Context()
        with self.assertRaisesRegex(ValueError, 'without provide'):
            ctx.set('storage', object())
        self.assertFalse(hasattr(ctx, 'storage'))
        self.assertEqual(ctx.fiber.get_effects(), [])

    def test_set_preserves_registration_and_accepts_none(self):
        ctx = Context()
        registration = ctx.provide('storage', object())
        for value in [None, False, 0, '', object()]:
            self.assertIs(ctx.extend().set('storage', value), True)
            self.assertIs(ctx.storage, value)
            self.assertEqual(ctx.fiber.get_effects(), [registration.metadata])
        registration.close()
        with self.assertRaises(ValueError):
            ctx.set('storage', object())

    def test_foreign_fiber_cannot_update_by_method_or_attribute(self):
        ctx = Context()
        original = object()
        ctx.provide('storage', original)
        foreign = ctx.extend(fiber=Fiber())
        for update in [lambda: foreign.set('storage', object()),
                       lambda: setattr(foreign, 'storage', object())]:
            with self.assertRaises(PermissionError):
                update()
            self.assertIs(ctx.storage, original)
            self.assertIs(foreign.storage, original)
            self.assertNotIn('storage', foreign.__dict__)

    def test_independent_roots_do_not_share_updates(self):
        first, second = Context(), Context()
        first.provide('value', 1)
        second.provide('value', 2)
        first.set('value', 3)
        self.assertEqual(second.value, 2)

    def test_replacement_registration_uses_its_new_providing_context(self):
        ctx = Context()
        old = ctx.provide('value', 1)
        old.close()
        provider = ctx.extend(fiber=Fiber())
        provider.provide('value', 2)
        old.close()
        with self.assertRaises(PermissionError):
            ctx.set('value', 3)
        provider.set('value', 4)
        self.assertEqual(ctx.value, 4)


class AsyncServiceTests(unittest.IsolatedAsyncioTestCase):
    async def test_recorded_source_traces(self):
        fixture = json.loads((Path(__file__).parents[1] / 'fixtures/fiber.json').read_text())
        cases = [case for case in fixture['cases'] if case['name'].startswith('service-')]
        self.assertEqual(len(cases), 2)
        for case in cases:
            with self.subTest(case=case['name']):
                ctx, other = Context(), Context()
                provider = ctx.extend() if case['name'] == 'service-shared' else ctx.extend(fiber=other.fiber)
                reader = ctx.extend()
                class Storage:
                    def read(self):
                        return 'contents'
                value = Storage()
                out = [ctx.get('storage') is None]
                registration = provider.provide('storage', value)
                out.extend([reader.storage is value, reader.get('storage') is value, reader.storage.read()])
                with self.assertRaises(ValueError):
                    ctx.provide('storage', object())
                out.extend(['duplicate', reader.storage is value])
                registration.close()
                await registration.closed()
                out.append(reader.get('storage') is None)
                replacement = ctx.provide('storage', 'replacement')
                registration.close()
                await registration.closed()
                out.append(reader.get('storage'))
                replacement.close()
                await replacement.closed()
                out.append(ctx.get('storage') is None)
                self.assertEqual(out, case['expected'])
                await ctx.fiber.aclose()
                await other.fiber.aclose()

    async def test_recorded_update_traces(self):
        fixture = json.loads((Path(__file__).parents[1] / 'fixtures/fiber.json').read_text())
        cases = [case for case in fixture['cases'] if case['name'].startswith('update-')]
        self.assertEqual(len(cases), 2)
        for case in cases:
            with self.subTest(case=case['name']):
                ctx, other = Context(), Context()
                provider, reader = ctx.extend(), ctx.extend()
                out = []
                with self.assertRaises(ValueError):
                    ctx.set('storage', 0)
                out.append('missing')
                registration = provider.provide('storage', 1)
                out.extend([reader.set('storage', 2), provider.storage])
                reader.storage = 3
                out.append(provider.storage)
                foreign = ctx.extend(fiber=other.fiber)
                with self.assertRaises(PermissionError):
                    foreign.set('storage', 4)
                out.append('foreign')
                with self.assertRaises(PermissionError):
                    foreign.storage = 4
                out.extend(['foreign-attribute', reader.storage])
                if case['name'] == 'update-live-provider':
                    provider.fiber = other.fiber
                    with self.assertRaises(PermissionError):
                        reader.set('storage', 5)
                    out.append('old-owner')
                    out.extend([foreign.set('storage', 6), reader.storage])
                registration.close()
                await registration.closed()
                with self.assertRaises(ValueError):
                    provider.set('storage', 7)
                out.append('removed')
                self.assertEqual(out, case['expected'])
                await ctx.fiber.aclose()
                await other.fiber.aclose()

    async def test_shutdown_removes_only_services_owned_by_that_fiber(self):
        ctx = Context()
        child = ctx.extend(fiber=Fiber())
        ctx.provide('root_service', object())
        child.provide('child_service', object())
        await ctx.fiber.aclose()
        self.assertFalse(hasattr(child, 'root_service'))
        self.assertIsNotNone(ctx.get('child_service'))
        await child.fiber.aclose()
        self.assertFalse(hasattr(ctx, 'child_service'))

    async def test_inactive_owner_cannot_publish(self):
        ctx = Context()
        await ctx.fiber.aclose()
        with self.assertRaisesRegex(RuntimeError, 'inactive'):
            ctx.provide('storage', object())
        self.assertIsNone(ctx.get('storage'))

    async def test_later_effect_cleanup_can_still_access_service(self):
        ctx = Context()
        ctx.provide('storage', 'available')
        seen = []
        ctx.effect(lambda: lambda: seen.append(ctx.storage))
        await ctx.fiber.aclose()
        self.assertEqual(seen, ['available'])
        self.assertIsNone(ctx.get('storage'))

    async def test_replacing_context_fiber_does_not_transfer_existing_registration(self):
        ctx = Context()
        original = ctx.fiber
        ctx.provide('storage', object())
        ctx.fiber = Fiber()
        await ctx.fiber.aclose()
        self.assertIsNotNone(ctx.get('storage'))
        await original.aclose()
        self.assertIsNone(ctx.get('storage'))

    async def test_live_provider_fiber_controls_writes_but_not_cleanup_ownership(self):
        ctx = Context()
        original = ctx.fiber
        provider = ctx.extend()
        provider.provide('storage', 'original')
        provider.fiber = Fiber()
        with self.assertRaises(PermissionError):
            ctx.set('storage', 'rejected')
        provider.set('storage', 'updated')
        await provider.fiber.aclose()
        self.assertEqual(ctx.storage, 'updated')
        await original.aclose()
        self.assertIsNone(ctx.get('storage'))
