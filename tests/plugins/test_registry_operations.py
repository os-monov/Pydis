"""Registry normalization, live inspection, and reentrant permanent removal."""
import asyncio
import unittest

from pydis.core import Context
from tests.plugins.test_plugin_settings import StorageSettings


class RegistryOperationTests(unittest.IsolatedAsyncioTestCase):
    async def test_function_and_async_function_own_returned_cleanup(self):
        ctx, seen = Context(), []
        def plugin(owner):
            seen.append('sync')
            owner.on('event', lambda: seen.append('event'))
            return lambda: seen.append('cleanup')
        async def asynchronous(owner):
            await asyncio.sleep(0)
            seen.append('async')
            return lambda: seen.append('async cleanup')
        first, second = ctx.plugin(plugin), ctx.plugin(asynchronous)
        await asyncio.gather(first.ready(), second.ready())
        ctx.emit('event')
        await first.aclose()
        await second.aclose()
        ctx.emit('event')
        self.assertEqual(seen, ['sync', 'async', 'event', 'cleanup', 'async cleanup'])
        await ctx.fiber.aclose()

    async def test_apply_objects_and_bound_methods_have_stable_receiver_identity(self):
        ctx, seen = Context(), []
        class Plugin:
            def __init__(self, label):
                self.label = label
            def apply(self, owner):
                seen.append(self.label)
        one, two = Plugin('one'), Plugin('two')
        first, duplicate, other = ctx.plugin(one), ctx.plugin(one.apply), ctx.plugin(two)
        await asyncio.gather(first.ready(), duplicate.ready(), other.ready())
        self.assertIs(first.runtime, duplicate.runtime)
        self.assertIsNot(first.runtime, other.runtime)
        self.assertIs(ctx.registry.get(one.apply), first.runtime)
        self.assertEqual(seen, ['one', 'one', 'two'])
        self.assertIn(one, ctx.registry)
        ctx.registry.delete(one.apply)
        await asyncio.gather(first.aclose(), duplicate.aclose())
        self.assertNotIn(one, ctx.registry)
        self.assertIn(two, ctx.registry)
        await ctx.fiber.aclose()

    async def test_callable_instance_settings_and_updates(self):
        ctx, seen = Context(), []
        class Plugin:
            Settings = StorageSettings
            def __call__(self, owner, settings):
                seen.append(settings.path)
        plugin = Plugin()
        fiber = ctx.plugin(plugin, {'path': 'first'})
        await fiber.ready()
        await fiber.update({'path': 'second'})
        self.assertEqual(seen, ['first', 'second'])
        self.assertIs(ctx.registry.get(plugin), fiber.runtime)
        await ctx.fiber.aclose()

    async def test_function_required_service_reactivation(self):
        ctx, seen = Context(), []
        def plugin(owner):
            seen.append(owner.storage)
        plugin.requirements = ['storage']
        fiber = ctx.plugin(plugin)
        self.assertEqual(seen, [])
        provider = ctx.provide('storage', 'old')
        await fiber.ready()
        provider.close()
        await provider.closed()
        ctx.provide('storage', 'new')
        await fiber.ready()
        self.assertEqual(seen, ['old', 'new'])
        await ctx.fiber.aclose()

    async def test_invalid_shapes_and_throwing_apply_lookup_have_no_side_effects(self):
        ctx = Context()
        class Broken:
            @property
            def apply(self):
                raise ValueError('lookup')
        for plugin in [object(), None, 42, {'apply': lambda owner: None}, Broken()]:
            self.assertIsNone(ctx.registry.resolve(plugin))
            self.assertIsNone(ctx.registry.get(plugin))
            self.assertIsNone(ctx.registry.delete(plugin))
            with self.assertRaises(TypeError):
                ctx.plugin(plugin)
        self.assertEqual(len(ctx.registry), 0)
        await ctx.fiber.aclose()

    async def test_function_failure_rolls_back_and_preserves_original_error(self):
        ctx, seen = Context(), []
        error = ValueError('setup')
        def plugin(owner):
            owner.effect(lambda: lambda: seen.append('cleanup'))
            raise error
        fiber = ctx.plugin(plugin)
        with self.assertLogs('pydis.core.fiber', level='ERROR'):
            with self.assertRaises(ValueError) as caught:
                await fiber.ready()
        self.assertIs(caught.exception, error)
        self.assertEqual(seen, ['cleanup'])
        self.assertNotIn(plugin, ctx.registry)
        await ctx.fiber.aclose()

    async def test_registry_iterators_remain_live_across_deletions_and_appends(self):
        ctx = Context()
        class One:
            def __init__(self, owner):
                pass
        class Two(One):
            pass
        class Three(One):
            pass
        first, second = ctx.plugin(One), ctx.plugin(Two)
        keys, values, items = ctx.registry.keys(), ctx.registry.values(), ctx.registry.items()
        self.assertIs(next(keys), One)
        self.assertIs(next(values), first.runtime)
        self.assertEqual(next(items), (One, first.runtime))
        ctx.registry.delete(Two)
        third = ctx.plugin(Three)
        self.assertEqual(list(keys), [Three])
        self.assertEqual(list(values), [third.runtime])
        self.assertEqual(list(items), [(Three, third.runtime)])
        ctx.plugin(Two)
        self.assertEqual(list(keys), [])  # Exhausted cursors stay exhausted.
        self.assertEqual(list(ctx.registry), [One, Three, Two])
        self.assertEqual(len(ctx.registry), ctx.registry.size)
        await ctx.fiber.aclose()

    async def test_delete_all_duplicates_keeps_async_cleanup_parent_owned(self):
        ctx, seen = Context(), []
        entered, finish = asyncio.Event(), asyncio.Event()
        class Plugin:
            def __init__(self, owner):
                async def cleanup():
                    entered.set()
                    await finish.wait()
                    seen.append('cleanup')
                owner.effect(lambda: cleanup)
        first, second = ctx.plugin(Plugin), ctx.plugin(Plugin)
        runtime = ctx.registry.delete(Plugin)
        self.assertIs(runtime, first.runtime)
        self.assertNotIn(Plugin, ctx.registry)
        await entered.wait()
        self.assertEqual(seen, [])
        finish.set()
        await ctx.fiber.aclose()
        self.assertEqual(seen, ['cleanup', 'cleanup'])
        self.assertFalse(first.pending())
        self.assertFalse(second.pending())

    async def test_reentrant_registration_is_not_removed_with_old_runtime(self):
        ctx, replacements = Context(), []
        class Plugin:
            def __init__(self, owner):
                pass
        first = ctx.plugin(Plugin)
        def observer(fiber):
            if fiber is first and fiber.uid is None:
                replacements.append(ctx.plugin(Plugin))
        ctx.on('internal/plugin', observer)
        ctx.registry.delete(Plugin)
        self.assertEqual(len(replacements), 1)
        replacement = replacements[0]
        self.assertIsNot(first.runtime, replacement.runtime)
        self.assertIs(ctx.registry.get(Plugin), replacement.runtime)
        self.assertEqual(list(ctx.registry.values()), [replacement.runtime])
        await ctx.fiber.aclose()

    async def test_uids_are_unique_across_bound_registry_views(self):
        ctx = Context()
        class Plugin:
            def __init__(self, owner):
                pass
        first, second = ctx.plugin(Plugin), ctx.extend().plugin(Plugin)
        self.assertEqual(ctx.fiber.uid, 0)
        self.assertEqual((first.uid, second.uid), (1, 2))
        self.assertEqual(ctx.registry.counter, 3)
        self.assertEqual(ctx.extend().registry.counter, 4)
        await first.aclose()
        self.assertIsNone(first.uid)
        await ctx.fiber.aclose()
