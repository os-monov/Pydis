"""Class loading, runtime identity, and parent-owned cleanup."""
import asyncio
import gc
import json
from pathlib import Path
import unittest

from pydis.core import Context, Fiber


class RegistryTests(unittest.IsolatedAsyncioTestCase):
    async def test_services_listeners_and_effects_are_owned(self):
        ctx = Context()
        seen = []
        class Storage:
            def __init__(self, owner):
                owner.provide('storage', self)
                owner.on('message', lambda: seen.append('message'))
                owner.effect(lambda: lambda: seen.append('closed'))
        fiber = ctx.plugin(Storage)
        self.assertIsNot(fiber, ctx.fiber)
        self.assertIs(fiber.ctx.fiber, fiber)
        self.assertIs(fiber.ctx.root, ctx)
        self.assertIsInstance(ctx.storage, Storage)
        self.assertEqual(ctx.registry.size, 1)
        self.assertEqual(list(ctx.registry.get(Storage).fibers), [fiber])
        ctx.emit('message')
        await fiber.aclose()
        ctx.emit('message')
        self.assertEqual(seen, ['message', 'closed'])
        self.assertIsNone(ctx.get('storage'))
        self.assertFalse(ctx.registry.has(Storage))
        self.assertEqual(ctx.fiber.get_effects(), [])
        await ctx.fiber.aclose()

    async def test_repeated_class_registration_shares_runtime_not_fiber(self):
        ctx = Context()
        class Plugin:
            def __init__(self, owner):
                pass
        first = ctx.plugin(Plugin)
        second = ctx.plugin(Plugin)
        self.assertIs(first.runtime, second.runtime)
        self.assertIsNot(first, second)
        await first.aclose()
        self.assertEqual(list(second.runtime.fibers), [second])
        self.assertTrue(second.active())
        await second.aclose()
        self.assertEqual(ctx.registry.size, 0)

    async def test_parent_closes_nested_plugins_and_dropped_handles(self):
        ctx = Context()
        seen = []
        class Child:
            def __init__(self, owner):
                owner.effect(lambda: lambda: seen.append('child'))
        class Parent:
            def __init__(self, owner):
                owner.effect(lambda: lambda: seen.append('parent'))
                owner.plugin(Child)
        ctx.plugin(Parent)
        gc.collect()
        await ctx.fiber.aclose()
        self.assertEqual(seen, ['child', 'parent'])
        self.assertEqual(ctx.registry.size, 0)

    async def test_failure_rolls_back_partial_registration_and_children(self):
        ctx = Context()
        seen = []
        error = ValueError('construction')
        class Child:
            def __init__(self, owner):
                owner.effect(lambda: lambda: seen.append('child'))
        class Broken:
            def __init__(self, owner):
                owner.provide('partial', object())
                owner.on('event', lambda: self.fail('leaked listener'))
                owner.plugin(Child)
                raise error
        with self.assertRaises(ValueError) as caught:
            ctx.plugin(Broken)
        self.assertIs(caught.exception, error)
        self.assertIsNone(ctx.get('partial'))
        ctx.emit('event')
        self.assertEqual(seen, ['child'])
        self.assertEqual(ctx.registry.size, 0)
        self.assertEqual(ctx.fiber.get_effects(), [])

    async def test_async_cleanup_is_joined_by_parent(self):
        ctx = Context()
        entered = asyncio.Event()
        release = asyncio.Event()
        seen = []
        class Plugin:
            def __init__(self, owner):
                async def cleanup():
                    entered.set()
                    await release.wait()
                    seen.append('done')
                owner.effect(lambda: cleanup)
        fiber = ctx.plugin(Plugin)
        closing = asyncio.create_task(ctx.fiber.aclose())
        await entered.wait()
        self.assertFalse(fiber.active())
        self.assertFalse(closing.done())
        release.set()
        await closing
        self.assertEqual(seen, ['done'])
        self.assertEqual(ctx.registry.size, 0)

    async def test_constructor_failure_async_rollback_remains_parent_owned(self):
        ctx = Context()
        entered = asyncio.Event()
        release = asyncio.Event()
        seen = []
        class Broken:
            def __init__(self, owner):
                async def cleanup():
                    entered.set()
                    await release.wait()
                    seen.append('done')
                owner.effect(lambda: cleanup)
                raise ValueError('construction')
        with self.assertRaisesRegex(ValueError, 'construction'):
            ctx.plugin(Broken)
        await entered.wait()
        self.assertTrue(ctx.fiber.get_effects())
        release.set()
        # Parent-owned rollback retains the original setup error for logging.
        with self.assertLogs('pydis.core.fiber', level='ERROR'):
            await ctx.fiber.aclose()
        self.assertEqual(seen, ['done'])

    async def test_scope_and_registration_owner_follow_calling_context(self):
        ctx = Context()
        ctx.provide('storage', 'root')
        scoped = ctx.isolate('storage').extend(fiber=Fiber())
        class Plugin:
            def __init__(self, owner):
                owner.provide('storage', 'isolated')
        fiber = scoped.registry.plugin(Plugin)
        self.assertEqual(fiber.ctx.storage, 'isolated')
        self.assertEqual(ctx.storage, 'root')
        await scoped.fiber.aclose()
        self.assertFalse(fiber.active())
        self.assertEqual(ctx.storage, 'root')
        await ctx.fiber.aclose()

    async def test_invalid_and_inactive_registration_have_no_side_effects(self):
        ctx = Context()
        with self.assertRaises(TypeError):
            ctx.plugin(object())
        await ctx.fiber.aclose()
        class Plugin:
            def __init__(self, owner):
                self.fail('inactive constructor ran')
        with self.assertRaises(RuntimeError):
            ctx.plugin(Plugin)
        self.assertEqual(ctx.registry.size, 0)

    async def test_failed_duplicate_keeps_existing_runtime(self):
        ctx = Context()
        class Plugin:
            def __init__(self, owner):
                owner.provide('storage', object())
        first = ctx.plugin(Plugin)
        with self.assertRaises(ValueError):
            ctx.plugin(Plugin)
        self.assertEqual(list(first.runtime.fibers), [first])
        await ctx.fiber.aclose()

    async def test_class_identity_ignores_metaclass_equality(self):
        class Meta(type):
            def __eq__(self, other):
                return True
            __hash__ = None
        class First(metaclass=Meta):
            def __init__(self, owner):
                pass
        class Second(First):
            pass
        ctx = Context()
        first = ctx.plugin(First)
        second = ctx.plugin(Second)
        self.assertIsNot(first.runtime, second.runtime)
        self.assertEqual(ctx.registry.size, 2)
        await ctx.fiber.aclose()

    async def test_recorded_source_trace(self):
        fixture = json.loads((Path(__file__).parents[1] / 'fixtures/fiber.json').read_text())
        expected = next(c['expected'] for c in fixture['cases'] if c['name'] == 'registry-class-lifetime')
        ctx = Context()
        out = []
        class Storage:
            def __init__(self, owner):
                out.extend([owner is not ctx, owner.fiber is not ctx.fiber])
                owner.provide('storage', 'disk')
                owner.on('message', lambda: out.append('message'))
                owner.effect(lambda: lambda: out.append('closed'))
        fiber = ctx.plugin(Storage)
        out.extend([ctx.storage, ctx.registry.has(Storage)])
        ctx.emit('message')
        await fiber.aclose()
        ctx.emit('message')
        out.extend([ctx.get('storage'), ctx.registry.has(Storage)])
        class Empty:
            def __init__(self, owner):
                pass
        first = ctx.plugin(Empty)
        second = ctx.plugin(Empty)
        out.extend([first.runtime is second.runtime, first is not second, len(ctx.registry.get(Empty).fibers)])
        await first.aclose()
        out.append(len(ctx.registry.get(Empty).fibers))
        await second.aclose()
        out.append(ctx.registry.has(Empty))
        self.assertEqual(out, expected)
        await ctx.fiber.aclose()

    async def test_canceling_parent_wait_does_not_abandon_child_cleanup(self):
        ctx = Context()
        entered, release = asyncio.Event(), asyncio.Event()
        seen = []
        class Plugin:
            def __init__(self, owner):
                async def cleanup():
                    entered.set()
                    await release.wait()
                    seen.append('closed')
                owner.effect(lambda: cleanup)
        ctx.plugin(Plugin)
        closing = asyncio.create_task(ctx.fiber.aclose())
        await entered.wait()
        closing.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await closing
        release.set()
        await ctx.fiber.aclose()
        self.assertEqual(seen, ['closed'])
        self.assertEqual(ctx.registry.size, 0)

    async def test_reentrant_self_close_during_constructor(self):
        ctx = Context()
        class Plugin:
            def __init__(self, owner):
                owner.provide('storage', object())
                owner.fiber.close()
        fiber = ctx.plugin(Plugin)
        self.assertFalse(fiber.active())
        self.assertIsNone(ctx.get('storage'))
        self.assertEqual(ctx.registry.size, 0)
        self.assertEqual(ctx.fiber.get_effects(), [])


    async def test_cleanup_failure_is_reported_without_losing_siblings(self):
        ctx = Context()
        seen = []
        class Plugin:
            def __init__(self, owner):
                owner.effect(lambda: lambda: seen.append('sibling'))
                def fail():
                    raise ValueError('cleanup failure')
                owner.effect(lambda: fail)
        ctx.plugin(Plugin)
        with self.assertLogs('pydis.core.fiber', level='ERROR') as logs:
            await ctx.fiber.aclose()
        self.assertEqual(len(logs.records), 1)
        self.assertEqual(seen, ['sibling'])
        self.assertEqual(ctx.registry.size, 0)

    async def test_storage_and_thumbnail_plugins(self):
        ctx = Context()
        class StoragePlugin:
            def __init__(self, owner):
                owner.provide('storage', {})
        class ThumbnailPlugin:
            def __init__(self, owner):
                storage = owner.storage
                owner.on('thumbnail', lambda name, data: storage.update({name: data}))
        storage = ctx.plugin(StoragePlugin)
        thumbnails = ctx.plugin(ThumbnailPlugin)
        ctx.emit('thumbnail', 'preview', b'image')
        self.assertEqual(ctx.storage, {'preview': b'image'})
        await thumbnails.aclose()
        ctx.emit('thumbnail', 'other', b'ignored')
        self.assertEqual(ctx.storage, {'preview': b'image'})
        self.assertTrue(storage.active())
        await ctx.fiber.aclose()
        self.assertIsNone(ctx.get('storage'))


class SynchronousRegistryTests(unittest.TestCase):
    def test_sync_registration_and_close_without_event_loop(self):
        ctx = Context()
        seen = []
        class Plugin:
            def __init__(self, owner):
                owner.effect(lambda: lambda: seen.append('closed'))
        fiber = ctx.plugin(Plugin)
        fiber.close()
        fiber.close()
        self.assertEqual(seen, ['closed'])
        self.assertEqual(ctx.registry.size, 0)
        self.assertEqual(ctx.fiber.get_effects(), [])
