"""Builder integration with the real core ownership and dependency machinery."""
import asyncio
import unittest

from pydis.core import Context, Service
from pydis.harness import Harness
from tests.plugins.test_plugin_settings import StorageSettings


class HarnessTests(unittest.IsolatedAsyncioTestCase):
    async def test_configuration_is_lazy_and_settings_are_copied(self):
        seen = []
        class Plugin:
            Settings = StorageSettings
            def __init__(self, ctx, settings):
                seen.append(settings.path)
                ctx.effect(lambda: lambda: seen.append('closed'))
        values = {'path': 'original'}
        harness = Harness()
        self.assertIs(harness.plugin(Plugin, values), harness)
        values['path'] = 'changed'
        self.assertEqual(seen, [])
        self.assertIs(await harness.build(), harness)
        self.assertEqual(seen, ['original'])
        await harness.aclose()
        await harness.aclose()
        self.assertEqual(seen, ['original', 'closed'])
        self.assertEqual(harness.ctx.registry.size, 0)

    async def test_consumer_can_precede_async_service_provider(self):
        entered, release = asyncio.Event(), asyncio.Event()
        seen = []
        class Storage(Service):
            provide = 'storage'
            async def initialize(self):
                entered.set()
                await release.wait()
        class Consumer:
            requirements = ('storage',)
            def __init__(self, ctx):
                seen.append(ctx.storage.ctx is ctx)
                ctx.effect(lambda: lambda: seen.append('consumer closed'))
        harness = Harness().plugin(Consumer).plugin(Storage)
        build = asyncio.create_task(harness.build())
        await entered.wait()
        self.assertFalse(build.done())
        self.assertEqual(seen, [])
        release.set()
        await asyncio.wait_for(build, 1)
        self.assertEqual(seen, [True])
        await harness.aclose()
        self.assertEqual(seen, [True, 'consumer closed'])
        self.assertIsNone(harness.ctx.get('storage'))

    async def test_constructor_failure_rolls_back_previous_plugins(self):
        seen = []
        failure = ValueError('startup')
        class First:
            def __init__(self, ctx):
                ctx.effect(lambda: lambda: seen.append('closed'))
        class Broken:
            def __init__(self, ctx):
                raise failure
        harness = Harness().plugin(First).plugin(Broken)
        with self.assertRaises(ValueError) as raised:
            await harness.build()
        self.assertIs(raised.exception, failure)
        self.assertEqual(seen, ['closed'])
        self.assertEqual(harness.ctx.registry.size, 0)
        self.assertFalse(harness.ctx.fiber.pending())

    async def test_async_failure_is_observed_even_with_an_earlier_missing_dependency(self):
        failure = ValueError('async startup')
        class Waiting:
            requirements = ('missing',)
            def __init__(self, ctx):
                raise AssertionError('must not start')
        class Broken:
            def __init__(self, ctx): pass
            async def initialize(self):
                raise failure
        harness = Harness().plugin(Waiting).plugin(Broken)
        with self.assertLogs('pydis.core.fiber', level='ERROR'):
            with self.assertRaises(ValueError) as raised:
                await asyncio.wait_for(harness.build(), 1)
        self.assertIs(raised.exception, failure)
        self.assertEqual(harness.ctx.registry.size, 0)
        self.assertFalse(harness.ctx.fiber.pending())

    async def test_cancelled_build_joins_owned_startup_and_cleanup(self):
        entered, release = asyncio.Event(), asyncio.Event()
        seen = []
        class Slow:
            def __init__(self, ctx): pass
            async def initialize(self):
                entered.set()
                await release.wait()
                return lambda: seen.append('closed')
        harness = Harness().plugin(Slow)
        build = asyncio.create_task(harness.build())
        await entered.wait()
        build.cancel()
        await asyncio.sleep(0)
        self.assertFalse(build.done())
        release.set()
        with self.assertRaises(asyncio.CancelledError):
            await asyncio.wait_for(build, 1)
        self.assertEqual(seen, ['closed'])
        self.assertFalse(harness.ctx.fiber.pending())
        self.assertEqual(harness.ctx.registry.size, 0)

    async def test_missing_dependency_can_be_bounded_by_caller_timeout(self):
        class Waiting:
            requirements = ('missing',)
            def __init__(self, ctx): pass
        harness = Harness().plugin(Waiting)
        with self.assertRaises(TimeoutError):
            async with asyncio.timeout(0.01):
                await harness.build()
        self.assertEqual(harness.ctx.registry.size, 0)
        self.assertFalse(harness.ctx.fiber.pending())

    async def test_empty_build_and_single_use_guards(self):
        harness = await Harness().build()
        with self.assertRaises(RuntimeError):
            harness.plugin(object())
        with self.assertRaises(RuntimeError):
            await harness.build()
        await harness.aclose()
        unused = Harness()
        await unused.aclose()
        with self.assertRaises(RuntimeError):
            await unused.build()
        with self.assertRaises(RuntimeError):
            unused.plugin(object())

    async def test_concurrent_build_and_configuration_are_rejected(self):
        entered, release = asyncio.Event(), asyncio.Event()
        async def plugin(ctx: Context):
            entered.set()
            await release.wait()
        harness = Harness().plugin(plugin)
        build = asyncio.create_task(harness.build())
        await entered.wait()
        with self.assertRaises(RuntimeError):
            await harness.build()
        with self.assertRaises(RuntimeError):
            harness.plugin(plugin)
        release.set()
        await build
        await harness.aclose()

    async def test_external_shutdown_during_build_prevents_success(self):
        entered, release = asyncio.Event(), asyncio.Event()
        async def plugin(ctx):
            entered.set()
            await release.wait()
        harness = Harness().plugin(plugin)
        build = asyncio.create_task(harness.build())
        await entered.wait()
        shutdown = asyncio.create_task(harness.aclose())
        await asyncio.sleep(0)
        release.set()
        with self.assertRaises(RuntimeError):
            await asyncio.wait_for(build, 1)
        await shutdown
        self.assertEqual(harness.ctx.registry.size, 0)

    async def test_invalid_plugin_and_invalid_settings_do_not_leave_registrations(self):
        harness = Harness()
        with self.assertRaises(TypeError):
            harness.plugin(object(), [])
        harness.plugin(object())
        with self.assertRaises(TypeError):
            await harness.build()
        with self.assertRaises(RuntimeError):
            await harness.build()
        self.assertEqual(harness.ctx.registry.size, 0)

    async def test_duplicate_plugins_and_separate_harness_lifetimes(self):
        closed = []
        class Plugin:
            def __init__(self, ctx):
                ctx.effect(lambda: lambda: closed.append(ctx.root))
        first = await Harness().plugin(Plugin).plugin(Plugin).build()
        second = await Harness().plugin(Plugin).build()
        self.assertEqual(len(first.ctx.registry.get(Plugin).fibers), 2)
        await first.aclose()
        self.assertEqual(closed, [first.ctx, first.ctx])
        self.assertTrue(second.ctx.fiber.active())
        await second.aclose()
        self.assertEqual(closed[-1], second.ctx)

    async def test_cancelled_shutdown_waiter_does_not_cancel_cleanup(self):
        entered, release = asyncio.Event(), asyncio.Event()
        closed = []
        class Plugin:
            def __init__(self, ctx):
                async def cleanup():
                    entered.set()
                    await release.wait()
                    closed.append(True)
                ctx.effect(lambda: cleanup)
        harness = await Harness().plugin(Plugin).build()
        shutdown = asyncio.create_task(harness.aclose())
        await entered.wait()
        shutdown.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await shutdown
        self.assertEqual(closed, [])
        release.set()
        await asyncio.wait_for(harness.aclose(), 1)
        self.assertEqual(closed, [True])
        self.assertFalse(harness.ctx.fiber.pending())
