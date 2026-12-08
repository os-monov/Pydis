"""Plugin startup ownership, readiness outcomes, and shutdown coordination."""
import asyncio
import gc
import unittest
import json
from pathlib import Path

from pydis.core import Context, Fiber


class PluginLifecycleTests(unittest.IsolatedAsyncioTestCase):
    async def test_ready_waits_for_initialization_and_returns_no_value(self):
        ctx = Context()
        entered, release = asyncio.Event(), asyncio.Event()
        class Plugin:
            def __init__(self, owner):
                self.ctx = owner
            async def initialize(self):
                entered.set()
                await release.wait()
                self.ctx.provide('storage', 'ready')
        fiber = ctx.plugin(Plugin)
        await entered.wait()
        waiting = asyncio.create_task(fiber.ready())
        await asyncio.sleep(0)
        self.assertFalse(waiting.done())
        self.assertIsNone(ctx.get('storage'))
        release.set()
        self.assertIsNone(await waiting)
        self.assertEqual(ctx.storage, 'ready')
        await fiber.ready()
        await ctx.fiber.aclose()

    async def test_sync_initializer_and_cleanup_return(self):
        ctx = Context()
        seen = []
        class Plugin:
            def __init__(self, owner):
                seen.append('construct')
            def initialize(self):
                seen.append('initialize')
                return lambda: seen.append('cleanup')
        fiber = ctx.plugin(Plugin)
        await fiber.ready()
        self.assertEqual(seen, ['construct', 'initialize'])
        await ctx.fiber.aclose()
        self.assertEqual(seen, ['construct', 'initialize', 'cleanup'])

    async def test_failure_waits_for_rollback_and_retains_original_exception(self):
        ctx = Context()
        cleanup_started, release = asyncio.Event(), asyncio.Event()
        error = ValueError('startup')
        class Plugin:
            def __init__(self, owner):
                self.ctx = owner
            async def initialize(self):
                self.ctx.provide('partial', object())
                async def cleanup():
                    cleanup_started.set()
                    await release.wait()
                self.ctx.effect(lambda: cleanup)
                raise error
        with self.assertLogs('pydis.core.fiber', level='ERROR'):
            fiber = ctx.plugin(Plugin)
            waiting = asyncio.create_task(fiber.ready())
            await cleanup_started.wait()
            self.assertFalse(waiting.done())
            release.set()
            with self.assertRaises(ValueError) as caught:
                await waiting
            self.assertIs(caught.exception, error)
            self.assertIsNone(ctx.get('partial'))
            self.assertEqual(ctx.registry.size, 0)
            with self.assertRaises(ValueError) as caught:
                await fiber.ready()
            self.assertIs(caught.exception, error)
            await ctx.fiber.aclose()

    async def test_canceled_readiness_wait_does_not_cancel_initializer(self):
        ctx = Context()
        entered, release = asyncio.Event(), asyncio.Event()
        seen = []
        class Plugin:
            def __init__(self, owner):
                pass
            async def initialize(self):
                entered.set()
                await release.wait()
                seen.append('ready')
        fiber = ctx.plugin(Plugin)
        await entered.wait()
        first = asyncio.create_task(fiber.ready())
        second = asyncio.create_task(fiber.ready())
        await asyncio.sleep(0)
        first.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await first
        release.set()
        await second
        self.assertEqual(seen, ['ready'])
        await ctx.fiber.aclose()

    async def test_close_waits_for_startup_then_cleans_returned_resource(self):
        ctx = Context()
        entered, release = asyncio.Event(), asyncio.Event()
        seen = []
        class Plugin:
            def __init__(self, owner):
                owner.effect(lambda: lambda: seen.append('constructor cleanup'))
            async def initialize(self):
                entered.set()
                await release.wait()
                seen.append('initialized')
                return lambda: seen.append('initializer cleanup')
        fiber = ctx.plugin(Plugin)
        await entered.wait()
        closing = asyncio.create_task(fiber.aclose())
        await asyncio.sleep(0)
        self.assertFalse(closing.done())
        self.assertFalse(fiber.active())
        self.assertEqual(seen, [])
        release.set()
        await closing
        self.assertEqual(seen, ['initialized', 'initializer cleanup', 'constructor cleanup'])
        with self.assertRaisesRegex(RuntimeError, 'closed before becoming ready'):
            await fiber.ready()
        await ctx.fiber.aclose()

    async def test_close_before_scheduled_initializer_skips_it(self):
        ctx = Context()
        seen = []
        class Plugin:
            def __init__(self, owner):
                owner.effect(lambda: lambda: seen.append('cleanup'))
            async def initialize(self):
                raise AssertionError('initializer should not run')
        fiber = ctx.plugin(Plugin)
        fiber.close()
        await fiber.aclose()
        self.assertEqual(seen, ['cleanup'])
        with self.assertRaises(RuntimeError):
            await fiber.ready()
        await ctx.fiber.aclose()

    async def test_parent_shutdown_owns_startup_with_dropped_handle(self):
        ctx = Context()
        entered, release = asyncio.Event(), asyncio.Event()
        seen = []
        class Plugin:
            def __init__(self, owner):
                pass
            async def initialize(self):
                entered.set()
                await release.wait()
                return lambda: seen.append('closed')
        ctx.plugin(Plugin)
        gc.collect()
        await entered.wait()
        closing = asyncio.create_task(ctx.fiber.aclose())
        await asyncio.sleep(0)
        closing.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await closing
        release.set()
        await ctx.fiber.aclose()
        self.assertEqual(seen, ['closed'])
        self.assertEqual(ctx.registry.size, 0)

    async def test_background_effect_does_not_delay_readiness(self):
        ctx = Context()
        gate = asyncio.Event()
        class Plugin:
            def __init__(self, owner):
                self.ctx = owner
            def initialize(self):
                async def background():
                    await gate.wait()
                self.ctx.effect(background)
        fiber = ctx.plugin(Plugin)
        await fiber.ready()
        self.assertFalse(gate.is_set())
        gate.set()
        await ctx.fiber.aclose()

    async def test_sync_initializer_failure_does_not_stop_sibling(self):
        ctx = Context()
        class Good:
            def __init__(self, owner):
                owner.provide('good', True)
        class Bad:
            def __init__(self, owner):
                pass
            def initialize(self):
                raise ValueError('failure')
        good = ctx.plugin(Good)
        with self.assertLogs('pydis.core.fiber', level='ERROR'):
            bad = ctx.plugin(Bad)
            with self.assertRaises(ValueError):
                await bad.ready()
        self.assertTrue(good.active())
        self.assertTrue(ctx.good)
        await ctx.fiber.aclose()

    async def test_initializer_cancellation_is_failure_not_waiter_cancellation(self):
        ctx = Context()
        class Plugin:
            def __init__(self, owner):
                pass
            async def initialize(self):
                raise asyncio.CancelledError('startup canceled itself')
        with self.assertLogs('pydis.core.fiber', level='ERROR'):
            fiber = ctx.plugin(Plugin)
            with self.assertRaises(asyncio.CancelledError):
                await fiber.ready()
            await ctx.fiber.aclose()
        self.assertEqual(ctx.registry.size, 0)

    async def test_plain_plugin_readiness_and_noncallable_initializer(self):
        ctx = Context()
        class Plain:
            def __init__(self, owner):
                pass
        fiber = ctx.plugin(Plain)
        await fiber.ready()
        class Invalid:
            initialize = 42
            def __init__(self, owner):
                owner.provide('partial', 'value')
        with self.assertRaisesRegex(TypeError, 'callable'):
            ctx.plugin(Invalid)
        self.assertIsNone(ctx.get('partial'))
        await ctx.fiber.aclose()

    async def test_fiber_initialization_reuses_effect_outcomes(self):
        fiber = Fiber()
        seen = []
        fiber.initialize(lambda: lambda: seen.append('cleanup'))
        with self.assertRaisesRegex(RuntimeError, 'already started'):
            fiber.initialize(lambda: None)
        await fiber.ready()
        await fiber.aclose()
        self.assertEqual(seen, ['cleanup'])
        with self.assertRaisesRegex(RuntimeError, 'inactive'):
            fiber.initialize(lambda: None)

    async def test_invalid_initializer_result_rolls_back_and_reports_once(self):
        ctx = Context()
        class Plugin:
            def __init__(self, owner):
                owner.provide('partial', 'value')
            def initialize(self):
                return 123
        with self.assertLogs('pydis.core.fiber', level='ERROR') as logs:
            fiber = ctx.plugin(Plugin)
            results = await asyncio.gather(fiber.ready(), fiber.ready(), return_exceptions=True)
            await ctx.fiber.aclose()
        self.assertTrue(all(isinstance(result, TypeError) for result in results))
        self.assertEqual(len(logs.records), 1)
        self.assertIsNone(ctx.get('partial'))

    async def test_recorded_source_traces(self):
        fixture = json.loads((Path(__file__).parents[1] / 'fixtures/fiber.json').read_text())
        expected = {case['name']: case['expected'] for case in fixture['cases']}
        for closing in [False, True]:
            ctx = Context()
            out = []
            entered, release = asyncio.Event(), asyncio.Event()
            class Plugin:
                def __init__(self, owner):
                    owner.effect(lambda: lambda: out.append('constructor cleanup'))
                async def initialize(self):
                    out.append('initialize')
                    entered.set()
                    await release.wait()
                    out.append('initialized')
                    return lambda: out.append('initializer cleanup')
            fiber = ctx.plugin(Plugin)
            await entered.wait()
            out.append('started')
            if closing:
                fiber.close()
                out.append('close requested')
            release.set()
            if not closing:
                await fiber.ready()
                out.append('ready')
            await fiber.aclose()
            self.assertEqual(out, expected['startup-close' if closing else 'startup-ready'])
            await ctx.fiber.aclose()


class StartupLoopTests(unittest.TestCase):
    def test_initializer_requires_loop_without_leaking_registration(self):
        ctx = Context()
        class Plugin:
            def __init__(self, owner):
                owner.provide('partial', 'value')
            async def initialize(self):
                pass
        with self.assertRaisesRegex(RuntimeError, 'running event loop'):
            ctx.plugin(Plugin)
        self.assertEqual(ctx.registry.size, 0)
        self.assertIsNone(ctx.get('partial'))
        self.assertEqual(ctx.fiber.get_effects(), [])
