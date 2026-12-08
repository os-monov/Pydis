"""Explicit retirement and collection ownership preserve lifecycle guarantees."""
import asyncio
import unittest

from pydis.core import Context, Fiber, FiberStatus


class FiberControllerTests(unittest.IsolatedAsyncioTestCase):
    async def test_retirement_restarts_activation_but_preserves_registration(self):
        ctx = Context()
        events = []

        class Consumer:
            requirements = ['storage']

            def __init__(self, owner):
                events.append('start')
                owner.effect(lambda: lambda: events.append('stop'))

        ctx.provide('storage', object())
        fiber = ctx.plugin(Consumer)
        await fiber.ready()
        runtime, link = fiber.runtime, fiber.link
        await asyncio.wait_for(fiber.aclose(terminal=False), 1)
        await fiber.ready()
        self.assertEqual(events, ['start', 'stop', 'start'])
        self.assertIs(fiber.runtime, runtime)
        self.assertIs(fiber.link, link)
        self.assertTrue(link.pending())
        self.assertTrue(ctx.registry.has(Consumer))
        await ctx.fiber.aclose()
        self.assertEqual(events, ['start', 'stop', 'start', 'stop'])

    async def test_retirement_before_missing_provider_arrives_does_not_hang(self):
        ctx = Context()
        events = []

        class Consumer:
            requirements = ['storage']

            def __init__(self, owner):
                events.append('start')

        fiber = ctx.plugin(Consumer)
        await asyncio.wait_for(fiber.aclose(terminal=False), 1)
        self.assertEqual(fiber.status, FiberStatus.PENDING)
        self.assertEqual(events, [])
        ctx.provide('storage', object())
        await fiber.ready()
        self.assertEqual(events, ['start'])
        await ctx.fiber.aclose()

    async def test_permanent_close_wins_during_unfinished_startup(self):
        ctx = Context()
        started, finish = asyncio.Event(), asyncio.Event()
        events = []

        class Consumer:
            requirements = ['storage']

            def __init__(self, owner):
                pass

            async def initialize(self):
                events.append('start')
                started.set()
                await finish.wait()
                return lambda: events.append('stop')

        ctx.provide('storage', object())
        fiber = ctx.plugin(Consumer)
        await started.wait()
        retiring = asyncio.create_task(fiber.aclose(terminal=False))
        await asyncio.sleep(0)
        fiber.close()
        fiber.close(terminal=False)
        self.assertEqual(fiber.status, FiberStatus.CLOSING)
        finish.set()
        await asyncio.wait_for(retiring, 1)
        await fiber.aclose()
        self.assertEqual(fiber.status, FiberStatus.CLOSED)
        self.assertEqual(events, ['start', 'stop'])
        self.assertFalse(ctx.registry.has(Consumer))
        await ctx.fiber.aclose()

    async def test_cancelled_retirement_wait_keeps_cleanup_owned(self):
        ctx = Context()
        entered, finish = asyncio.Event(), asyncio.Event()
        events = []

        class Consumer:
            requirements = ['storage']

            def __init__(self, owner):
                events.append('start')

                async def cleanup():
                    entered.set()
                    await finish.wait()
                    events.append('stop')

                owner.effect(lambda: cleanup)

        ctx.provide('storage', object())
        fiber = ctx.plugin(Consumer)
        await fiber.ready()
        provider = fiber.dependencies.get('storage')
        waiter = asyncio.create_task(fiber.aclose(terminal=False))
        await entered.wait()
        waiter.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await waiter
        self.assertIn(fiber, provider.dependents)
        self.assertEqual(events, ['start'])
        finish.set()
        await fiber.ready()
        self.assertEqual(events, ['start', 'stop', 'start'])
        await ctx.fiber.aclose()

    async def test_plain_fiber_can_be_initialized_again_after_retirement(self):
        fiber = Fiber()
        events = []
        fiber.initialize(lambda: lambda: events.append('first'))
        await fiber.ready()
        await fiber.aclose(terminal=False)
        self.assertTrue(fiber.active())
        self.assertEqual(events, ['first'])
        fiber.initialize(lambda: lambda: events.append('second'))
        await fiber.ready()
        await fiber.aclose()
        self.assertEqual(events, ['first', 'second'])
        with self.assertRaises(RuntimeError):
            fiber.initialize(lambda: None)

    async def test_stale_is_pure_and_invalidate_wakes_controller(self):
        ctx = Context()
        stopped = asyncio.Event()

        class Consumer:
            requirements = ['storage']

            def __init__(self, owner):
                owner.effect(lambda: stopped.set)

        registration = ctx.provide('storage', object())
        fiber = ctx.plugin(Consumer)
        await fiber.ready()
        implementation = fiber.dependencies.get('storage')
        # Separate the registry mutation from its usual notify() to inspect
        # the boundary between detecting staleness and invalidating an owner.
        del ctx.reflect.store[implementation.isolate]
        self.assertTrue(fiber.dependencies.stale())
        self.assertTrue(fiber.controller.stale())
        self.assertEqual(fiber.status, FiberStatus.ACTIVE)
        self.assertTrue(fiber.controller.invalidate())
        self.assertFalse(fiber.controller.invalidate())
        await asyncio.wait_for(stopped.wait(), 1)
        registration.close()
        await registration.closed()
        self.assertNotIn(fiber, implementation.dependents)
        await ctx.fiber.aclose()

    async def test_plain_provider_retirement_waits_for_consumers(self):
        ctx = Context()
        provider = ctx.extend(fiber=Fiber())
        provider.fiber.ctx = provider
        events = []
        provider.effect(lambda: lambda: events.append('provider'))
        provider.provide('storage', object())

        class Consumer:
            requirements = ['storage']

            def __init__(self, owner):
                owner.effect(lambda: lambda: events.append('consumer'))

        child = ctx.plugin(Consumer)
        await child.ready()
        await asyncio.wait_for(provider.fiber.aclose(terminal=False), 1)
        self.assertEqual(events, ['consumer', 'provider'])
        self.assertTrue(provider.fiber.active())
        provider.fiber.initialize(lambda: None)
        provider.provide('storage', object())
        await provider.fiber.ready()
        await child.ready()
        await provider.fiber.aclose()
        await ctx.fiber.aclose()

    async def test_multiple_effect_cleanup_waiters_report_failure_once(self):
        fiber = Fiber()
        entered, finish = asyncio.Event(), asyncio.Event()
        events = []

        async def cleanup():
            entered.set()
            await finish.wait()
            raise ValueError('cleanup failure')

        fiber.effect(lambda: lambda: events.append('sibling'))
        fiber.effect(lambda: cleanup)
        first = asyncio.create_task(fiber.effects.aclose())
        await entered.wait()
        second = asyncio.create_task(fiber.effects.aclose())
        await asyncio.sleep(0)
        with self.assertLogs('pydis.core.fiber', level='ERROR') as logs:
            finish.set()
            await asyncio.gather(first, second)
        self.assertEqual(len(logs.records), 1)
        self.assertEqual(events, ['sibling'])
        self.assertFalse(fiber.effects.pending())
        self.assertFalse(fiber.effects.failed())
        await fiber.aclose()
