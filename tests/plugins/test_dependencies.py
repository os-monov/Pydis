"""Required services and one-time activation in the registration scope."""
import asyncio
import json
from pathlib import Path
import unittest

from pydis.core import Context


class DependencyTests(unittest.IsolatedAsyncioTestCase):
    async def test_waits_for_all_dependencies_and_runs_once(self):
        ctx = Context()
        seen = []
        class Plugin:
            requirements = ['storage', 'clock', 'storage']
            def __init__(self, owner):
                seen.append((owner.storage, owner.clock))
        fiber = ctx.plugin(Plugin)
        self.assertEqual(fiber.requirements, ('storage', 'clock'))
        self.assertEqual(fiber.missing(), ('storage', 'clock'))
        self.assertTrue(ctx.registry.has(Plugin))
        waiting = asyncio.create_task(fiber.ready())
        await asyncio.sleep(0)
        ctx.provide('storage', 'disk')
        await asyncio.sleep(0)
        self.assertFalse(waiting.done())
        self.assertEqual(seen, [])
        self.assertEqual(fiber.missing(), ('clock',))
        ctx.provide('clock', 0)
        await waiting
        self.assertEqual(seen, [('disk', 0)])
        self.assertEqual(fiber.missing(), ())
        ctx.provide('unrelated', object())
        ctx.set('storage', 'other')
        await asyncio.sleep(0)
        self.assertEqual(seen, [('disk', 0)])
        await ctx.fiber.aclose()

    async def test_existing_falsy_services_satisfy_dependencies(self):
        for value in [None, False, 0, '', {}, []]:
            with self.subTest(value=value):
                ctx = Context()
                ctx.provide('storage', value)
                seen = []
                class Plugin:
                    requirements = ('storage',)
                    def __init__(self, owner):
                        seen.append(owner.storage)
                fiber = ctx.plugin(Plugin)
                await fiber.ready()
                self.assertEqual(seen, [value])
                await ctx.fiber.aclose()

    async def test_scope_and_separate_roots(self):
        ctx, other = Context(), Context()
        ctx.provide('storage', 'root')
        isolated = ctx.isolate('storage')
        seen = []
        class Plugin:
            requirements = ['storage']
            def __init__(self, owner):
                seen.append(owner.storage)
        fiber = isolated.plugin(Plugin)
        await asyncio.sleep(0)
        other.provide('storage', 'other')
        await asyncio.sleep(0)
        self.assertEqual(seen, [])
        self.assertEqual(fiber.missing(), ('storage',))
        isolated.provide('storage', 'isolated')
        await fiber.ready()
        self.assertEqual(seen, ['isolated'])
        await ctx.fiber.aclose()
        await other.fiber.aclose()

    async def test_close_pending_never_constructs_and_wakes_ready_waiter(self):
        ctx = Context()
        class Plugin:
            requirements = ['storage']
            def __init__(self, owner):
                raise AssertionError('closed pending plugin constructed')
        fiber = ctx.plugin(Plugin)
        waiter = asyncio.create_task(fiber.ready())
        await asyncio.sleep(0)
        await fiber.aclose()
        with self.assertRaisesRegex(RuntimeError, 'closed before becoming ready'):
            await waiter
        self.assertFalse(ctx.registry.has(Plugin))
        self.assertEqual(ctx.fiber.get_effects(), [])
        ctx.provide('storage', 'late')
        await asyncio.sleep(0)
        await ctx.fiber.aclose()

    async def test_cancel_waiter_does_not_abandon_pending_plugin(self):
        ctx = Context()
        seen = []
        class Plugin:
            requirements = ['storage']
            def __init__(self, owner):
                seen.append('constructed')
        fiber = ctx.plugin(Plugin)
        waiting = asyncio.create_task(fiber.ready())
        await asyncio.sleep(0)
        waiting.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await waiting
        ctx.provide('storage', 'disk')
        await fiber.ready()
        self.assertEqual(seen, ['constructed'])
        await ctx.fiber.aclose()

    async def test_parent_close_with_missing_dependencies_does_not_hang(self):
        ctx = Context()
        class Plugin:
            requirements = ['never']
            def __init__(self, owner):
                raise AssertionError('constructor ran')
        ctx.plugin(Plugin)
        await asyncio.sleep(0)
        await ctx.fiber.aclose()
        self.assertEqual(ctx.registry.size, 0)

    async def test_provider_must_finish_initialization(self):
        ctx = Context()
        entered, release = asyncio.Event(), asyncio.Event()
        seen = []
        class Provider:
            def __init__(self, owner):
                owner.provide('storage', 'disk')
            async def initialize(self):
                entered.set()
                await release.wait()
                seen.append('provider ready')
        class Consumer:
            requirements = ['storage']
            def __init__(self, owner):
                seen.append('consumer constructed')
            async def initialize(self):
                seen.append('consumer ready')
        consumer = ctx.plugin(Consumer)
        provider = ctx.plugin(Provider)
        await entered.wait()
        self.assertEqual(consumer.missing(), ('storage',))
        self.assertEqual(seen, [])
        release.set()
        await consumer.ready()
        self.assertEqual(seen, ['provider ready', 'consumer constructed', 'consumer ready'])
        await provider.ready()
        await ctx.fiber.aclose()

    async def test_failed_provider_does_not_activate_consumer(self):
        ctx = Context()
        seen = []
        class Provider:
            def __init__(self, owner):
                owner.provide('storage', 'partial')
            async def initialize(self):
                raise ValueError('provider failed')
        class Consumer:
            requirements = ['storage']
            def __init__(self, owner):
                seen.append('consumer')
        consumer = ctx.plugin(Consumer)
        with self.assertLogs('pydis.core.fiber', level='ERROR'):
            provider = ctx.plugin(Provider)
            with self.assertRaises(ValueError):
                await provider.ready()
        self.assertEqual(seen, [])
        self.assertEqual(consumer.missing(), ('storage',))
        ctx.provide('storage', 'replacement')
        await consumer.ready()
        self.assertEqual(seen, ['consumer'])
        await ctx.fiber.aclose()

    async def test_removal_before_activation_rechecks_availability(self):
        ctx = Context()
        seen = []
        class Plugin:
            requirements = ['storage']
            def __init__(self, owner):
                seen.append(owner.storage)
        fiber = ctx.plugin(Plugin)
        await asyncio.sleep(0)
        registration = ctx.provide('storage', 'temporary')
        registration.close()
        await asyncio.sleep(0)
        self.assertEqual(seen, [])
        ctx.provide('storage', 'stable')
        await fiber.ready()
        self.assertEqual(seen, ['stable'])
        await ctx.fiber.aclose()

    async def test_delayed_constructor_failure_rolls_back_without_failing_provider(self):
        ctx = Context()
        error = ValueError('constructor')
        class Plugin:
            requirements = ['storage']
            def __init__(self, owner):
                owner.provide('partial', object())
                raise error
        fiber = ctx.plugin(Plugin)
        with self.assertLogs('pydis.core.fiber', level='ERROR'):
            provider = ctx.provide('storage', 'disk')
            with self.assertRaises(ValueError) as caught:
                await fiber.ready()
            self.assertIs(caught.exception, error)
        self.assertEqual(ctx.storage, 'disk')
        self.assertIsNone(ctx.get('partial'))
        self.assertFalse(ctx.registry.has(Plugin))
        provider.close()
        await ctx.fiber.aclose()

    async def test_chain_activates_bottom_up(self):
        ctx = Context()
        seen = []
        class Top:
            requirements = ['middle']
            def __init__(self, owner):
                seen.append('top')
        class Middle:
            requirements = ['base']
            def __init__(self, owner):
                seen.append('middle')
                owner.provide('middle', object())
        top = ctx.plugin(Top)
        ctx.plugin(Middle)
        ctx.provide('base', object())
        await top.ready()
        self.assertEqual(seen, ['middle', 'top'])
        await ctx.fiber.aclose()

    async def test_invalid_declarations_leave_no_registration(self):
        ctx = Context()
        for requirements in ['storage', {'storage': None}, None, [1], ['']]:
            class Plugin:
                pass
            Plugin.requirements = requirements
            with self.subTest(requirements=requirements):
                with self.assertRaises(TypeError):
                    ctx.plugin(Plugin)
        self.assertEqual(ctx.registry.size, 0)
        self.assertEqual(ctx.fiber.get_effects(), [])
        await ctx.fiber.aclose()

    async def test_circular_dependencies_can_be_disposed_while_pending(self):
        ctx = Context()
        class A:
            requirements = ['b']
            def __init__(self, owner):
                owner.provide('a', object())
        class B:
            requirements = ['a']
            def __init__(self, owner):
                owner.provide('b', object())
        first, second = ctx.plugin(A), ctx.plugin(B)
        await asyncio.sleep(0)
        self.assertEqual(first.missing(), ('b',))
        self.assertEqual(second.missing(), ('a',))
        await ctx.fiber.aclose()
        self.assertEqual(ctx.registry.size, 0)

    async def test_recorded_source_traces(self):
        fixture = json.loads((Path(__file__).parents[1] / 'fixtures/fiber.json').read_text())
        expected = {case['name']: case['expected'] for case in fixture['cases']}
        ctx = Context()
        out = []
        class Consumer:
            requirements = ['storage', 'clock']
            def __init__(self, owner):
                out.append(f'construct:{owner.storage}:{owner.clock}')
                owner.effect(lambda: lambda: out.append('cleanup'))
        fiber = ctx.plugin(Consumer)
        await asyncio.sleep(0)
        out.append('pending:' + str(ctx.registry.has(Consumer)).lower())
        ctx.provide('storage', 'disk')
        await asyncio.sleep(0)
        out.append('one dependency')
        ctx.provide('clock', 0)
        await fiber.ready()
        out.append('ready')
        await fiber.aclose()
        out.append('registered:' + str(ctx.registry.has(Consumer)).lower())
        self.assertEqual(out, expected['dependency-required'])
        await ctx.fiber.aclose()

        ctx = Context()
        out = []
        entered, release = asyncio.Event(), asyncio.Event()
        class Provider:
            def __init__(self, owner):
                owner.provide('storage', 'disk')
            async def initialize(self):
                entered.set()
                await release.wait()
                out.append('provider ready')
        class Consumer:
            requirements = ['storage']
            def __init__(self, owner):
                out.append('consumer:' + owner.storage)
        consumer = ctx.plugin(Consumer)
        provider = ctx.plugin(Provider)
        await entered.wait()
        out.append('waiting')
        release.set()
        await provider.ready()
        await consumer.ready()
        self.assertEqual(out, expected['dependency-provider-ready'])
        await ctx.fiber.aclose()
