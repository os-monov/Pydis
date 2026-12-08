"""Repeated activation, bound service access, and dependent-first cleanup."""
import asyncio
import unittest

from pydis.core import Context, Fiber, FiberStatus


class DependencyLifecycleTests(unittest.IsolatedAsyncioTestCase):
    async def test_loss_preserves_registration_and_recreates_instance(self):
        ctx = Context()
        seen = []
        class Consumer:
            requirements = ['storage']
            def __init__(self, owner):
                seen.append(('start', owner.storage))
                owner.on('use', lambda: seen.append(('use', owner.storage)))
                owner.effect(lambda: lambda: seen.append(('stop', owner.storage)))
        first = ctx.provide('storage', 'first')
        consumer = ctx.plugin(Consumer)
        runtime = consumer.runtime
        await consumer.ready()
        first.close()
        self.assertFalse(consumer.available())
        await first.closed()
        self.assertTrue(ctx.registry.has(Consumer))
        self.assertIs(consumer.runtime, runtime)
        self.assertEqual(len(runtime.fibers), 1)
        ctx.emit('use')
        ctx.provide('storage', 'second')
        await consumer.ready()
        ctx.emit('use')
        self.assertEqual(seen, [('start', 'first'), ('stop', 'first'),
                                ('start', 'second'), ('use', 'second')])
        await ctx.fiber.aclose()
        self.assertEqual(ctx.registry.size, 0)

    async def test_replacement_waits_for_cleanup_and_retains_old_service(self):
        ctx = Context()
        entered, release = asyncio.Event(), asyncio.Event()
        seen = []
        class Consumer:
            requirements = ['storage']
            def __init__(self, owner):
                seen.append(('start', owner.storage))
                async def cleanup():
                    entered.set()
                    await release.wait()
                    seen.append(('stop', owner.storage, owner.get('storage')))
                owner.effect(lambda: cleanup)
        first = ctx.provide('storage', 'old')
        consumer = ctx.plugin(Consumer)
        await consumer.ready()
        first.close()
        replacement = ctx.provide('storage', 'new')
        await entered.wait()
        self.assertFalse(consumer.available())
        waiter = asyncio.create_task(consumer.ready())
        await asyncio.sleep(0)
        self.assertFalse(waiter.done())
        self.assertEqual(seen, [('start', 'old')])
        release.set()
        await first.closed()
        await waiter
        self.assertEqual(seen, [('start', 'old'), ('stop', 'old', 'new'), ('start', 'new')])
        self.assertEqual(ctx.storage, 'new')
        await consumer.aclose()
        replacement.close()
        await ctx.fiber.aclose()

    async def test_provider_cleanup_waits_for_entire_dependency_chain(self):
        ctx = Context()
        entered, release = asyncio.Event(), asyncio.Event()
        seen = []
        class Base:
            def __init__(self, owner):
                owner.provide('base', 'base')
                owner.effect(lambda: lambda: seen.append('base'))
        class Middle:
            requirements = ['base']
            def __init__(self, owner):
                owner.provide('middle', 'middle')
                owner.effect(lambda: lambda: seen.append('middle:' + owner.base))
        class Top:
            requirements = ['middle']
            def __init__(self, owner):
                async def cleanup():
                    entered.set()
                    await release.wait()
                    seen.append('top:' + owner.middle)
                owner.effect(lambda: cleanup)
        base = ctx.plugin(Base)
        middle = ctx.plugin(Middle)
        top = ctx.plugin(Top)
        await top.ready()
        base.close()
        self.assertFalse(middle.available())
        self.assertFalse(top.available())
        closing = asyncio.create_task(base.aclose())
        await entered.wait()
        self.assertEqual(seen, [])
        self.assertFalse(closing.done())
        release.set()
        await closing
        self.assertEqual(seen, ['top:middle', 'middle:base', 'base'])
        ctx.plugin(Base)
        await top.ready()
        self.assertTrue(middle.available())
        await ctx.fiber.aclose()

    async def test_loss_during_initialization_finishes_before_replacement(self):
        ctx = Context()
        entered, release = asyncio.Event(), asyncio.Event()
        seen = []
        class Consumer:
            requirements = ['storage']
            def __init__(self, owner):
                self.ctx = owner
                self.value = owner.storage
                seen.append('construct:' + self.value)
            async def initialize(self):
                if self.value == 'old':
                    entered.set()
                    await release.wait()
                self.ctx.effect(lambda: lambda: seen.append('effect:' + self.value))
                seen.append('ready:' + self.value)
                return lambda: seen.append('initialize cleanup:' + self.value)
        first = ctx.provide('storage', 'old')
        consumer = ctx.plugin(Consumer)
        await entered.wait()
        first.close()
        ctx.provide('storage', 'new')
        await asyncio.sleep(0)
        self.assertEqual(seen, ['construct:old'])
        release.set()
        await consumer.ready()
        self.assertEqual(seen, ['construct:old', 'ready:old', 'initialize cleanup:old',
                                'effect:old', 'construct:new', 'ready:new'])
        await ctx.fiber.aclose()

    async def test_superseded_initialization_failure_does_not_fail_replacement(self):
        ctx = Context()
        entered, release = asyncio.Event(), asyncio.Event()
        seen = []
        class Consumer:
            requirements = ['storage']
            def __init__(self, owner):
                self.value = owner.storage
                owner.effect(lambda: lambda: seen.append('cleanup:' + self.value))
            async def initialize(self):
                if self.value == 'old':
                    entered.set()
                    await release.wait()
                    raise ValueError('superseded')
                seen.append('ready:' + self.value)
        first = ctx.provide('storage', 'old')
        consumer = ctx.plugin(Consumer)
        await entered.wait()
        first.close()
        ctx.provide('storage', 'new')
        with self.assertLogs('pydis.core.fiber', level='ERROR'):
            release.set()
            await consumer.ready()
        self.assertEqual(seen, ['cleanup:old', 'ready:new'])
        await ctx.fiber.aclose()

    async def test_shutdown_during_retirement_prevents_reactivation(self):
        ctx = Context()
        entered, release = asyncio.Event(), asyncio.Event()
        seen = []
        class Consumer:
            requirements = ['storage']
            def __init__(self, owner):
                seen.append(owner.storage)
                async def cleanup():
                    entered.set()
                    await release.wait()
                owner.effect(lambda: cleanup)
        first = ctx.provide('storage', 'old')
        consumer = ctx.plugin(Consumer)
        await consumer.ready()
        first.close()
        ctx.provide('storage', 'new')
        await entered.wait()
        closing = asyncio.create_task(ctx.fiber.aclose())
        await asyncio.sleep(0)
        release.set()
        await closing
        self.assertEqual(seen, ['old'])
        self.assertEqual(ctx.registry.size, 0)
        with self.assertRaises(RuntimeError):
            await consumer.ready()

    async def test_cleanup_error_does_not_block_reactivation_or_other_dependents(self):
        ctx = Context()
        seen = []
        class Consumer:
            requirements = ['storage']
            def __init__(self, owner):
                value = owner.storage
                seen.append(value)
                def cleanup():
                    if value == 'old':
                        raise ValueError('cleanup')
                owner.effect(lambda: cleanup)
        first = ctx.provide('storage', 'old')
        one, two = ctx.plugin(Consumer), ctx.plugin(Consumer)
        await asyncio.gather(one.ready(), two.ready())
        with self.assertLogs('pydis.core.fiber', level='ERROR') as logs:
            first.close()
            ctx.provide('storage', 'new')
            await asyncio.gather(one.ready(), two.ready())
        self.assertEqual(seen, ['old', 'old', 'new', 'new'])
        self.assertEqual(len(logs.records), 2)
        await ctx.fiber.aclose()

    async def test_scope_isolation_and_value_updates_do_not_restart_other_instances(self):
        ctx = Context()
        isolated = ctx.isolate('storage')
        seen = []
        class Consumer:
            requirements = ['storage']
            def __init__(self, owner):
                seen.append(owner.storage)
        first = ctx.provide('storage', 'root')
        isolated.provide('storage', 'isolated')
        one, two = ctx.plugin(Consumer), isolated.plugin(Consumer)
        await asyncio.gather(one.ready(), two.ready())
        isolated.set('storage', 'changed value')
        first.close()
        ctx.provide('storage', 'replacement')
        await one.ready()
        self.assertTrue(two.available())
        self.assertEqual(seen, ['root', 'isolated', 'replacement'])
        await ctx.fiber.aclose()

    async def test_transient_loss_before_scheduled_constructor_skips_stale_activation(self):
        ctx = Context()
        seen = []
        class Consumer:
            requirements = ['storage']
            def __init__(self, owner):
                seen.append(owner.storage)
        first = ctx.provide('storage', 'old')
        consumer = ctx.plugin(Consumer)
        await asyncio.sleep(0)  # Select providers; constructor is still scheduled.
        first.close()
        ctx.provide('storage', 'new')
        await consumer.ready()
        self.assertEqual(seen, ['new'])
        await ctx.fiber.aclose()

    async def test_repeated_replacement_coalesces_to_latest_after_cleanup(self):
        ctx = Context()
        entered, release = asyncio.Event(), asyncio.Event()
        seen = []
        class Consumer:
            requirements = ['storage']
            def __init__(self, owner):
                seen.append(owner.storage)
                async def cleanup():
                    entered.set()
                    await release.wait()
                owner.effect(lambda: cleanup)
        first = ctx.provide('storage', 'first')
        consumer = ctx.plugin(Consumer)
        await consumer.ready()
        first.close()
        await entered.wait()
        for value in ('second', 'third'):
            replacement = ctx.provide('storage', value)
            await asyncio.sleep(0)
            replacement.close()
        ctx.provide('storage', 'last')
        waiter = asyncio.create_task(consumer.ready())
        await asyncio.sleep(0)
        waiter.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await waiter
        release.set()
        await consumer.ready()
        self.assertEqual(seen, ['first', 'last'])
        await ctx.fiber.aclose()

    async def test_canceling_provider_close_wait_keeps_cleanup_owned(self):
        ctx = Context()
        entered, release = asyncio.Event(), asyncio.Event()
        seen = []
        class Provider:
            def __init__(self, owner):
                owner.provide('storage', 'disk')
                owner.effect(lambda: lambda: seen.append('provider'))
        class Consumer:
            requirements = ['storage']
            def __init__(self, owner):
                async def cleanup():
                    entered.set()
                    await release.wait()
                    seen.append('consumer')
                owner.effect(lambda: cleanup)
        provider = ctx.plugin(Provider)
        consumer = ctx.plugin(Consumer)
        await consumer.ready()
        closing = asyncio.create_task(provider.aclose())
        await entered.wait()
        closing.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await closing
        with self.assertRaisesRegex(RuntimeError, 'inactive'):
            consumer.ctx.effect(lambda: None)
        self.assertEqual(seen, [])
        release.set()
        await provider.aclose()
        self.assertEqual(seen, ['consumer', 'provider'])
        await ctx.fiber.aclose()

    async def test_nested_plugins_unload_and_recreate_with_parent_activation(self):
        ctx = Context()
        seen = []
        class Child:
            def __init__(self, owner):
                owner.effect(lambda: lambda: seen.append('child:' + owner.storage))
        class Consumer:
            requirements = ['storage']
            def __init__(self, owner):
                owner.plugin(Child)
        first = ctx.provide('storage', 'old')
        consumer = ctx.plugin(Consumer)
        await consumer.ready()
        child_runtime = ctx.registry.get(Child)
        old_child = next(iter(child_runtime.fibers))
        first.close()
        ctx.provide('storage', 'new')
        await consumer.ready()
        self.assertEqual(seen, ['child:old'])
        self.assertFalse(old_child.active())
        self.assertIsNot(ctx.registry.get(Child), child_runtime)
        await ctx.fiber.aclose()
        self.assertEqual(seen, ['child:old', 'child:new'])

    async def test_reactivation_failure_rolls_back_without_retrying_forever(self):
        ctx = Context()
        seen = []
        error = ValueError('replacement failed')
        class Consumer:
            requirements = ['storage']
            def __init__(self, owner):
                value = owner.storage
                seen.append(value)
                owner.provide('partial', value)
                if value == 'bad':
                    raise error
        first = ctx.provide('storage', 'good')
        consumer = ctx.plugin(Consumer)
        await consumer.ready()
        first.close()
        with self.assertLogs('pydis.core.fiber', level='ERROR'):
            replacement = ctx.provide('storage', 'bad')
            with self.assertRaises(ValueError) as caught:
                await consumer.ready()
        self.assertIs(caught.exception, error)
        self.assertIsNone(ctx.get('partial'))
        self.assertFalse(ctx.registry.has(Consumer))
        replacement.close()
        ctx.provide('storage', 'later')
        await asyncio.sleep(0)
        self.assertEqual(seen, ['good', 'bad'])
        await ctx.fiber.aclose()

    async def test_settings_are_retained_across_activations(self):
        ctx = Context()
        seen, validated = [], []
        class Settings:
            @classmethod
            def from_mapping(cls, values):
                validated.append(values)
                return cls()
        class Consumer:
            requirements = ['storage']
            def __init__(self, owner, settings):
                seen.append(settings)
        Consumer.Settings = Settings
        first = ctx.provide('storage', 'old')
        consumer = ctx.plugin(Consumer, {'path': 'local'})
        await consumer.ready()
        first.close()
        ctx.provide('storage', 'new')
        await consumer.ready()
        self.assertEqual(len(validated), 1)
        self.assertEqual(len(seen), 2)
        self.assertIs(seen[0], seen[1])
        await ctx.fiber.aclose()

    async def test_recorded_source_lifecycle_traces(self):
        import json
        from pathlib import Path
        fixture = json.loads((Path(__file__).parents[1] / 'fixtures/fiber.json').read_text())
        expected = {case['name']: case['expected'] for case in fixture['cases']}
        for name in ('dependency-reactivation', 'dependency-replacement-cleanup',
                     'dependency-chain-cleanup', 'dependency-loss-during-startup'):
            with self.subTest(name=name):
                ctx = Context()
                out = []
                entered, release = asyncio.Event(), asyncio.Event()
                if name == 'dependency-chain-cleanup':
                    class Base:
                        def __init__(self, owner):
                            owner.provide('base', 'base')
                            owner.effect(lambda: lambda: out.append('base'))
                    class Middle:
                        requirements = ['base']
                        def __init__(self, owner):
                            owner.provide('middle', 'middle')
                            owner.effect(lambda: lambda: out.append('middle:' + owner.base))
                    class Top:
                        requirements = ['middle']
                        def __init__(self, owner):
                            async def cleanup():
                                entered.set()
                                await release.wait()
                                out.append('top:' + owner.middle)
                            owner.effect(lambda: cleanup)
                    base = ctx.plugin(Base)
                    middle = ctx.plugin(Middle)
                    top = ctx.plugin(Top)
                    await top.ready()
                    closing = asyncio.create_task(base.aclose())
                    await entered.wait()
                    out.append('cleanup waiting')
                    release.set()
                    await closing
                    out.append('registered:' + str(ctx.registry.has(Top)).lower()
                               + ':' + str(ctx.registry.has(Middle)).lower())
                elif name == 'dependency-loss-during-startup':
                    class Consumer:
                        requirements = ['storage']
                        def __init__(self, owner):
                            self.ctx, self.value = owner, owner.storage
                            out.append('construct:' + self.value)
                        async def initialize(self):
                            if self.value == 'old':
                                entered.set()
                                await release.wait()
                            self.ctx.effect(lambda: lambda: out.append('effect:' + self.value))
                            out.append('ready:' + self.value)
                            return lambda: out.append('initialize cleanup:' + self.value)
                    first = ctx.provide('storage', 'old')
                    consumer = ctx.plugin(Consumer)
                    await entered.wait()
                    first.close()
                    ctx.provide('storage', 'new')
                    release.set()
                    await first.closed()
                    await consumer.ready()
                    await consumer.aclose()
                else:
                    replacement = name == 'dependency-replacement-cleanup'
                    class Consumer:
                        requirements = ['storage']
                        def __init__(self, owner):
                            out.append('start:' + owner.storage)
                            async def cleanup():
                                entered.set()
                                await release.wait()
                                out.append('stop:' + owner.storage + ':current:' + owner.get('storage'))
                            owner.effect(lambda: cleanup if replacement else
                                         lambda: out.append('stop:' + owner.storage))
                    first = ctx.provide('storage', 'old' if replacement else 'first')
                    consumer = ctx.plugin(Consumer)
                    await consumer.ready()
                    first.close()
                    if replacement:
                        ctx.provide('storage', 'new')
                        await entered.wait()
                        out.append('cleanup waiting')
                        release.set()
                        await first.closed()
                    else:
                        await first.closed()
                        out.append('registered:' + str(ctx.registry.has(Consumer)).lower())
                        ctx.provide('storage', 'second')
                    await consumer.ready()
                    await consumer.aclose()
                self.assertEqual(out, expected[name])
                await ctx.fiber.aclose()

    async def test_diamond_releases_shared_provider_after_both_branches(self):
        ctx = Context()
        seen = []
        class Base:
            def __init__(self, owner):
                owner.provide('base', object())
                owner.effect(lambda: lambda: seen.append('base'))
        class Left:
            requirements = ['base']
            def __init__(self, owner):
                owner.provide('left', object())
                owner.effect(lambda: lambda: seen.append('left'))
        class Right:
            requirements = ['base']
            def __init__(self, owner):
                owner.provide('right', object())
                owner.effect(lambda: lambda: seen.append('right'))
        class Top:
            requirements = ['left', 'right']
            def __init__(self, owner):
                owner.effect(lambda: lambda: seen.append('top'))
        base = ctx.plugin(Base)
        ctx.plugin(Left)
        ctx.plugin(Right)
        top = ctx.plugin(Top)
        await top.ready()
        await asyncio.wait_for(base.aclose(), 1)
        self.assertEqual(seen[0], 'top')
        self.assertCountEqual(seen[1:3], ['left', 'right'])
        self.assertEqual(seen[-1], 'base')
        await ctx.fiber.aclose()

    async def test_same_fiber_isolated_view_does_not_read_dependencies_parent_scope(self):
        ctx = Context()
        entered, release = asyncio.Event(), asyncio.Event()
        seen = []
        label = object()
        ctx.isolate('storage', label).provide('storage', 'isolated')
        class Consumer:
            requirements = ['storage']
            def __init__(self, owner):
                isolated = owner.isolate('storage', label)
                async def cleanup():
                    entered.set()
                    await release.wait()
                    seen.append((owner.storage, isolated.storage))
                owner.effect(lambda: cleanup)
        first = ctx.provide('storage', 'root')
        consumer = ctx.plugin(Consumer)
        await consumer.ready()
        first.close()
        await entered.wait()
        release.set()
        await first.closed()
        self.assertEqual(seen, [('root', 'isolated')])
        await ctx.fiber.aclose()

    async def test_canceling_root_shutdown_wait_does_not_abandon_provider_cleanup(self):
        ctx = Context()
        entered, release, closed = asyncio.Event(), asyncio.Event(), asyncio.Event()
        ctx.provide('storage', 'root')
        ctx.effect(lambda: closed.set)
        class Consumer:
            requirements = ['storage']
            def __init__(self, owner):
                async def cleanup():
                    entered.set()
                    await release.wait()
                owner.effect(lambda: cleanup)
        consumer = ctx.plugin(Consumer)
        await consumer.ready()
        closing = asyncio.create_task(ctx.fiber.aclose())
        await entered.wait()
        closing.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await closing
        self.assertFalse(closed.is_set())
        release.set()
        await asyncio.wait_for(closed.wait(), 1)
        await ctx.fiber.aclose()
        self.assertEqual(ctx.registry.size, 0)

    async def test_reproviding_same_value_still_creates_a_new_activation(self):
        ctx = Context()
        value = object()
        seen = []
        class Consumer:
            requirements = ['storage']
            def __init__(self, owner):
                seen.append(owner.storage)
        first = ctx.provide('storage', value)
        consumer = ctx.plugin(Consumer)
        await consumer.ready()
        first.close()
        ctx.provide('storage', value)
        await consumer.ready()
        self.assertEqual(seen, [value, value])
        await ctx.fiber.aclose()

    async def test_returned_initializer_cleanup_precedes_late_effect_on_close(self):
        ctx = Context()
        entered, release = asyncio.Event(), asyncio.Event()
        seen = []
        class Plugin:
            def __init__(self, owner):
                self.ctx = owner
            async def initialize(self):
                self.ctx.effect(lambda: lambda: seen.append('effect'))
                entered.set()
                await release.wait()
                return lambda: seen.append('initializer')
        plugin = ctx.plugin(Plugin)
        await entered.wait()
        plugin.close()
        release.set()
        await plugin.aclose()
        self.assertEqual(seen, ['initializer', 'effect'])
        await ctx.fiber.aclose()

    async def test_status_tracks_activation_retirement_and_permanent_close(self):
        ctx = Context()
        initialized, initialize = asyncio.Event(), asyncio.Event()
        cleaning, cleanup = asyncio.Event(), asyncio.Event()
        class Consumer:
            requirements = ['storage']
            def __init__(self, owner):
                pass
            async def initialize(self):
                initialized.set()
                await initialize.wait()
                async def dispose():
                    cleaning.set()
                    await cleanup.wait()
                return dispose
        consumer = ctx.plugin(Consumer)
        self.assertIs(consumer.status, FiberStatus.PENDING)
        storage = ctx.provide('storage', 'disk')
        await initialized.wait()
        self.assertIs(consumer.status, FiberStatus.INITIALIZING)
        initialize.set()
        await consumer.ready()
        self.assertIs(consumer.status, FiberStatus.ACTIVE)
        storage.close()
        self.assertIs(consumer.status, FiberStatus.RETIRING)
        await cleaning.wait()
        self.assertFalse(consumer.active())
        cleanup.set()
        await storage.closed()
        self.assertIs(consumer.status, FiberStatus.PENDING)
        ctx.provide('storage', 'new')
        await consumer.ready()
        self.assertIs(consumer.status, FiberStatus.ACTIVE)
        consumer.close()
        self.assertIs(consumer.status, FiberStatus.CLOSING)
        await consumer.aclose()
        self.assertIs(consumer.status, FiberStatus.CLOSED)
        consumer.close()
        self.assertIs(consumer.status, FiberStatus.CLOSED)
        await ctx.fiber.aclose()

    async def test_retiring_status_does_not_mean_initialization_has_finished(self):
        ctx = Context()
        entered, release = asyncio.Event(), asyncio.Event()
        seen = []
        class Consumer:
            requirements = ['storage']
            def __init__(self, owner):
                pass
            async def initialize(self):
                entered.set()
                await release.wait()
                seen.append('initialized')
                return lambda: seen.append('cleanup')
        storage = ctx.provide('storage', 'disk')
        consumer = ctx.plugin(Consumer)
        await entered.wait()
        storage.close()
        self.assertIs(consumer.status, FiberStatus.RETIRING)
        self.assertTrue(consumer.active())  # Startup is still allowed to settle.
        self.assertFalse(consumer.available())
        self.assertEqual(seen, [])
        consumer.close()
        self.assertIs(consumer.status, FiberStatus.CLOSING)
        ctx.provide('storage', 'replacement')
        self.assertIs(consumer.status, FiberStatus.CLOSING)
        self.assertFalse(consumer.active())
        release.set()
        await consumer.aclose()
        self.assertEqual(seen, ['initialized', 'cleanup'])
        self.assertIs(consumer.status, FiberStatus.CLOSED)
        await ctx.fiber.aclose()

    async def test_plain_fiber_and_startup_failure_reach_closed_status(self):
        plain = Fiber()
        self.assertIs(plain.status, FiberStatus.ACTIVE)
        plain.close()
        self.assertIs(plain.status, FiberStatus.CLOSED)
        ctx = Context()
        class Bad:
            def __init__(self, owner):
                pass
            async def initialize(self):
                raise ValueError('startup')
        bad = ctx.plugin(Bad)
        self.assertIs(bad.status, FiberStatus.INITIALIZING)
        with self.assertLogs('pydis.core.fiber', level='ERROR'):
            with self.assertRaises(ValueError):
                await bad.ready()
        self.assertIs(bad.status, FiberStatus.CLOSED)
        await ctx.fiber.aclose()
