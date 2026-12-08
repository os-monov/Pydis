"""Caller-bound service views share state without sharing lifetime ownership."""
import asyncio
import unittest

from pydis.core import Context, Fiber, Service


class Counter(Service):
    provide = 'counter'

    def __init__(self, ctx):
        self.count = 0
        self.history = []
        super().__init__(ctx)

    def increment(self):
        self.count += 1
        self.history.append(self.count)
        return self.count

    @property
    def doubled(self):
        return self.count * 2

    @doubled.setter
    def doubled(self, value):
        self.count = value // 2

    async def identify(self, gate):
        before = self.ctx
        await gate.wait()
        return before, self.ctx

    def watch(self, label, output):
        return self.ctx.effect(lambda: lambda: output.append(label))


class ServiceBindingTests(unittest.IsolatedAsyncioTestCase):
    async def test_views_share_scalar_and_mutable_state_without_reconstruction(self):
        ctx = Context()
        original = Counter(ctx)
        other = ctx.extend()
        first, second = ctx.counter, other.counter
        self.assertIsInstance(first, Counter)
        self.assertIsNot(first, second)
        self.assertIs(first.ctx, ctx)
        self.assertIs(second.ctx, other)
        self.assertIs(original.ctx, ctx)
        self.assertEqual(first.increment(), 1)
        self.assertEqual(second.increment(), 2)
        self.assertEqual(original.count, 2)
        self.assertEqual(first.history, [1, 2])
        self.assertEqual(second.doubled, 4)
        second.doubled = 10
        self.assertEqual(original.count, 5)
        self.assertEqual(first.doubled, 10)
        first.extra = 'shared'
        self.assertEqual(second.extra, 'shared')
        del second.extra
        self.assertFalse(hasattr(original, 'extra'))
        await ctx.fiber.aclose()

    async def test_concurrent_async_calls_keep_their_context(self):
        ctx = Context()
        original = Counter(ctx)
        one, two = ctx.extend(), ctx.extend()
        gate = asyncio.Event()
        a = asyncio.create_task(one.counter.identify(gate))
        b = asyncio.create_task(two.counter.identify(gate))
        await asyncio.sleep(0)
        gate.set()
        self.assertEqual(await a, (one, one))
        self.assertEqual(await b, (two, two))
        self.assertIs(original.ctx, ctx)
        await ctx.fiber.aclose()

    async def test_watch_effects_belong_to_each_consumer(self):
        ctx, seen = Context(), []
        original = Counter(ctx)
        class Consumer:
            requirements = ['counter']
            def __init__(self, owner):
                owner.counter.watch(owner.fiber.uid, seen)
        first, second = ctx.plugin(Consumer), ctx.plugin(Consumer)
        await asyncio.gather(first.ready(), second.ready())
        first_uid, second_uid = first.uid, second.uid
        await first.aclose()
        self.assertEqual(seen, [first_uid])
        self.assertEqual(original.count, 0)
        self.assertTrue(second.available())
        await second.aclose()
        self.assertEqual(seen, [first_uid, second_uid])
        self.assertIsNotNone(ctx.get('counter'))
        await ctx.fiber.aclose()

    async def test_provider_shutdown_waits_for_consumer_watch_cleanup(self):
        ctx, seen = Context(), []
        class Provider(Counter):
            def __init__(self, owner):
                owner.effect(lambda: lambda: seen.append('provider'))
                super().__init__(owner)
        class Consumer:
            requirements = ['counter']
            def __init__(self, owner):
                owner.counter.watch('consumer', seen)
        provider = ctx.plugin(Provider)
        self.assertIsInstance(ctx.counter, Provider)
        self.assertIs(ctx.counter.ctx, ctx)
        self.assertIs(ctx.registry.get(Provider), provider.runtime)
        self.assertEqual(ctx.counter.increment(), 1)
        consumer = ctx.plugin(Consumer)
        await consumer.ready()
        await provider.aclose()
        self.assertEqual(seen, ['consumer', 'provider'])
        self.assertIsNone(ctx.get('counter'))
        await ctx.fiber.aclose()

    async def test_isolated_services_do_not_share_state(self):
        ctx = Context()
        original = Counter(ctx)
        isolated = ctx.isolate('counter')
        replacement = Counter(isolated)
        ctx.counter.increment()
        isolated.counter.increment()
        isolated.counter.increment()
        self.assertEqual((original.count, replacement.count), (1, 2))
        self.assertIs(isolated.counter.ctx, isolated)
        await ctx.fiber.aclose()

    async def test_get_mixin_and_inherited_methods_bind_to_caller(self):
        ctx, seen = Context(), []
        class Child(Counter):
            def increment(self):
                return super().increment() + 10
        original = Child(ctx)
        other = ctx.extend(fiber=Fiber())
        other.fiber.ctx = other
        ctx.mixin('counter', {'increment': 'increment_counter', 'doubled': 'double_count'})
        self.assertIs(other.get('counter').ctx, other)
        self.assertEqual(other.increment_counter(), 11)
        other.double_count = 12
        self.assertEqual(original.count, 6)
        bound = other.counter.bind(ctx)
        self.assertIs(bound.ctx, ctx)
        self.assertIs(original.ctx, ctx)
        other.counter.watch('other', seen)
        await other.fiber.aclose()
        self.assertEqual(seen, ['other'])
        await ctx.fiber.aclose()

    async def test_callable_service_uses_caller_and_shared_state(self):
        ctx = Context()
        class Callable(Counter):
            def __call__(self):
                return self.ctx, self.increment()
        Callable(ctx)
        other = ctx.extend()
        self.assertEqual(other.counter(), (other, 1))
        self.assertEqual(ctx.counter(), (ctx, 2))
        await ctx.fiber.aclose()

    async def test_plain_values_are_not_implicitly_bound(self):
        ctx = Context()
        class Plain:
            def bind(self, owner):
                raise AssertionError('arbitrary bind method must not be called')
        value = Plain()
        ctx.provide('plain', value)
        self.assertIs(ctx.extend().plain, value)
        await ctx.fiber.aclose()

    async def test_explicit_names_invalid_names_and_context_is_readonly(self):
        ctx = Context()
        named = Service(ctx, 'named')
        self.assertEqual(named.name, 'named')
        for name in ['', 12, None]:
            with self.assertRaises(TypeError):
                Service(ctx, name)
        with self.assertRaises(AttributeError):
            ctx.named.ctx = ctx.extend()
        with self.assertRaises(ValueError):
            Service(ctx, 'named')
        await ctx.fiber.aclose()

    async def test_additional_slots_are_rejected_instead_of_copying_state(self):
        with self.assertRaisesRegex(TypeError, 'additional slots'):
            class Invalid(Service):
                __slots__ = ('count',)
        class EmptySlots(Counter):
            __slots__ = ()
        ctx = Context()
        original = EmptySlots(ctx)
        ctx.counter.increment()
        self.assertEqual(original.count, 1)
        await ctx.fiber.aclose()

    async def test_saved_view_cannot_register_effects_after_caller_closes(self):
        ctx = Context()
        Counter(ctx)
        other = ctx.extend(fiber=Fiber())
        other.fiber.ctx = other
        bound = other.counter
        await other.fiber.aclose()
        with self.assertRaises(RuntimeError):
            bound.watch('late', [])
        # Service object state is not itself an access-control boundary.
        self.assertEqual(bound.increment(), 1)
        await ctx.fiber.aclose()
