"""Executed reference comparisons for registry iteration and service views."""
import json
from pathlib import Path
import unittest

from pydis.core import Context, Service


class BindingReferenceTests(unittest.IsolatedAsyncioTestCase):
    def expected(self, name):
        fixture = Path(__file__).parents[1] / 'fixtures' / 'fiber.json'
        return next(case['expected'] for case in json.loads(fixture.read_text())['cases']
                    if case['name'] == name)

    async def test_shared_state_and_consumer_ownership(self):
        ctx = Context()
        output = []

        class Counter(Service):
            provide = 'counter'

            def __init__(self, owner):
                self.count = 0
                super().__init__(owner)

            def increment(self):
                self.count += 1
                return self.count

            @property
            def doubled(self):
                return self.count * 2

            @doubled.setter
            def doubled(self, value):
                self.count = value // 2

            def watch(self, label):
                self.ctx.effect(lambda: lambda: output.append(label))

        original = Counter(ctx)
        other = ctx.extend()
        output.extend([ctx.counter.increment(), other.counter.increment(), original.count])
        other.counter.doubled = 10
        output.extend([ctx.counter.doubled, original.count])

        class Consumer:
            requirements = ('counter',)

            def __init__(self, owner):
                owner.counter.watch('consumer cleanup')

        fiber = ctx.plugin(Consumer)
        await fiber.ready()
        await fiber.aclose()
        output.append(original.count)
        self.assertEqual(output, self.expected('binding-shared-state-and-ownership'))
        await ctx.fiber.aclose()

    async def test_live_registry_iteration(self):
        ctx = Context()

        class First:
            def __init__(self, owner): pass

        class Second:
            def __init__(self, owner): pass

        class Third:
            def __init__(self, owner): pass

        ctx.plugin(First)
        ctx.plugin(Second)
        iterator = ctx.registry.keys()
        output = [next(iterator).__name__]
        ctx.registry.delete(Second)
        ctx.plugin(Third)
        output.extend([next(iterator).__name__, next(iterator, None) is None])
        output.extend([ctx.registry.size, ctx.registry.has(Second), ctx.registry.counter])
        self.assertEqual(output, self.expected('registry-map-live-iteration'))
        await ctx.fiber.aclose()
