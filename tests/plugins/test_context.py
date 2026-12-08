"""Context identity, live owner inheritance, and effect delegation."""
import asyncio
import json
from pathlib import Path
import unittest
from unittest.mock import patch

from pydis.core import Context, Fiber


class ContextTests(unittest.TestCase):
    def test_roots_have_independent_owners(self):
        first, second = Context(), Context()
        self.assertIs(first.root, first)
        self.assertIs(second.root, second)
        self.assertIsNot(first.fiber, second.fiber)
        self.assertEqual(first.fiber.get_effects(), [])

    def test_extend_does_not_construct_an_owner(self):
        ctx = Context()
        with patch('pydis.core.context.Fiber', side_effect=AssertionError('new owner')):
            child = ctx.extend()
        self.assertIsNot(child, ctx)
        self.assertIs(child.root, ctx)
        self.assertIs(child.fiber, ctx.fiber)

    def test_recorded_source_traces(self):
        fixture = json.loads((Path(__file__).parents[1] / 'fixtures/fiber.json').read_text())
        cases = [case for case in fixture['cases'] if case['name'].startswith('context-')]
        self.assertEqual(len(cases), 3)
        for case in cases:
            with self.subTest(case=case['name']):
                ctx, other = Context(), Context()
                original = ctx.fiber
                child = ctx.extend(fiber=other.fiber) if case['name'] == 'context-override' else ctx.extend()
                grandchild = child.extend()
                if case['name'] == 'context-inherited':
                    ctx.fiber = other.fiber
                out = [
                    child is not ctx,
                    grandchild.root is ctx,
                    child.fiber is ctx.fiber,
                    grandchild.fiber is child.fiber,
                    ctx.fiber is original,
                ]
                def setup():
                    out.append('setup')
                    return lambda: out.append('cleanup')
                effect = grandchild.effect(setup, 'watcher')
                out.extend(','.join(e.label for e in owner.get_effects()) for owner in [original, other.fiber])
                effect.close()
                out.extend(','.join(e.label for e in owner.get_effects()) for owner in [original, other.fiber])
                self.assertEqual(out, case['expected'])

    def test_child_assignment_shadows_without_mutating_parent_or_sibling(self):
        ctx = Context()
        child, sibling = ctx.extend(), ctx.extend()
        descendant = child.extend()
        child.fiber = Fiber()
        self.assertIs(descendant.fiber, child.fiber)
        self.assertIs(sibling.fiber, ctx.fiber)
        self.assertIsNot(child.fiber, ctx.fiber)
        replacement = Fiber()
        ctx.fiber = replacement
        self.assertIs(sibling.fiber, replacement)
        self.assertIsNot(child.fiber, replacement)
        self.assertIs(descendant.root, ctx)

    def test_effect_delegation_preserves_inline_execution_and_failure(self):
        ctx = Context().extend()
        seen = []
        error = ValueError('setup failed')
        def setup():
            seen.extend(e.label for e in ctx.fiber.get_effects())
            raise error
        with self.assertRaises(ValueError) as caught:
            ctx.effect(setup)
        self.assertIs(caught.exception, error)
        self.assertEqual(seen, ['anonymous'])
        self.assertEqual(ctx.fiber.get_effects(), [])


class AsyncContextTests(unittest.IsolatedAsyncioTestCase):
    async def test_owner_closes_effects_from_all_shared_contexts(self):
        ctx = Context()
        child = ctx.extend()
        calls = []
        first = ctx.effect(lambda: lambda: calls.append('root'))
        second = child.effect(lambda: lambda: calls.append('child'))
        await ctx.fiber.aclose()
        await first.closed()
        await second.closed()
        self.assertEqual(calls, ['child', 'root'])
        for view in [ctx, child, child.extend()]:
            with self.assertRaisesRegex(RuntimeError, 'inactive'):
                view.effect(lambda: None)

    async def test_explicit_owner_is_not_implicitly_attached_to_parent(self):
        ctx = Context()
        child = ctx.extend(fiber=Fiber())
        calls = []
        effect = child.effect(lambda: lambda: calls.append('child'))
        await ctx.fiber.aclose()
        self.assertEqual(calls, [])
        self.assertEqual(len(child.fiber.get_effects()), 1)
        await child.fiber.aclose()
        await effect.closed()
        self.assertEqual(calls, ['child'])

    async def test_pending_setup_is_owned_after_context_and_handle_are_dropped(self):
        ctx = Context()
        child = ctx.extend()
        gate = asyncio.Event()
        calls = []
        async def setup():
            await gate.wait()
            return lambda: calls.append('cleanup')
        child.effect(setup)
        del child
        gate.set()
        await ctx.fiber.aclose()
        self.assertEqual(calls, ['cleanup'])
        self.assertEqual(ctx.fiber.get_effects(), [])
