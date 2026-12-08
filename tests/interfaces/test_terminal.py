"""Exercise the actual Textual app with its headless pilot."""
import asyncio
import importlib.util
import unittest

AVAILABLE = importlib.util.find_spec('textual') is not None
if AVAILABLE:
    from textual.widgets import Input, Static, Markdown
    from pydis.interfaces.terminal import Playground
    from pydis.harness import Harness
    from pydis.plugins import Sessions, Projection, SystemPrompt, Tools, ToolCalls, LlmRuntime, Loops
    from pydis.plugins.llm import LlmResponse, MockProvider
    from pydis.plugins.sessions import Message, FunctionCall
    from pydis.plugins.tools import ToolDefinition


@unittest.skipUnless(AVAILABLE, 'requires terminal extra')
class TerminalTests(unittest.IsolatedAsyncioTestCase):
    def app(self, provider):
        class Setup:
            requirements = ('llm', 'tools')
            def __init__(self, ctx):
                ctx.llm.register('mock', provider)
                ctx.tools.register(ToolDefinition('echo', 'Echo', {'type': 'object'}, lambda args: 'tool result'))
        def factory():
            return (Harness().plugin(Sessions).plugin(Projection).plugin(SystemPrompt)
                    .plugin(Tools).plugin(ToolCalls).plugin(LlmRuntime).plugin(Loops).plugin(Setup))
        return Playground(factory, provider='mock', model='mock')

    async def test_submit_tool_continuation_and_quit(self):
        app = self.app(MockProvider([LlmResponse((FunctionCall('c1', 'echo', '{}'),)),
                                    LlmResponse((Message('assistant', 'Hello'),))]))
        async with app.run_test() as pilot:
            app.query_one('#prompt', Input).value = 'Hi'
            await pilot.press('enter')
            await app.workers.wait_for_complete()
            await pilot.pause()
            self.assertFalse(app.busy)
            self.assertEqual(app.query_one('#prompt', Input).value, '')
            self.assertEqual(app.session.events[-1].type, 'turn/end')
            self.assertEqual(len(app.query(Markdown)), 2)
            self.assertEqual(len(app.query_one('#transcript').children), 4)
            await pilot.press('ctrl+q')
        self.assertFalse(app.harness.ctx.fiber.active())

    async def test_cancel_and_exit_join_model(self):
        started, stopped = asyncio.Event(), asyncio.Event()
        class Provider:
            async def generate(self, request):
                started.set()
                try:
                    await asyncio.Event().wait()
                finally:
                    stopped.set()
        app = self.app(Provider())
        async with app.run_test() as pilot:
            app.query_one('#prompt', Input).value = 'Wait'
            await pilot.press('enter')
            await started.wait()
            await pilot.press('escape')
            await app.workers.wait_for_complete()
            self.assertTrue(stopped.is_set())
            self.assertFalse(app.busy)
            self.assertEqual(app.session.events[-1].data['status'], 'cancelled')
            stopped.clear()
            started.clear()
            app.query_one('#prompt', Input).value = 'Wait again'
            await pilot.press('enter')
            await started.wait()
            await pilot.press('ctrl+q')
        self.assertTrue(stopped.is_set())
        self.assertFalse(app.harness.ctx.fiber.active())

    async def test_failure_does_not_leave_ui_busy(self):
        app = self.app(MockProvider([ValueError('secret should not be rendered')]))
        async with app.run_test() as pilot:
            app.query_one('#prompt', Input).value = 'Hi'
            await pilot.press('enter')
            await app.workers.wait_for_complete()
            await pilot.pause()
            self.assertFalse(app.busy)
            self.assertIn('ValueError', str(app.query_one('#status', Static).render()))
            self.assertNotIn('secret', str(app.query_one('#status', Static).render()))

    async def test_partial_text_visible_then_replaced_without_duplicate(self):
        from pydis.plugins.llm import TextDelta
        started, release = asyncio.Event(), asyncio.Event()
        class Provider:
            async def generate(self, request):
                request.on_update(TextDelta('m', 0, 'Hello'))
                started.set()
                await release.wait()
                request.on_update(TextDelta('m', 0, ' world'))
                return LlmResponse((Message('assistant', 'Hello world'),))
        app = self.app(Provider())
        async with app.run_test() as pilot:
            app.query_one('#prompt', Input).value = 'Hi'
            await pilot.press('enter')
            await started.wait()
            await pilot.pause()
            self.assertEqual(len(app.previews), 1)
            preview = next(iter(app.previews.values()))
            self.assertEqual(preview.parts, {0: 'Hello'})
            self.assertEqual(len(app.query(Markdown)), 2)
            release.set()
            await app.workers.wait_for_complete()
            await pilot.pause()
            self.assertEqual(app.previews, {})
            self.assertEqual(len(app.query(Markdown)), 2)
            self.assertEqual(app.harness.ctx.projection.view(app.session).items[-1], Message('assistant', 'Hello world'))

    async def test_cancelled_preview_stays_marked_interrupted(self):
        from pydis.plugins.llm import TextDelta
        started = asyncio.Event()
        class Provider:
            async def generate(self, request):
                request.on_update(TextDelta('m', 0, 'Partial'))
                started.set()
                await asyncio.Event().wait()
        app = self.app(Provider())
        async with app.run_test() as pilot:
            app.query_one('#prompt', Input).value = 'Hi'
            await pilot.press('enter')
            await started.wait()
            await pilot.pause()
            preview = next(iter(app.previews.values()))
            await pilot.press('escape')
            await app.workers.wait_for_complete()
            await pilot.pause()
            self.assertEqual(app.previews, {})
            self.assertNotIn(preview.widget, app.query(Markdown))
            self.assertIn('Interrupted', list(app.query(Markdown))[-1]._markdown)
            self.assertEqual(len(app.query(Markdown)), 2)
            self.assertEqual(app.harness.ctx.projection.view(app.session).items, (Message('user', 'Hi'), Message('assistant', 'Partial')))
