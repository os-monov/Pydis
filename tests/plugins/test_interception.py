"""Registration interception and dispatch observation."""
import json
from pathlib import Path
import unittest
from pydis.core import Context, EventOptions, Fiber


class InterceptionTests(unittest.IsolatedAsyncioTestCase):
    def test_observers_are_unfiltered_and_run_even_with_no_matching_listeners(self):
        ctx = Context()
        seen = []
        predicate = lambda owner: False
        def observe(mode, name, args, filter):
            seen.append((mode, name, args[:], filter))
        ctx.on('internal/dispatch', observe)
        ctx.on('event', lambda: self.fail('filtered out'))
        ctx.emit('event', filter=predicate)
        ctx.emit('missing')
        self.assertEqual(seen, [('emit', 'event', [], predicate), ('emit', 'missing', [], None)])
        ctx.emit('internal/custom')
        self.assertEqual(len(seen), 2)

    def test_observer_failure_stops_selection_and_delivery(self):
        ctx = Context()
        error = ValueError('observer')
        def fail(*args):
            raise error
        ctx.on('internal/dispatch', fail)
        ctx.on('event', lambda: self.fail('listener ran'))
        with self.assertRaises(ValueError) as caught:
            ctx.emit('event', filter=lambda owner: self.fail('filter ran'))
        self.assertIs(caught.exception, error)

    def test_interceptor_errors_and_invalid_returns_leave_no_registration(self):
        for result in [True, 0, '', object()]:
            with self.subTest(result=result):
                ctx = Context()
                handle = ctx.on('internal/listener', lambda *args: result)
                with self.assertRaises(TypeError):
                    ctx.on('event', lambda: None)
                self.assertEqual(ctx.fiber.get_effects(), [handle.metadata])
        ctx = Context()
        def fail(*args):
            raise ValueError('registration blocked')
        handle = ctx.on('internal/listener', fail)
        with self.assertRaisesRegex(ValueError, 'blocked'):
            ctx.on('event', lambda: None)
        self.assertEqual(ctx.fiber.get_effects(), [handle.metadata])

    def test_interceptor_receives_wrapped_once_callback_and_mutable_options(self):
        ctx = Context()
        seen = []
        def intercept(owner, name, callback, options):
            self.assertIs(owner, ctx)
            self.assertIsInstance(options, EventOptions)
            options.unfiltered = True
            return False
        ctx.on('internal/listener', intercept)
        ctx.once('event', lambda: seen.append('once'))
        ctx.emit('event', filter=lambda owner: False)
        ctx.emit('event', filter=lambda owner: False)
        self.assertEqual(seen, ['once'])

    def test_bail_short_circuit_determines_which_interceptors_run(self):
        ctx = Context()
        seen = []
        def skip(owner, name, callback, options):
            if name == 'event':
                seen.append('skip')
            return None
        def replace(owner, name, callback, options):
            if name == 'event':
                seen.append('replace')
                return owner.effect(lambda: None)
        def later(owner, name, callback, options):
            if name == 'event':
                self.fail('interception should have stopped')
        for interceptor in [skip, replace, later]:
            ctx.on('internal/listener', interceptor)
        handle = ctx.on('event', lambda: self.fail('default registration happened'))
        ctx.emit('event')
        handle.close()
        self.assertEqual(seen, ['skip', 'replace'])

    async def test_closed_owner_is_checked_before_interceptors(self):
        ctx = Context()
        child = ctx.extend(fiber=Fiber())
        ctx.on('internal/listener', lambda *args: self.fail('inactive registration reached hook'))
        await child.fiber.aclose()
        with self.assertRaises(RuntimeError):
            child.on('event', lambda: None)
        await ctx.fiber.aclose()

    async def test_intercepted_effect_remains_owned_when_handle_is_dropped(self):
        ctx = Context()
        child = ctx.extend(fiber=Fiber())
        released = []
        def intercept(owner, name, callback, options):
            if name == 'special':
                return owner.effect(lambda: lambda: released.append('closed'))
        ctx.on('internal/listener', intercept)
        child.on('special', lambda: self.fail('not registered'))
        await child.fiber.aclose()
        self.assertEqual(released, ['closed'])
        await ctx.fiber.aclose()

    async def test_observer_errors_in_parallel_are_not_listener_error_groups(self):
        ctx = Context()
        def fail(*args):
            raise ValueError('observer')
        ctx.on('internal/dispatch', fail)
        with self.assertRaises(ValueError):
            await ctx.parallel('event')
        await ctx.fiber.aclose()

    async def test_all_modes_report_dispatch_and_waterfall_observer_can_replace_final(self):
        ctx = Context()
        seen = []
        def observe(mode, name, args, filter):
            seen.append(mode)
            if mode == 'waterfall':
                args[-1] = lambda: 'replacement'
        ctx.on('internal/dispatch', observe)
        ctx.emit('empty')
        ctx.bail('empty')
        await ctx.serial('empty')
        await ctx.parallel('empty')
        self.assertEqual(ctx.waterfall('empty', lambda: 'original'), 'replacement')
        self.assertEqual(seen, ['emit', 'bail', 'serial', 'parallel', 'waterfall'])
        await ctx.fiber.aclose()

    async def test_recorded_source_traces(self):
        fixture = json.loads((Path(__file__).parents[1] / "fixtures/fiber.json").read_text())
        expected = {c["name"]: c["expected"] for c in fixture["cases"]}
        ctx = Context()
        out = []
        added = False
        def observe(mode, name, args, filter):
            nonlocal added
            out.append('observe:' + mode + ':' + name)
            args[0] += '-changed'
            if not added:
                added = True
                ctx.on('sample', lambda value: out.append('late:' + value))
        ctx.on('internal/dispatch', observe)
        ctx.on('sample', lambda value: out.append('first:' + value))
        ctx.emit('sample', 'value')
        ctx.on('internal/custom', lambda: out.append('internal'))
        ctx.emit('internal/custom')
        self.assertEqual(out, expected['interception-observer'])
        await ctx.fiber.aclose()

        ctx = Context()
        out = []
        captured = None
        def intercept(owner, name, callback, options):
            nonlocal captured
            if name == 'special':
                out.append(owner.fiber is ctx.fiber)
                captured = callback
                return owner.effect(lambda: lambda: out.append('released'))
            if name == 'ordinary':
                options.prepend = True
        ctx.on('internal/listener', intercept)
        ctx.on('ordinary', lambda: out.append('one'))
        ctx.on('ordinary', lambda: out.append('two'))
        ctx.emit('ordinary')
        special = ctx.once('special', lambda value: out.append(value))
        ctx.emit('special', 'not-registered')
        captured('manual')
        special.close()
        self.assertEqual(out, expected['interception-listener'])
        await ctx.fiber.aclose()


    async def test_async_internal_callbacks_are_rejected(self):
        async def callback(*args):
            return None
        ctx = Context()
        observer = ctx.on('internal/dispatch', callback)
        with self.assertRaises(TypeError):
            ctx.emit('event')
        observer.close()
        ctx.on('internal/listener', callback)
        with self.assertRaises(TypeError):
            ctx.on('event', lambda: None)
        await ctx.fiber.aclose()

    async def test_internal_hooks_are_owned_by_registration_fiber(self):
        ctx = Context()
        child = ctx.extend(fiber=Fiber())
        seen = []
        child.on('internal/dispatch', lambda *args: seen.append('dispatch'))
        child.on('internal/listener', lambda *args: seen.append('registration'))
        ctx.on('event', lambda: None)
        ctx.emit('event')
        self.assertEqual(seen, ['registration', 'dispatch'])
        await child.fiber.aclose()
        ctx.on('other', lambda: None)
        ctx.emit('other')
        self.assertEqual(seen, ['registration', 'dispatch'])
        await ctx.fiber.aclose()

    async def test_fiber_active_inspection_and_enforcement(self):
        fiber = Fiber()
        self.assertTrue(fiber.active())
        self.assertTrue(fiber.active(raise_=True))
        def cleanup():
            self.assertFalse(fiber.active())
            with self.assertRaisesRegex(RuntimeError, "inactive context"):
                fiber.active(raise_=True)
        fiber.effect(lambda: cleanup)
        await fiber.aclose()
        self.assertFalse(fiber.active())
        with self.assertRaisesRegex(RuntimeError, "inactive context"):
            fiber.active(raise_=True)
