"""Validated updates, lifecycle notifications, and per-owner interception."""
import asyncio
import unittest

from pydis.core import Context, FiberStatus, ValidationError
from tests.plugins.test_plugin_settings import StorageSettings


class UpdateTests(unittest.IsolatedAsyncioTestCase):
    async def test_invalid_candidate_changes_nothing_and_valid_update_restarts(self):
        ctx, events = Context(), []

        class Plugin:
            Settings = StorageSettings
            def __init__(self, owner, settings):
                events.append(('start', settings.path))
                owner.effect(lambda: lambda: events.append(('stop', settings.path)))

        fiber = ctx.plugin(Plugin, {'path': 'old'})
        old = fiber.settings
        with self.assertRaises(ValidationError):
            await fiber.update({'path': ''})
        self.assertIs(fiber.settings, old)
        self.assertEqual(fiber.values, {'path': 'old'})
        self.assertEqual(events, [('start', 'old')])
        await fiber.update({'path': 'new'})
        self.assertEqual(events, [('start', 'old'), ('stop', 'old'), ('start', 'new')])
        self.assertIs(fiber.runtime, ctx.registry.get(Plugin))
        await ctx.fiber.aclose()

    async def test_update_handlers_are_local_and_can_keep_instance(self):
        ctx, events = Context(), []

        class Plugin:
            Settings = StorageSettings
            def __init__(self, owner, settings):
                events.append(('start', settings.path))
                owner.on('internal/update', lambda fiber, candidate, next: events.append(candidate.path))

        first = ctx.plugin(Plugin, {'path': 'first'})
        second = ctx.plugin(Plugin, {'path': 'second'})
        await first.update({'path': 'changed'})
        self.assertEqual(events, [('start', 'first'), ('start', 'second'), 'changed'])
        self.assertEqual(first.settings.path, 'changed')
        self.assertEqual(second.settings.path, 'second')
        await ctx.fiber.aclose()

    async def test_update_waterfall_prepend_global_and_async_next(self):
        ctx, events = Context(), []
        ctx.on('internal/update', lambda fiber, settings, next: (events.append('global'), next())[1], unfiltered=True)

        class Plugin:
            Settings = StorageSettings
            def __init__(self, owner, settings):
                events.append(settings.path)
                async def around(fiber, settings, next):
                    events.append('before')
                    await next()
                    events.append('after')
                owner.on('internal/update', around)
                owner.on('internal/update', lambda fiber, settings, next: (events.append('prepend'), next())[1], prepend=True)

        fiber = ctx.plugin(Plugin, {'path': 'old'})
        await fiber.update({'path': 'new'})
        self.assertEqual(events, ['old', 'prepend', 'before', 'global', 'new', 'after'])
        await ctx.fiber.aclose()

    async def test_pending_update_does_not_wait_for_missing_provider(self):
        ctx, events = Context(), []
        class Plugin:
            Settings = StorageSettings
            requirements = ['storage']
            def __init__(self, owner, settings):
                events.append(settings.path)
        fiber = ctx.plugin(Plugin, {'path': 'old'})
        await asyncio.wait_for(fiber.update({'path': 'new'}), 1)
        self.assertEqual(events, [])
        ctx.provide('storage', object())
        await fiber.ready()
        self.assertEqual(events, ['new'])
        await ctx.fiber.aclose()

    async def test_updates_serialize_and_wait_for_cleanup(self):
        ctx, events = Context(), []
        entered, finish = asyncio.Event(), asyncio.Event()
        class Plugin:
            Settings = StorageSettings
            def __init__(self, owner, settings):
                events.append(settings.path)
                async def cleanup():
                    if settings.path == 'old':
                        entered.set()
                        await finish.wait()
                owner.effect(lambda: cleanup)
        fiber = ctx.plugin(Plugin, {'path': 'old'})
        first = asyncio.create_task(fiber.update({'path': 'one'}))
        await entered.wait()
        second = asyncio.create_task(fiber.update({'path': 'two'}))
        await asyncio.sleep(0)
        self.assertEqual(events, ['old'])
        finish.set()
        await asyncio.gather(first, second)
        self.assertEqual(events, ['old', 'one', 'two'])
        await ctx.fiber.aclose()

    async def test_commit_and_config_hooks(self):
        ctx, commits = Context(), []
        class Plugin:
            Settings = StorageSettings
            def __init__(self, owner, settings):
                pass
        fiber = ctx.plugin(Plugin)
        ctx.on('internal/config', lambda target, next: StorageSettings(next().path.upper()))
        ctx.on('internal/commit', lambda target, raw: commits.append((target, raw)))
        await fiber.update({'path': 'new'})
        self.assertEqual(fiber.settings.path, 'NEW')
        self.assertEqual(commits, [(fiber, {'path': 'new'})])
        await fiber.update({'path': 'other'}, save=False)
        self.assertEqual(len(commits), 1)
        await ctx.fiber.aclose()

    async def test_observer_closing_plugin_during_commit_prevents_restart(self):
        ctx = Context()
        class Plugin:
            Settings = StorageSettings
            def __init__(self, owner, settings):
                pass
        fiber = ctx.plugin(Plugin)
        old = fiber.settings
        ctx.on('internal/commit', lambda target, raw: target.close())
        with self.assertRaisesRegex(RuntimeError, 'during commit'):
            await fiber.update({'path': 'new'})
        self.assertIs(fiber.settings, old)
        await ctx.fiber.aclose()

    async def test_closed_and_unconfigured_plugins_reject_updates(self):
        ctx = Context()
        class Plain:
            def __init__(self, owner):
                pass
        class Configured(Plain):
            Settings = StorageSettings
            def __init__(self, owner, settings):
                pass
        plain = ctx.plugin(Plain)
        with self.assertRaises(TypeError):
            await plain.update({})
        configured = ctx.plugin(Configured)
        await configured.aclose()
        with self.assertRaises(RuntimeError):
            await configured.update({})
        await ctx.fiber.aclose()


class LifecycleHookTests(unittest.IsolatedAsyncioTestCase):
    async def test_publication_has_parent_link_and_observer_can_close(self):
        ctx, events = Context(), []
        class Plugin:
            def __init__(self, owner):
                self.fail('must not construct')
        def observe(fiber):
            events.append(fiber.status)
            self.assertIsNotNone(fiber.link)
            fiber.close()
        ctx.on('internal/plugin', observe)
        fiber = ctx.plugin(Plugin)
        await fiber.aclose()
        self.assertEqual(events[0], FiberStatus.PENDING)
        self.assertEqual(len(events), 2)
        self.assertFalse(ctx.registry.has(Plugin))
        await ctx.fiber.aclose()

    async def test_status_payload_and_observer_failure_does_not_skip_siblings(self):
        ctx, seen = Context(), []
        class Plugin:
            def __init__(self, owner):
                pass
        fiber = ctx.plugin(Plugin)
        def broken(target, previous):
            raise ValueError('observer')
        ctx.on('internal/status', broken)
        ctx.on('internal/status', lambda target, previous: seen.append((target, previous, target.status)))
        with self.assertLogs('pydis.core.events', level='ERROR'):
            await fiber.aclose()
        self.assertEqual(seen[0], (fiber, FiberStatus.ACTIVE, FiberStatus.CLOSING))
        self.assertEqual(seen[-1][-1], FiberStatus.CLOSED)
        with self.assertLogs('pydis.core.events', level='ERROR'):
            await ctx.fiber.aclose()

    async def test_service_notifications_respect_isolation(self):
        ctx, seen = Context(), []
        other = ctx.isolate('storage')
        ctx.on('internal/service', lambda name, value: seen.append(('root', name, value)))
        other.on('internal/service', lambda name, value: seen.append(('other', name, value)))
        first = ctx.provide('storage', 'disk')
        second = other.provide('storage', 'memory')
        first.close()
        second.close()
        self.assertEqual(seen, [('root', 'storage', 'disk'), ('other', 'storage', 'memory'),
                                ('root', 'storage', None), ('other', 'storage', None)])
        await ctx.fiber.aclose()

    async def test_publication_failure_rolls_back_observer_resources(self):
        ctx, seen = Context(), []
        class Plugin:
            def __init__(self, owner):
                pass
        def observe(fiber):
            if fiber.status is FiberStatus.PENDING:
                fiber.effect(lambda: lambda: seen.append('cleanup'))
                raise ValueError('observer')
        ctx.on('internal/plugin', observe)
        with self.assertRaisesRegex(ValueError, 'observer'):
            ctx.plugin(Plugin)
        self.assertEqual(seen, ['cleanup'])
        self.assertFalse(ctx.registry.has(Plugin))
        await ctx.fiber.aclose()


class UpdateOwnershipTests(unittest.IsolatedAsyncioTestCase):
    async def test_cancelled_update_waiter_does_not_abandon_restart(self):
        ctx, seen = Context(), []
        entered, finish, restarted = asyncio.Event(), asyncio.Event(), asyncio.Event()
        class Plugin:
            Settings = StorageSettings
            def __init__(self, owner, settings):
                seen.append(settings.path)
                if settings.path == 'new':
                    restarted.set()
                async def cleanup():
                    if settings.path == 'old':
                        entered.set()
                        await finish.wait()
                owner.effect(lambda: cleanup)
        fiber = ctx.plugin(Plugin, {'path': 'old'})
        waiter = asyncio.create_task(fiber.update({'path': 'new'}))
        await entered.wait()
        waiter.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await waiter
        finish.set()
        await asyncio.wait_for(restarted.wait(), 1)
        await fiber.ready()
        self.assertEqual(seen, ['old', 'new'])
        await ctx.fiber.aclose()
        self.assertFalse(fiber.pending())

    async def test_permanent_close_during_update_does_not_resurrect_plugin(self):
        ctx, seen = Context(), []
        entered, finish = asyncio.Event(), asyncio.Event()
        class Plugin:
            Settings = StorageSettings
            def __init__(self, owner, settings):
                seen.append(settings.path)
                async def cleanup():
                    entered.set()
                    await finish.wait()
                owner.effect(lambda: cleanup)
        fiber = ctx.plugin(Plugin, {'path': 'old'})
        waiter = asyncio.create_task(fiber.update({'path': 'new'}))
        await entered.wait()
        with self.assertLogs('pydis.core.fiber', level='ERROR'):
            fiber.close()
            finish.set()
            with self.assertRaises(RuntimeError):
                await waiter
            await fiber.aclose()
        self.assertEqual(seen, ['old'])
        self.assertFalse(ctx.registry.has(Plugin))
        await ctx.fiber.aclose()

    async def test_failed_handler_keeps_effective_settings(self):
        ctx = Context()
        class Plugin:
            Settings = StorageSettings
            def __init__(self, owner, settings):
                async def update(fiber, candidate, next):
                    await asyncio.sleep(0)
                    raise ValueError('handler')
                owner.on('internal/update', update)
        fiber = ctx.plugin(Plugin, {'path': 'old'})
        with self.assertRaisesRegex(ValueError, 'handler'):
            await fiber.update({'path': 'new'})
        self.assertEqual(fiber.settings.path, 'old')
        self.assertEqual(fiber.values, {'path': 'new'})
        self.assertTrue(fiber.available())
        await ctx.fiber.aclose()

    async def test_update_source_traces(self):
        import json
        from pathlib import Path
        fixture = json.loads((Path(__file__).parents[1] / 'fixtures/fiber.json').read_text())
        expected = {case['name']: case['expected'] for case in fixture['cases']}
        for keep in [False, True]:
            ctx, out = Context(), []
            class Plugin:
                Settings = StorageSettings
                def __init__(self, owner, settings):
                    out.append('start:' + settings.path)
                    owner.effect(lambda: lambda: out.append('stop:' + settings.path))
                    def update(fiber, candidate, next):
                        out.append('update:' + candidate.path)
                        if not keep:
                            return next()
                    owner.on('internal/update', update)
            ctx.on('internal/commit', lambda fiber, raw: out.append('commit:' + raw['path']))
            first = ctx.plugin(Plugin, {'path': 'first'})
            second = ctx.plugin(Plugin, {'path': 'second'})
            await first.update({'path': 'changed'})
            out.append('effective:' + first.settings.path)
            await first.aclose()
            await second.aclose()
            self.assertEqual(out, expected['lifecycle-update-retain' if keep else 'lifecycle-update-restart'])
            await ctx.fiber.aclose()

        ctx, out = Context(), []
        class Plugin:
            def __init__(self, owner):
                out.append('construct')
        ctx.on('internal/plugin', lambda fiber: out.append('registered' if fiber.active() else 'removed'))
        fiber = ctx.plugin(Plugin)
        await fiber.aclose()
        self.assertEqual(out, expected['plugin-publication'])
        await ctx.fiber.aclose()

        ctx, out = Context(), []
        other = ctx.isolate('storage')
        ctx.on('internal/service', lambda name, value: out.append(['root', name, value]))
        other.on('internal/service', lambda name, value: out.append(['other', name, value]))
        first = ctx.provide('storage', 'disk')
        second = other.provide('storage', 'memory')
        first.close()
        second.close()
        self.assertEqual(out, expected['lifecycle-service-notifications'])
        await ctx.fiber.aclose()
