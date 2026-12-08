"""Local disk-backed plugin composition across lifecycle boundaries."""
import asyncio
import json
from collections.abc import Callable
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from pydis.core import Context, Effect, Service, FiberStatus, ValidationError
from tests.plugins.test_plugin_settings import StorageSettings


class Storage(Service):
    provide = 'storage'
    Settings = StorageSettings

    def __init__(self, ctx: Context, settings: StorageSettings) -> None:
        self.path = Path(settings.path)
        self.path.mkdir(parents=True, exist_ok=True)
        super().__init__(ctx)

    def write(self, name: str, text: str) -> None:
        (self.path / name).write_text(text)

    def read(self, name: str) -> str:
        return (self.path / name).read_text()

    def watch(self, callback: Callable[[str, str], None]) -> Effect:
        return self.ctx.on('write', callback)


class CoreIntegrationTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.before = asyncio.all_tasks()
        self.directory = TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.ctx = Context()
        self.addAsyncCleanup(self.ctx.fiber.aclose)

    async def assert_shutdown(self):
        await asyncio.wait_for(self.ctx.fiber.aclose(), 1)
        self.assertEqual(self.ctx.registry.size, 0)
        self.assertIsNone(self.ctx.get('storage'))
        self.assertFalse(self.ctx.fiber.pending())
        await asyncio.sleep(0)
        self.assertFalse(asyncio.all_tasks() - self.before - {asyncio.current_task()})

    async def test_settings_replace_disk_provider_and_reactivate_nested_consumer(self):
        ctx, seen = self.ctx, []
        old, new = (str(Path(self.directory.name) / name) for name in ('old', 'new'))

        class Writer:
            requirements = ('storage',)

            def __init__(self, owner):
                path = owner.storage.path.name
                seen.append(('start', path))
                owner.storage.watch(lambda name, text: owner.storage.write(name, text))
                owner.effect(lambda: lambda: seen.append(('stop', owner.storage.path.name)))

        class Feature:
            def __init__(self, owner):
                self.writer = owner.plugin(Writer)
                writers.append(self.writer)

        writers = []
        feature = ctx.plugin(Feature)
        writer = writers[0]
        self.assertEqual(writer.missing(), ('storage',))
        provider = ctx.plugin(Storage, {'path': old})
        await asyncio.wait_for(writer.ready(), 1)
        ctx.emit('write', 'message.txt', 'first')
        self.assertEqual(ctx.storage.read('message.txt'), 'first')
        with self.assertRaises(ValidationError):
            await provider.update({'path': ''})
        self.assertEqual(seen, [('start', 'old')])
        await asyncio.wait_for(provider.update({'path': new}), 1)
        await asyncio.wait_for(writer.ready(), 1)
        ctx.emit('write', 'message.txt', 'second')
        self.assertEqual(Path(old, 'message.txt').read_text(), 'first')
        self.assertEqual(Path(new, 'message.txt').read_text(), 'second')
        self.assertEqual(seen, [('start', 'old'), ('stop', 'old'), ('start', 'new')])
        await feature.aclose()
        ctx.emit('write', 'message.txt', 'ignored')
        self.assertEqual(ctx.storage.read('message.txt'), 'second')
        fixture = Path(__file__).parents[1] / 'fixtures' / 'fiber.json'
        expected = next(case['expected'] for case in json.loads(fixture.read_text())['cases']
                        if case['name'] == 'integration-nested-provider-update')
        self.assertEqual([list(event) for event in seen], expected)
        await self.assert_shutdown()

    async def test_isolated_provider_delete_and_restore_does_not_restart_other_scope(self):
        ctx, seen = self.ctx, []
        other = ctx.isolate('storage')

        class Consumer:
            requirements = ('storage',)
            def __init__(self, owner):
                seen.append(owner.storage.path.name)
                owner.storage.watch(lambda name, text: owner.storage.write(name, text))

        first = ctx.plugin(Storage, {'path': self.directory.name + '/first'})
        second = other.plugin(Storage, {'path': self.directory.name + '/second'})
        a, b = ctx.plugin(Consumer), other.plugin(Consumer)
        await asyncio.gather(a.ready(), b.ready())
        await first.aclose()
        self.assertTrue(b.available())
        self.assertFalse(a.available())
        ctx.plugin(Storage, {'path': self.directory.name + '/third'})
        await asyncio.wait_for(a.ready(), 1)
        self.assertEqual(seen, ['first', 'second', 'third'])
        # Registry removal addresses all registrations of this class, across scopes.
        ctx.registry.delete(Storage)
        await second.aclose()
        await self.assert_shutdown()
        self.assertIsNone(other.get('storage'))

    async def test_failed_async_service_startup_rolls_back_nested_plugins_and_listeners(self):
        ctx, seen = self.ctx, []
        failed = ValueError('disk unavailable')

        class Child:
            def __init__(self, owner):
                owner.on('probe', lambda: seen.append('listener'))
                owner.effect(lambda: lambda: seen.append('child closed'))

        class Broken(Storage):
            async def initialize(self):
                self.ctx.plugin(Child)
                await asyncio.sleep(0)
                raise failed

        fiber = ctx.plugin(Broken, {'path': self.directory.name})
        with self.assertLogs('pydis.core.fiber', level='ERROR'):
            with self.assertRaises(ValueError) as result:
                await asyncio.wait_for(fiber.ready(), 1)
        self.assertIs(result.exception, failed)
        ctx.emit('probe')
        self.assertEqual(seen, ['child closed'])
        self.assertEqual(fiber.status, FiberStatus.CLOSED)
        await self.assert_shutdown()

    async def test_shutdown_joins_startup_after_readiness_waiter_is_cancelled(self):
        ctx, seen = self.ctx, []
        entered, release = asyncio.Event(), asyncio.Event()
        self.addAsyncCleanup(release.set)

        class Slow(Storage):
            async def initialize(self):
                entered.set()
                await release.wait()
                return lambda: seen.append('startup resource closed')

        fiber = ctx.plugin(Slow, {'path': self.directory.name})
        await entered.wait()
        waiter = asyncio.create_task(fiber.ready())
        waiter.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await waiter
        shutdown = asyncio.create_task(ctx.fiber.aclose())
        await asyncio.sleep(0)
        self.assertFalse(shutdown.done())
        release.set()
        await asyncio.wait_for(shutdown, 1)
        self.assertEqual(seen, ['startup resource closed'])
        await self.assert_shutdown()

    async def test_shutdown_during_provider_update_joins_consumer_cleanup(self):
        ctx, seen = self.ctx, []
        entered, release = asyncio.Event(), asyncio.Event()
        self.addAsyncCleanup(release.set)

        class Consumer:
            requirements = ('storage',)

            def __init__(self, owner):
                seen.append(('start', owner.storage.path.name))

                async def cleanup():
                    entered.set()
                    await release.wait()
                    seen.append(('stop', owner.storage.path.name))

                owner.effect(lambda: cleanup)

        provider = ctx.plugin(Storage, {'path': self.directory.name + '/old'})
        consumer = ctx.plugin(Consumer)
        await consumer.ready()
        update = asyncio.create_task(provider.update({'path': self.directory.name + '/new'}))
        await asyncio.wait_for(entered.wait(), 1)
        shutdown = asyncio.create_task(ctx.fiber.aclose())
        await asyncio.sleep(0)
        self.assertFalse(shutdown.done())
        release.set()
        with self.assertRaisesRegex(RuntimeError, 'closed during restart'):
            await asyncio.wait_for(update, 1)
        await asyncio.wait_for(shutdown, 1)
        self.assertEqual(seen, [('start', 'old'), ('stop', 'old')])
        self.assertFalse(Path(self.directory.name, 'new').exists())
        await self.assert_shutdown()

    async def test_async_provider_is_not_usable_until_ready_and_cleanup_errors_do_not_strand_consumers(self):
        ctx, seen = self.ctx, []
        entered, release = asyncio.Event(), asyncio.Event()
        self.addAsyncCleanup(release.set)

        class Slow(Storage):
            async def initialize(self):
                entered.set()
                await release.wait()
                self.write('ready.txt', 'ready')

        class Consumer:
            requirements = ('storage',)
            def __init__(self, owner):
                seen.append(owner.storage.read('ready.txt'))
                owner.effect(lambda: lambda: seen.append('sibling closed'))
                def fail():
                    raise ValueError('consumer cleanup failed')
                owner.effect(lambda: fail)

        provider = ctx.plugin(Slow, {'path': self.directory.name})
        consumer = ctx.plugin(Consumer)
        await entered.wait()
        self.assertFalse(consumer.available())
        self.assertEqual(consumer.missing(), ('storage',))
        self.assertEqual(seen, [])
        release.set()
        await asyncio.wait_for(consumer.ready(), 1)
        with self.assertLogs('pydis.core.fiber', level='ERROR') as logs:
            await asyncio.wait_for(provider.aclose(), 1)
        self.assertTrue(any('consumer cleanup failed' in line for line in logs.output))
        self.assertEqual(seen, ['ready', 'sibling closed'])
        self.assertFalse(consumer.available())
        await self.assert_shutdown()
