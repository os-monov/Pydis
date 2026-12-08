"""Consistent, passive session snapshots independent of cache lifetime."""
import asyncio
from dataclasses import FrozenInstanceError
import tempfile
import unittest
from unittest.mock import patch

from pydis.core import Fiber
from pydis.harness import Harness
from pydis.plugins import Sessions, Projection, JsonlPersistence, SessionSnapshots
from pydis.plugins.message_queue.events import QueueAppendEvent
from pydis.plugins.sessions import Message, MessageEvent


class SessionSnapshotTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.app = await (Harness().plugin(Sessions).plugin(Projection)
                          .plugin(JsonlPersistence, {'directory': directory.name, 'compression': 'zstd'})
                          .plugin(SessionSnapshots).build())
        self.addAsyncCleanup(self.app.aclose)
        self.ctx = self.app.ctx

    async def save(self, id, events=()):
        session = self.app.sessions.create(id, events=events, metadata={'labels': ['saved']})
        await self.ctx.persistence.save(session)
        await session.aclose()
        await asyncio.sleep(0)
        return session

    def message(self, text):
        return MessageEvent(role='user', items=(Message('user', text),))

    async def test_live_snapshot_has_consistent_immutable_events_metadata_and_views(self):
        session = self.app.sessions.create('live', metadata={'labels': ['one']})
        empty = await self.app.sessions.snapshots.get('live')
        self.assertEqual(empty.cursor, -1)
        self.assertTrue(empty.views['session_list_metadata']['blank'])
        first = session.append(self.message('hello'))
        before = await self.app.sessions.snapshots.get('live')
        session.append('turn/start', {'turn': 1})
        session.append(self.message('later'))
        after = await self.app.sessions.snapshots.get('live')
        self.assertEqual(before.events, (first,))
        self.assertEqual(before.cursor, first.seq)
        self.assertEqual(before.source, 'live')
        self.assertTrue(before.views['session_list_metadata']['blank'])
        self.assertFalse(after.views['session_list_metadata']['blank'])
        self.assertEqual(before.views['session_list_metadata']['lastPromptAt'], first.time)
        self.assertEqual(after.cursor, len(after.events) - 1)
        with self.assertRaises(TypeError):
            before.views['session_list_metadata']['blank'] = False
        with self.assertRaises(TypeError):
            before.metadata['labels'] = ()
        with self.assertRaises(FrozenInstanceError):
            before.cursor = 99
        # Conversation has no JSON exporter; it remains accessible through view().
        self.assertNotIn('conversation', before.views)

    async def test_cold_cache_rechecks_file_revision_and_prefers_live_session(self):
        await self.save('stored', [self.message('first')])
        first = await self.app.sessions.snapshots.get('stored')
        self.assertEqual(first.source, 'stored')
        with patch.object(JsonlPersistence, 'load', side_effect=AssertionError('cache miss')):
            repeated = await self.app.sessions.snapshots.get('stored')
        self.assertEqual(repeated.events, first.events)
        live = await self.ctx.persistence.load('stored')
        live.append(self.message('second'))
        snapshot = await self.app.sessions.snapshots.get('stored')
        self.assertEqual(snapshot.source, 'live')
        self.assertEqual(len(snapshot.events), 2)
        await self.ctx.persistence.flush(live)
        await live.aclose()
        updated = await self.app.sessions.snapshots.get('stored')
        self.assertEqual(updated.source, 'stored')
        self.assertEqual(len(updated.events), 2)
        self.assertEqual(len(first.events), 1)
        self.assertIsNone(self.app.sessions.get('stored'))

    async def test_cache_eviction_and_shutdown_do_not_invalidate_returned_snapshots(self):
        snapshots = []
        for index in range(7):
            await self.save(str(index), [self.message(str(index))])
            snapshots.append(await self.app.sessions.snapshots.get(str(index)))
        service = self.app.sessions.snapshots
        self.assertEqual(len(service._cache), 5)
        self.assertNotIn('0', service._cache)
        with patch.object(JsonlPersistence, 'load', side_effect=AssertionError('evicted')):
            with self.assertRaisesRegex(AssertionError, 'evicted'):
                await service.get('0')
        await self.app.aclose()
        self.assertEqual(snapshots[0].events[0].items[0].content, '0')
        with self.assertRaises(RuntimeError):
            await service.get('1')

    async def test_cold_read_does_not_repair_publish_or_execute_pending_work(self):
        await self.save('pending', [QueueAppendEvent('later', id='q1')])
        path = self.ctx.persistence.path('pending')
        path.write_bytes(path.read_bytes() + b'\x28\xb5')
        original = path.read_bytes()
        created = []
        self.ctx.on('session/created', created.append)
        snapshot = await self.app.sessions.snapshots.get('pending')
        self.assertEqual(snapshot.events[0].id, 'q1')
        self.assertEqual(path.read_bytes(), original)
        self.assertEqual(created, [])
        self.assertEqual(self.app.sessions.list(), ())
        self.assertFalse(self.ctx.persistence._writers)

    async def test_missing_corrupt_and_unfinished_cold_sessions_raise_without_caching(self):
        with self.assertRaises(FileNotFoundError):
            await self.app.sessions.snapshots.get('missing')
        await self.save('broken')
        self.ctx.persistence.path('broken').write_bytes(b'not zstd')
        with self.assertRaises(ValueError):
            await self.app.sessions.snapshots.get('broken')
        session = self.app.sessions.create('unfinished')
        session.append('turn/start', {'turn': 1})
        await self.ctx.persistence.save(session)
        await session.aclose()
        with self.assertRaisesRegex(ValueError, 'unfinished'):
            await self.app.sessions.snapshots.get('unfinished')
        self.assertFalse(self.app.sessions.snapshots._cache)

    async def test_missing_plugin_and_isolated_scope_raise_clearly(self):
        app = await Harness().plugin(Sessions).build()
        self.addAsyncCleanup(app.aclose)
        with self.assertRaisesRegex(RuntimeError, 'install SessionSnapshots'):
            app.sessions.snapshots
        isolated = self.ctx.isolate('sessions')
        child = isolated.plugin(Sessions)
        await child.ready()
        self.addAsyncCleanup(child.aclose)
        with self.assertRaisesRegex(RuntimeError, 'sessions scope'):
            isolated.sessions.snapshots

    async def test_nested_accessor_preserves_caller_context(self):
        owner = Fiber()
        self.addAsyncCleanup(owner.aclose)
        caller = self.ctx.extend(fiber=owner)
        snapshots = caller.sessions.snapshots
        self.assertIs(snapshots.ctx, caller)
        owner.close()
        with self.assertRaises(RuntimeError):
            await snapshots.get('anything')

    async def test_live_session_appearing_during_disk_read_wins(self):
        await self.save('race')
        original = JsonlPersistence.load
        published = None

        async def load(persistence, id, *, publish=True):
            nonlocal published
            result = await original(persistence, id, publish=publish)
            if not publish:
                published = self.app.sessions.create(id)
                published.append(self.message('live'))
            return result

        with patch.object(JsonlPersistence, 'load', load):
            result = await self.app.sessions.snapshots.get('race')
        self.assertEqual(result.source, 'live')
        self.assertEqual(result.events[0].items[0].content, 'live')

    async def test_projection_export_is_opt_in_and_rejects_mutating_exporter(self):
        session = self.app.sessions.create('projection')

        class Count:
            def __init__(self, source: str):
                self.count = 0
            def apply(self, event):
                self.count += 1

        self.ctx.projection.register('count', Count, snapshot=lambda view: {'count': view.count})
        session.append(self.message('first'))
        first = await self.app.sessions.snapshots.get('projection')
        session.append(self.message('second'))
        self.assertEqual(first.views['count']['count'], 1)
        self.assertEqual((await self.app.sessions.snapshots.get('projection')).views['count']['count'], 2)
        self.assertEqual((await self.app.sessions.snapshots.get('projection', projections=False)).views, {})

        def mutate(view):
            session.append(self.message('unexpected'))
            return {'count': view.count}

        self.ctx.projection.register('bad', Count, snapshot=mutate)
        with self.assertRaisesRegex(RuntimeError, 'changed during'):
            await self.app.sessions.snapshots.get('projection')
