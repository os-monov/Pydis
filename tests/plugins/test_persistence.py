"""Local JSONL round trips, fail-closed loading, and incremental durability."""
from tests.session_fixtures import append_item
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
import os
from unittest.mock import patch

from pydis.core import Fiber, ValidationError
from pydis.harness import Harness
from pydis.plugins import JsonlPersistence, Projection, Sessions
from pydis.plugins.persistence import PersistenceSettings
from pydis.plugins.sessions import Message


class PersistenceTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.directory = Path(self.temp.name).resolve() / 'sessions'
        self.harness = await self.build()
        self.service = self.harness.ctx.persistence

    async def build(self):
        harness = await (Harness().plugin(JsonlPersistence, {'directory': str(self.directory)})
                         .plugin(Projection).plugin(Sessions).build())
        self.addAsyncCleanup(harness.aclose)
        return harness

    async def test_save_restart_load_and_resume(self):
        session = self.harness.sessions.create('demo')
        append_item(session, Message('user', 'Hello 🌍\nnext line'))
        original = session.events
        path = await self.service.save(session)
        self.assertEqual(len(path.read_text().splitlines()), 2)
        await self.harness.aclose()
        restarted = await self.build()
        restored = await restarted.ctx.persistence.load('demo')
        self.assertEqual(restored.events, original)
        self.assertEqual(restarted.ctx.projection.view(restored).items[0].content, 'Hello 🌍\nnext line')
        self.assertEqual(restored.append('turn/start', {}).seq, 1)
        await restarted.ctx.persistence.save(restored)
        self.assertEqual(len(path.read_text().splitlines()), 3)

    async def test_empty_session_and_filename_containment(self):
        session = self.harness.sessions.create('../../outside/🦀')
        path = await self.service.save(session)
        self.assertEqual(path.parent, self.directory)
        self.assertEqual(len(path.stem), 64)
        session.remove()
        self.assertEqual((await self.service.load(session.id)).events, ())
        self.assertNotEqual(self.service.path('a/b'), self.service.path('a_b'))

    async def test_failed_publication_cleans_temporary_and_can_retry(self):
        session = self.harness.sessions.create('demo')
        with patch('pydis.plugins.persistence.file.os.link', side_effect=OSError('disk error')):
            with self.assertRaisesRegex(OSError, 'disk error'):
                await self.service.save(session)
        self.assertEqual(list(self.directory.iterdir()), [])
        self.assertTrue((await self.service.save(session)).exists())

    async def test_sync_failure_rolls_back_and_retry_does_not_duplicate(self):
        session = self.harness.sessions.create('demo')
        path = await self.service.save(session)
        previous = path.read_bytes()
        session.append('turn/start', {})
        sync = os.fsync
        attempts = 0
        def fail_once(fd):
            nonlocal attempts
            attempts += 1
            if attempts == 1:
                raise OSError('sync error')
            sync(fd)
        with patch('pydis.plugins.persistence.file.os.fsync', side_effect=fail_once):
            with self.assertRaises(OSError):
                await self.service.save(session)
        self.assertEqual(path.read_bytes(), previous)
        await self.service.flush(session)
        session.remove()
        self.assertEqual((await self.service.load('demo')).seq, 1)

    async def test_corrupt_or_truncated_files_do_not_publish_partial_sessions(self):
        session = self.harness.sessions.create('demo')
        session.append('turn/start', {})
        path = await self.service.save(session)
        good = path.read_text()
        header, event = good.splitlines()
        session.remove()
        seen = []
        self.harness.ctx.on('session/created', lambda session: seen.append(session))
        bad = [
            '', good + event + '\n',
            good.replace('"version":2', '"version":3'),
            good.replace('"version":2', '"version":true'),
            good.replace('"id":"demo"', '"id":"other"'),
            good.replace('"seq":0', '"seq":1'),
            good.replace('"seq":0', '"seq":0,"seq":0'),
            good.replace('"data":{}', '"data":{"x":1,"x":2}'),
            good.replace('"data":{}', '"data":NaN'),
            good + '\n',
        ]
        for content in bad:
            path.write_text(content)
            with self.subTest(content=content), self.assertRaises((TypeError, ValueError)):
                await self.service.load('demo')
            self.assertIsNone(self.harness.sessions.get('demo'))
            self.assertEqual(seen, [])
        path.write_text(good)
        self.assertEqual((await self.service.load('demo')).seq, 1)

    async def test_missing_file_and_duplicate_live_id(self):
        with self.assertRaises(FileNotFoundError):
            await self.service.load('missing')
        session = self.harness.sessions.create('demo')
        await self.service.save(session)
        with self.assertRaises(ValueError):
            await self.service.load('demo')
        self.assertIs(self.harness.sessions.get('demo'), session)

    async def test_load_is_caller_owned_and_does_not_emit_historical_appends(self):
        session = self.harness.sessions.create('demo')
        session.append('turn/start', {})
        await self.service.save(session)
        session.remove()
        caller = self.harness.ctx.extend(fiber=Fiber())
        caller.fiber.ctx = caller
        seen = []
        self.harness.ctx.on('session/event', lambda *args: seen.append(args))
        restored = await caller.persistence.load('demo')
        self.assertEqual(seen, [])
        await caller.fiber.aclose()
        self.assertIsNone(self.harness.sessions.get('demo'))
        self.assertEqual(restored.seq, 1)

    async def test_save_rejects_foreign_or_removed_session(self):
        other = await Harness().plugin(Sessions).build()
        self.addAsyncCleanup(other.aclose)
        session = other.sessions.create('foreign')
        with self.assertRaises(ValueError):
            await self.service.save(session)
        session = self.harness.sessions.create('removed')
        session.remove()
        with self.assertRaises(ValueError):
            await self.service.save(session)
        self.assertFalse(self.directory.exists())

    async def test_creation_veto_preserves_saved_file(self):
        session = self.harness.sessions.create('demo')
        path = await self.service.save(session)
        previous = path.read_bytes()
        session.remove()
        def reject(session):
            raise ValueError('reject')
        hook = self.harness.ctx.on('session/created', reject)
        with self.assertRaisesRegex(ValueError, 'reject'):
            await self.service.load('demo')
        self.assertEqual(path.read_bytes(), previous)
        self.assertIsNone(self.harness.sessions.get('demo'))
        hook.close()
        self.assertEqual((await self.service.load('demo')).seq, 0)

    async def test_settings_require_explicit_directory(self):
        for values in ({}, {'directory': ''}, {'directory': 1}, {'directory': '.', 'extra': 1}, {'directory': '.', 'compression': 'gzip'},
                       {'directory': '.', 'compression': True}):
            with self.subTest(values=values), self.assertRaises(ValidationError):
                PersistenceSettings.from_mapping(values)
        self.assertEqual(PersistenceSettings.from_mapping({'directory': self.directory}).directory,
                         self.directory.resolve())
