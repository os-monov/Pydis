"""Disk threads are owned, serialized and joined through cancellation/shutdown."""
import asyncio
from pathlib import Path
from tempfile import TemporaryDirectory
import threading
import unittest
from unittest.mock import patch

from pydis.harness import Harness
from pydis.plugins import JsonlPersistence, Sessions
from pydis.plugins.persistence.file import SessionFile
from pydis.plugins.persistence.writer import SessionWriter


class AsyncPersistenceTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.app = await (Harness().plugin(Sessions)
                          .plugin(JsonlPersistence, {'directory': self.temp.name, 'compression': 'zstd'}).build())
        self.addAsyncCleanup(self.app.aclose)
        self.ctx = self.app.ctx
        self.service = self.ctx.persistence

    async def test_initial_save_keeps_appends_during_io_and_serializes_flushes(self):
        session = self.ctx.sessions.create('save')
        started, release = asyncio.Event(), threading.Event()
        loop = asyncio.get_running_loop()
        original = SessionFile.persist
        threads = []
        active = peak = 0
        def persist(file, events):
            nonlocal active, peak
            active += 1
            peak = max(peak, active)
            threads.append(threading.get_ident())
            loop.call_soon_threadsafe(started.set)
            if not release.wait(5):
                raise TimeoutError('test did not release disk write')
            try:
                return original(file, events)
            finally:
                active -= 1
        with patch.object(SessionFile, 'persist', persist):
            save = asyncio.create_task(self.service.save(session))
            try:
                await asyncio.wait_for(started.wait(), 2)
                session.append('turn/start', {})
                flush = asyncio.create_task(self.service.flush(session))
                await asyncio.sleep(0)
                self.assertFalse(save.done())
                self.assertFalse(flush.done())
            finally:
                release.set()
            await asyncio.gather(save, flush)
        self.assertEqual(peak, 1)
        self.assertNotIn(threading.get_ident(), threads)
        session.remove()
        self.assertEqual((await self.service.load('save')).seq, 1)

    async def test_explicit_flush_wakes_batch_without_waiting_for_deadline(self):
        session = self.ctx.sessions.create('batch')
        path = await self.service.save(session)
        original = path.read_bytes()
        with patch.object(SessionWriter, 'delay', 60):
            session.append('turn/start', {})
            await asyncio.sleep(0)
            session.append('turn/end', {})
            self.assertEqual(path.read_bytes(), original)
            await asyncio.wait_for(self.service.flush(session), 2)
        session.remove()
        self.assertEqual((await self.service.load('batch')).seq, 2)

    async def test_disposal_wakes_background_batch_and_preserves_prefix(self):
        session = self.ctx.sessions.create('dispose-batch')
        await self.service.save(session)
        with patch.object(SessionWriter, 'delay', 60):
            session.append('turn/start', {})
            await asyncio.sleep(0)
            session.remove()
            restored = await asyncio.wait_for(self.service.load('dispose-batch'), 2)
        self.assertEqual(restored.seq, 1)

    async def test_cancelled_flush_and_shutdown_both_join_disk_work(self):
        session = self.ctx.sessions.create('cancel')
        await self.service.save(session)
        started, release = asyncio.Event(), threading.Event()
        loop = asyncio.get_running_loop()
        original = SessionFile.persist
        def persist(file, events):
            loop.call_soon_threadsafe(started.set)
            if not release.wait(5):
                raise TimeoutError('test did not release disk write')
            return original(file, events)
        with patch.object(SessionFile, 'persist', persist):
            session.append('turn/start', {})
            await asyncio.wait_for(started.wait(), 2)  # Live append schedules background I/O.
            flush = asyncio.create_task(self.service.flush(session))
            close = asyncio.create_task(self.service.close())
            try:
                await asyncio.sleep(0)
                flush.cancel()
                close.cancel()
                await asyncio.sleep(0)
                flush.cancel()  # Repeated cancellation must not abandon the thread.
                await asyncio.sleep(0)
                self.assertFalse(flush.done())
                self.assertFalse(close.done())
            finally:
                release.set()
            for task in (flush, close):
                with self.assertRaises(asyncio.CancelledError):
                    await task
        await self.service.close()  # Idempotent after cancelled waiter.
        restarted = await (Harness().plugin(Sessions)
                           .plugin(JsonlPersistence, {'directory': self.temp.name, 'compression': 'zstd'}).build())
        self.addAsyncCleanup(restarted.aclose)
        self.assertEqual((await restarted.ctx.persistence.load('cancel')).seq, 1)

    async def test_cancelled_load_joins_reader_without_publishing(self):
        session = self.ctx.sessions.create('load')
        await self.service.save(session)
        session.remove()
        # Join disposal before testing an independent load.
        await self.service.flush()
        started, release = asyncio.Event(), threading.Event()
        loop = asyncio.get_running_loop()
        original = SessionFile.read
        def read(file):
            loop.call_soon_threadsafe(started.set)
            if not release.wait(5):
                raise TimeoutError('test did not release read')
            return original(file)
        with patch.object(SessionFile, 'read', read):
            task = asyncio.create_task(self.service.load('load'))
            try:
                await asyncio.wait_for(started.wait(), 2)
                with self.assertRaises(ValueError):
                    await self.service.load('load')
                task.cancel()
                await asyncio.sleep(0)
                self.assertFalse(task.done())
            finally:
                release.set()
            with self.assertRaises(asyncio.CancelledError):
                await task
        self.assertIsNone(self.ctx.sessions.get('load'))
        self.assertEqual((await self.service.load('load')).seq, 0)

    async def test_shutdown_waits_for_load_and_prevents_late_publication(self):
        session = self.ctx.sessions.create('load')
        await self.service.save(session)
        session.remove()
        await self.service.flush()
        started, release = asyncio.Event(), threading.Event()
        loop = asyncio.get_running_loop()
        original = SessionFile.read
        def read(file):
            loop.call_soon_threadsafe(started.set)
            if not release.wait(5):
                raise TimeoutError('test did not release read')
            return original(file)
        with patch.object(SessionFile, 'read', read):
            task = asyncio.create_task(self.service.load('load'))
            await asyncio.wait_for(started.wait(), 2)
            closing = asyncio.create_task(self.service.close())
            try:
                await asyncio.sleep(0)
                self.assertFalse(closing.done())
            finally:
                release.set()
            with self.assertRaises(RuntimeError):
                await task
            await closing
        self.assertIsNone(self.ctx.sessions.get('load'))
