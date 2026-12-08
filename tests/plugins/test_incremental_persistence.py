"""Append-only bytes, compressed frames, failure recovery and teardown durability."""
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import zstandard

from pydis.harness import Harness
from pydis.plugins import JsonlPersistence, Sessions, LlmRuntime, Projection
from pydis.plugins.persistence.codec import JsonlCodec
from pydis.plugins.persistence.writer import SessionWriter
from pydis.plugins.sessions import Message, MessageEvent, ModelSelection


class IncrementalPersistenceTests(unittest.IsolatedAsyncioTestCase):
    compression = 'none'

    async def asyncSetUp(self):
        self.temp = TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.directory = Path(self.temp.name)
        self.app = await self.build()
        self.ctx = self.app.ctx
        self.service = self.ctx.persistence

    async def build(self):
        app = await (Harness().plugin(Sessions).plugin(LlmRuntime).plugin(Projection)
                     .plugin(JsonlPersistence, {'directory': self.directory, 'compression': self.compression}).build())
        self.addAsyncCleanup(app.aclose)
        return app

    async def test_only_suffix_is_written_and_empty_flush_is_noop(self):
        session = self.ctx.sessions.create('demo')
        session.append('turn/start', {})
        path = await self.service.save(session)
        before = path.read_bytes()
        inode = path.stat().st_ino
        session.append('turn/end', {})
        self.assertEqual(path.read_bytes(), before)  # Buffer, not per-event disk I/O.
        await self.service.flush(session)
        after = path.read_bytes()
        self.assertTrue(after.startswith(before))
        self.assertGreater(len(after), len(before))
        self.assertEqual(path.stat().st_ino, inode)
        await self.service.flush()
        self.assertEqual(path.read_bytes(), after)
        session.remove()
        self.assertEqual((await self.service.load('demo')).seq, 2)

    async def test_shutdown_flushes_and_restores_model_and_projection(self):
        session = self.ctx.sessions.create('demo', provider='mock', model='first')
        await self.service.save(session)
        self.ctx.llm.select(session, provider='other', model='second')
        session.append(MessageEvent(role='user', items=(Message('user', 'Hello\u2028world\n🦀'),)))
        expected = session.events
        await self.app.aclose()
        restarted = await self.build()
        restored = await restarted.ctx.persistence.load('demo')
        self.assertEqual(restored.events, expected)
        self.assertEqual(restored.model, ModelSelection('other', 'second'))
        self.assertEqual(restarted.ctx.projection.view(restored).items, (Message('user', 'Hello\u2028world\n🦀'),))
        restored.append('turn/start', {})
        await restarted.ctx.persistence.flush(restored)
        restored.remove()
        self.assertEqual((await restarted.ctx.persistence.load('demo')).seq, len(expected) + 1)

    async def test_remove_flushes_and_unsaved_sessions_stay_memory_only(self):
        session = self.ctx.sessions.create('tracked')
        path = await self.service.save(session)
        session.append('turn/start', {})
        session.remove()
        self.assertEqual((await self.service.load('tracked')).seq, 1)
        unsaved = self.ctx.sessions.create('unsaved')
        unsaved.append('turn/start', {})
        unsaved.remove()
        self.assertFalse(self.service.path('unsaved').exists())
        self.assertTrue(path.exists())

    async def test_existing_file_is_never_overwritten(self):
        session = self.ctx.sessions.create('demo')
        path = await self.service.save(session)
        session.remove()
        previous = path.read_bytes()
        # A new in-memory identity must not replace an existing log.
        other = self.ctx.sessions.create('demo')
        with self.assertRaises(FileExistsError):
            await self.service.save(other)
        self.assertEqual(path.read_bytes(), previous)
        # A refused initial save never attaches a writer to the conflicting ID.
        await self.service.close()

    async def test_failed_append_rolls_back_then_retries_exactly_once(self):
        session = self.ctx.sessions.create('demo')
        path = await self.service.save(session)
        before = path.read_bytes()
        session.append('turn/start', {})
        original = Path.open
        class BrokenWrite:
            def __init__(self, stream):
                self.stream = stream
            def __enter__(self):
                return self
            def __exit__(self, *args):
                self.stream.close()
            def __getattr__(self, name):
                return getattr(self.stream, name)
            def write(self, data):
                self.stream.write(data[:max(1, len(data) // 2)])
                raise OSError('partial write')
        def open_file(path_, *args, **kwargs):
            stream = original(path_, *args, **kwargs)
            return BrokenWrite(stream) if path_ == path and args == ('r+b',) else stream
        with patch.object(Path, 'open', open_file):
            with self.assertRaisesRegex(OSError, 'partial write'):
                await self.service.flush(session)
        self.assertEqual(path.read_bytes(), before)
        await self.service.flush(session)
        session.remove()
        self.assertEqual((await self.service.load('demo')).seq, 1)

    async def test_failed_rollback_poisoned_writer_refuses_retry(self):
        session = self.ctx.sessions.create('poisoned')
        writer = SessionWriter(session, self.service.path(session.id), JsonlCodec(self.compression))
        await writer.flush()
        event = session.append('turn/start', {})
        writer.append(event)
        with patch('pydis.plugins.persistence.file.os.fsync', side_effect=OSError('sync')):
            with self.assertRaises(ExceptionGroup):
                await writer.flush()
        with self.assertRaisesRegex(RuntimeError, 'reload'):
            await writer.flush()

    async def test_external_size_change_rejects_append(self):
        session = self.ctx.sessions.create('external')
        writer = SessionWriter(session, self.service.path(session.id), JsonlCodec(self.compression))
        await writer.flush()
        writer.append(session.append('turn/start', {}))
        with writer.path.open('ab') as stream:
            stream.write(b'changed')
        with self.assertRaisesRegex(RuntimeError, 'outside'):
            await writer.flush()

    async def test_truncation_never_publishes_or_modifies_partial_history(self):
        session = self.ctx.sessions.create('demo')
        await self.service.save(session)
        session.append('turn/start', {})
        await self.service.flush(session)
        path = self.service.path('demo')
        session.remove()
        good = path.read_bytes()
        for length in (0, 1):
            damaged = good[:length]
            path.write_bytes(damaged)
            with self.subTest(length=length), self.assertRaises(ValueError):
                await self.service.load('demo')
            self.assertIsNone(self.ctx.sessions.get('demo'))
            self.assertEqual(path.read_bytes(), damaged)
        path.write_bytes(good)
        self.assertEqual((await self.service.load('demo')).seq, 1)

    async def test_flush_requires_tracked_identity(self):
        with self.assertRaises(ValueError):
            await self.service.flush(self.ctx.sessions.create('unsaved'))
        await self.service.close()
        with self.assertRaises(RuntimeError):
            await self.service.flush()

    async def test_isolated_sessions_cannot_use_another_stores_writer(self):
        isolated = self.ctx.isolate('sessions')
        plugin = isolated.plugin(Sessions)
        await plugin.ready()
        session = isolated.sessions.create('isolated')
        with self.assertRaisesRegex(RuntimeError, 'isolated'):
            await isolated.persistence.save(session)
        with self.assertRaisesRegex(RuntimeError, 'isolated'):
            await isolated.persistence.load('isolated')
        self.assertFalse(self.service.path('isolated').exists())

    async def test_failed_disposal_flush_retains_pending_events_for_retry(self):
        session = self.ctx.sessions.create('retry')
        await self.service.save(session)
        session.append('turn/start', {})
        original = Path.open
        def refuse(path, *args, **kwargs):
            if args == ('r+b',):
                raise OSError('temporarily unavailable')
            return original(path, *args, **kwargs)
        with patch.object(Path, 'open', refuse), self.assertLogs(level='ERROR'):
            session.remove()
            with self.assertRaises(OSError):
                await self.service.flush(session)
        await self.service.flush(session)
        await self.service.close()
        restarted = await self.build()
        self.assertEqual((await restarted.ctx.persistence.load('retry')).seq, 1)

    async def test_cancelled_turn_is_flushed_on_shutdown(self):
        import asyncio
        from pydis.plugins import Loops, SystemPrompt, Tools, ToolCalls
        from pydis.plugins.llm import TextDelta
        for plugin in (SystemPrompt, Tools, ToolCalls, Loops):
            await self.ctx.plugin(plugin).ready()
        started = asyncio.Event()
        class Provider:
            async def generate(self, request):
                request.on_update(TextDelta('message', 0, 'partial'))
                started.set()
                await asyncio.Event().wait()
        self.ctx.llm.register('mock', Provider())
        session = self.ctx.sessions.create('cancelled', provider='mock', model='mock')
        await self.service.save(session)
        task = asyncio.create_task(session.run('hello'))
        await asyncio.wait_for(started.wait(), 1)
        await session.loop.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        expected = session.events
        await self.app.aclose()
        restarted = await self.build()
        restored = await restarted.ctx.persistence.load('cancelled')
        self.assertEqual(restored.events, expected)
        assistant = next(event for event in restored.events if event.type == 'assistant/message')
        self.assertTrue(assistant.to_dict()['data']['interrupted'])
        self.assertEqual(restored.events[-1].data['status'], 'cancelled')


class ZstandardPersistenceTests(IncrementalPersistenceTests):
    compression = 'zstd'

    async def test_checksum_and_concatenated_frames(self):
        session = self.ctx.sessions.create('frames')
        path = await self.service.save(session)
        first = path.read_bytes()
        self.assertTrue(zstandard.get_frame_parameters(first).has_checksum)
        for i in range(3):
            session.append('turn/start', {'turn': i})
            await self.service.flush(session)
        data = path.read_bytes()
        frames = []
        while data:
            self.assertTrue(zstandard.get_frame_parameters(data).has_checksum)
            decoder = zstandard.ZstdDecompressor().decompressobj()
            frames.append(decoder.decompress(data))
            self.assertTrue(decoder.eof)
            data = decoder.unused_data
        self.assertEqual(len(frames), 4)
        session.remove()
        corrupt = bytearray(path.read_bytes())
        corrupt[-1] ^= 1
        path.write_bytes(corrupt)
        with self.assertRaisesRegex(ValueError, 'corrupt'):
            await self.service.load('frames')

    async def test_decode_pinned_source_frames_and_continue_log(self):
        import base64
        import json
        fixture = json.loads((Path(__file__).parents[1] / 'fixtures/persistence-zstd.json').read_text())
        path = self.service.path('oracle')
        path.write_bytes(b''.join(base64.b64decode(frame) for frame in fixture['frames']))
        original = path.read_bytes()
        session = await self.service.load('oracle')
        self.assertEqual(session.seq, 2)
        self.assertEqual(session.events[0].data['text'], 'Hello 🦀\n世界')
        session.append('turn/start', {'turn': 2})
        await self.service.flush(session)
        self.assertTrue(path.read_bytes().startswith(original))
        session.remove()
        self.assertEqual((await self.service.load('oracle')).seq, 3)
