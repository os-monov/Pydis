"""Recover incomplete tails without accepting complete corruption or invalid events."""
import base64
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from pydis.harness import Harness
from pydis.plugins import JsonlPersistence, Sessions
from pydis.plugins.persistence.codec import DecodedLog, JsonlCodec, SessionHeader
from pydis.plugins.sessions import Message, MessageEvent, SessionEvent


class RecoveryTests(unittest.IsolatedAsyncioTestCase):
    compression = 'none'

    async def asyncSetUp(self):
        self.temp = TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.app = await (Harness().plugin(Sessions)
                          .plugin(JsonlPersistence, {'directory': self.temp.name,
                                                   'compression': self.compression}).build())
        self.addAsyncCleanup(self.app.aclose)
        self.service = self.app.ctx.persistence
        self.codec = JsonlCodec(self.compression)
        self.header = {'format': 'pydis.session', 'version': 2, 'id': 'recovery'}
        self.first = {'type': 'turn/start', 'seq': 0, 'time': 1, 'data': {}}
        self.second = {'type': 'turn/end', 'seq': 1, 'time': 2, 'data': {}}
        self.path = self.service.path('recovery')
        self.prefix = self.codec.encode([self.header]) + self.codec.encode([self.first])

    async def test_torn_tail_repair_continues_without_duplicate_events(self):
        tail = self.codec.encode([self.second])
        self.path.write_bytes(self.prefix + tail[:-1])
        restored = await self.service.load('recovery')
        # A missing checksum byte still permits recovery of complete decoded JSONL.
        expected = 2 if self.compression == 'zstd' else 1
        self.assertEqual(restored.seq, expected)
        repaired = self.path.read_bytes()
        self.assertTrue(repaired.startswith(self.prefix))
        self.assertIsNone(self.codec.recover(repaired).truncate)
        self.assertEqual(len(self.codec.decode(repaired).events), expected)
        restored.append('turn/start', {})
        await self.service.flush(restored)
        restored.remove()
        self.assertEqual((await self.service.load('recovery')).seq, expected + 1)

    async def test_complete_invalid_record_rejects_even_with_torn_tail(self):
        wrong = dict(self.second, seq=9)
        data = self.prefix + self.codec.encode([wrong]) + b'x'
        self.path.write_bytes(data)
        with self.assertRaises(ValueError):
            await self.service.load('recovery')
        self.assertEqual(self.path.read_bytes(), data)
        self.assertIsNone(self.app.sessions.get('recovery'))

    async def test_failed_repair_leaves_original_and_is_retryable(self):
        original = self.prefix + self.codec.encode([self.second])[:-1]
        self.path.write_bytes(original)
        with patch('pydis.plugins.persistence.file.os.fsync', side_effect=OSError('sync error')):
            with self.assertRaises(OSError):
                await self.service.load('recovery')
        self.assertEqual(self.path.read_bytes(), original)
        self.assertIsNone(self.app.sessions.get('recovery'))
        self.assertEqual(list(Path(self.temp.name).resolve().iterdir()), [self.path])
        self.assertGreaterEqual((await self.service.load('recovery')).seq, 1)

    async def test_complete_malformed_record_is_not_a_torn_tail(self):
        invalid = b'not json\n'
        if self.compression == 'zstd':
            import zstandard
            invalid = zstandard.ZstdCompressor(write_checksum=True).compress(invalid)
        data = self.prefix + invalid
        self.path.write_bytes(data)
        with self.assertRaises(ValueError):
            await self.service.load('recovery')
        self.assertEqual(self.path.read_bytes(), data)

    async def test_incomplete_header_never_creates_an_empty_session(self):
        self.path.write_bytes(self.codec.encode([self.header])[:-1])
        with self.assertRaises(ValueError):
            await self.service.load('recovery')
        self.assertIsNone(self.app.sessions.get('recovery'))

    async def test_decoding_separates_header_and_concrete_events(self):
        event = MessageEvent(role='user', items=(Message('user', 'hello'),), id='input', seq=1, time=2)
        content = self.prefix + self.codec.encode([event.to_dict()])
        decoded = self.codec.decode(content)
        self.assertIsInstance(decoded, DecodedLog)
        self.assertEqual(decoded.header, SessionHeader('recovery'))
        self.assertEqual(decoded.header.to_dict(), self.header)
        self.assertIsInstance(decoded.events, tuple)
        self.assertTrue(all(isinstance(item, SessionEvent) for item in decoded.events))
        self.assertIsInstance(decoded.events[1], MessageEvent)
        self.assertEqual(decoded.events[1], event)
        self.assertIsNone(decoded.truncate)
        self.path.write_bytes(content)
        restored = await self.service.load('recovery')
        self.assertEqual(tuple(restored.events), decoded.events)

    async def test_invalid_message_is_rejected_before_torn_tail_repair(self):
        record = MessageEvent(role='user', items=(Message('user', 'hello'),), seq=1, time=2).to_dict()
        del record['data']['message']['id']
        content = self.prefix + self.codec.encode([record]) + b'x'
        self.path.write_bytes(content)
        with self.assertRaises((TypeError, ValueError)):
            await self.service.load('recovery')
        self.assertEqual(self.path.read_bytes(), content)
        self.assertIsNone(self.app.sessions.get('recovery'))

    async def test_invalid_header_is_rejected_before_torn_tail_repair(self):
        for header in (dict(self.header, version=True), dict(self.header, id='other'),
                       dict(self.header, extra=True), {'format': 'pydis.session', 'version': 2}):
            content = self.codec.encode([header, self.first]) + b'x'
            self.path.write_bytes(content)
            with self.subTest(header=header), self.assertRaises(ValueError):
                await self.service.load('recovery')
            self.assertEqual(self.path.read_bytes(), content)
            self.assertIsNone(self.app.sessions.get('recovery'))


class ZstandardRecoveryTests(RecoveryTests):
    compression = 'zstd'

    async def test_complete_frame_with_incomplete_record_rejects(self):
        import zstandard
        data = self.prefix + zstandard.ZstdCompressor(write_checksum=True).compress(b'{"seq":1')
        self.path.write_bytes(data)
        with self.assertRaisesRegex(ValueError, 'incomplete JSONL'):
            await self.service.load('recovery')
        self.assertEqual(self.path.read_bytes(), data)

    async def test_bad_complete_frame_checksum_is_never_repaired(self):
        frame = bytearray(self.codec.encode([self.second]))
        frame[-1] ^= 1
        data = self.prefix + frame
        self.path.write_bytes(data)
        with self.assertRaisesRegex(ValueError, 'corrupt'):
            await self.service.load('recovery')
        self.assertEqual(self.path.read_bytes(), data)

    async def test_structural_corruption_is_not_truncation(self):
        frame = bytearray(self.codec.encode([self.second]))
        frame[4] |= 0x08  # Reserved header bit.
        for tail in (frame, b'bad!'):
            data = self.prefix + tail
            self.path.write_bytes(data)
            with self.assertRaisesRegex(ValueError, 'corrupt'):
                await self.service.load('recovery')
            self.assertEqual(self.path.read_bytes(), data)

    async def test_source_recovery_fixture(self):
        fixture = json.loads((Path(__file__).parents[1] / 'fixtures/persistence-zstd.json').read_text())
        data = b''.join(base64.b64decode(frame) for frame in fixture['frames'])
        for case in fixture['recovery']:
            prefix = data[:case['cut']]
            frames, torn = self.codec.frames(prefix)
            self.assertEqual([{'start': start, 'end': end} for start, end in frames], case['frames'])
            self.assertEqual(torn, case.get('tornStart'))
            if frames:
                decoded = self.codec.recover(prefix)
                self.assertEqual([decoded.header.to_dict(), *(event.to_dict() for event in decoded.events)],
                                 [record for batch in fixture['batches'] for record in batch][:case['recordCount']])
            else:
                with self.assertRaises(ValueError):
                    self.codec.recover(prefix)
