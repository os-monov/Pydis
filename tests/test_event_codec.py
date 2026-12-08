"""Rust decoding preserves JSON values without a Python decoder."""
import json
import math
import random
import unittest
from unittest.mock import patch

from pydis.plugins.persistence import codec
from pydis.codec import Record, Payload, Stream


class DecoderTests(unittest.TestCase):
    def test_public_batch_shape_preserves_lazy_payloads_and_envelopes(self):
        from pydis.plugins.sessions import Message, MessageEvent, SessionEvent
        message = MessageEvent(role='user', items=(Message('user', 'Hello'),)).to_dict()
        originals = [{'header': 'example'}, message, {**message, 'source': None},
                     {**message, 'source': 'parent'}, {**message, 'extra': True}]
        wire = b''.join(Record.encode(record) + b'\n' for record in originals)
        records = Record.decode(wire, many=True)
        self.assertTrue(all(type(record) is dict for record in records))
        self.assertNotIn('source', records[1])
        self.assertIn('source', records[2])
        self.assertIsNone(records[2]['source'])
        payload = records[3]['data']
        self.assertIsInstance(payload, Payload)
        self.assertEqual(payload.cached_fields(), [])
        self.assertTrue(payload.matches('user/message'))
        event = SessionEvent.from_dict(records[3])
        self.assertIsInstance(event, MessageEvent)
        self.assertIs(event.data, payload)
        self.assertIs(Payload.freeze(payload), payload)
        self.assertEqual(payload.cached_fields(), [])
        self.assertEqual(event.source, 'parent')
        # JSON serialization materializes immutable mappings without changing values.
        for record, original in zip(records, originals, strict=True):
            self.assertEqual(Record.decode(Record.encode(record)), original)
        self.assertEqual(event.items[0].content, 'Hello')
        with self.assertRaises(ValueError):
            SessionEvent.from_dict(records[4])

    def test_batch_framing_is_explicit(self):
        self.assertEqual(Record.decode(b'', many=True), [])
        self.assertEqual(Record.decode(b'{}\n', many=True), [{}])
        self.assertEqual(Record.decode(b'{}\n{}\n', many=True), [{}, {}])
        self.assertEqual(Record.decode(b'{}\n', many=False), {})
        for raw in (b'{}', b'{}\n\n', b'{}\n[]\n', b'{}\n{"x":1,"x":2}\n'):
            with self.subTest(raw=raw), self.assertRaises(ValueError):
                Record.decode(raw, many=True)
        with self.assertRaises(ValueError):
            Record.decode(b'{}\n{}\n')
        with self.assertRaises(TypeError):
            Record.decode(b'{}\n', True)

    def test_public_record_roundtrip_and_framing(self):
        record = {'text': 'Hello 🌍', 'source': None, 'nested': [True, 1.5, {'x': 2}]}
        encoded = Record.encode(record)
        self.assertIsInstance(encoded, bytes)
        self.assertFalse(encoded.endswith(b'\n'))
        with patch('json.loads', side_effect=AssertionError('Python decoder called')):
            self.assertEqual(Record.decode(encoded), record)
        self.assertEqual(Record.decode(encoded + b'\n'), record)
        for raw in (b'[]', b'{} {}', b'{"a":1,"a":2}'):
            with self.subTest(raw=raw), self.assertRaises(ValueError):
                Record.decode(raw)
        with self.assertRaises(TypeError):
            Record.encode([])
        for value in (float('inf'), float('nan')):
            with self.subTest(value=value), self.assertRaises(ValueError):
                Record.encode({'value': value})

    def test_public_stream_validation_handles_noncanonical_inputs(self):
        from types import MappingProxyType
        from pydis.plugins.llm import ResponseAccumulator
        # Missing defaults and immutable mappings require domain validation.
        record = MappingProxyType({'time': 0, 'update': MappingProxyType({'type': 'ResponseFinished'})})
        self.assertTrue(Stream.valid([record]))
        self.assertIsNone(Stream.validate(iter([record])))
        self.assertIsNone(ResponseAccumulator.validate(iter([record])))
        malformed = {'time': 0, 'update': {'type': 'ItemFinished', 'item_id': 'a', 'output_index': 0}}
        self.assertFalse(Stream.valid([malformed]))
        with self.assertRaises(KeyError):
            Stream.validate([malformed])
        self.assertFalse(Stream.valid(None))

    def test_public_stream_consumes_iterators_once_and_propagates_failures(self):
        visits = []
        def records():
            visits.append(1)
            yield {'time': 0, 'update': {'type': 'ResponseFinished'}}
        self.assertTrue(Stream.valid(records()))
        self.assertEqual(visits, [1])
        def broken():
            raise RuntimeError('upstream failure')
            yield
        with self.assertRaisesRegex(RuntimeError, 'upstream failure'):
            Stream.valid(broken())

    def compare(self, payload):
        def unique(pairs):
            result = {}
            for key, value in pairs:
                if key in result:
                    raise ValueError('duplicate JSON key')
                result[key] = value
            return result
        try:
            if payload and not payload.endswith(b'\n'):
                raise ValueError('incomplete record')
            expected = [json.loads(line.decode('utf-8'), object_pairs_hook=unique)
                        for line in payload[:-1].split(b'\n')] if payload else []
            if any(not isinstance(record, dict) for record in expected):
                raise ValueError('records must be objects')
        except Exception as error:
            expected_error = type(error)
        else:
            expected_error = None
        if expected_error:
            with self.assertRaises(expected_error):
                Record.decode(payload, many=True)
        else:
            actual = Record.decode(payload, many=True)
            # repr also distinguishes int/float, signed zero, and non-finite values.
            self.assertEqual(repr(actual), repr(expected))

    def test_numbers_unicode_duplicates_and_corruption(self):
        for value in ('0', '-0', '-0.0', '1e20', '1e999', 'NaN', 'Infinity',
                      '18446744073709551616001', '9007199254740993',
                      '2.2250738585072014e-308', '5e-324', '1.0000000000000002'):
            with self.subTest(value=value):
                self.compare(('{"value":' + value + '}\n').encode())
        for payload in (b'{"a":1,"a":2}\n', b'{"a":{"x":1,"\\u0078":2}}\n',
                        b'{"a":"\\ud800"}\n', b'{"a":"\xff"}\n', b'{} garbage\n',
                        b'[]\n', b'\n', b'{}\n\n', b'{}', b'', b'{"a":[1,true,null]}\n', b'{"a":"\\\xc3\xa9"}\n',
                        b'{"a":"\\ud800\\udc00"}\n', b'{"a":"\\ud800\\u1234"}\n'):
            with self.subTest(payload=payload):
                self.compare(payload)

    def test_structural_mutations_match_json_acceptance(self):
        sample = b'{"text":"hello \\u263a", "values":[true,false,null,-1.25e+3], "object":{"key":2}}'
        for offset in range(len(sample)):
            for changed in (sample[:offset] + sample[offset+1:],
                            sample[:offset] + b'"' + sample[offset+1:],
                            sample[:offset] + b'\\' + sample[offset+1:]):
                with self.subTest(offset=offset, changed=changed):
                    self.compare(changed + b'\n')

    def test_random_floats_round_trip_exactly(self):
        randomizer = random.Random(817)
        values = [math.ldexp(randomizer.uniform(-1, 1), randomizer.randrange(-1070, 1023))
                  for _ in range(3000)]
        for value in values:
            self.compare((json.dumps({'value': value}) + '\n').encode())

    def test_duplicate_count_handles_nested_overwrites_and_escaped_strings(self):
        for payload in (
            b'{"x": {"nested": 1}, "x": {"other": 2}}\n',
            b'{"x": 1, "x": {"nested": {"other": 2}}}\n',
            b'{"x": [{"nested": 1}], "x": null}\n',
            b'{"text": "quotes \\" : not a key", "x": 1}\n',
            b'{"text": "backslash \\\\: still not a key", "x": 1}\n',
            b'{"a":1}\n{"a":2}\n',
            b'{"\\u0078":1,"x":2}\n',
        ):
            with self.subTest(payload=payload):
                self.compare(payload)

    def test_decoder_does_not_call_python_json(self):
        with patch('json.loads', side_effect=AssertionError('Python decoder called')):
            for payload, expected in [(b'{"x":1}\n', {'x':1}),
                                      (b'{"x":100000000000000000000}\n', {'x':10**20}),
                                      (b'{"x":-0.0}\n', {'x':-0.0}),
                                      (b'{"x":"\\ud800"}\n', {'x':'\ud800'})]:
                self.assertEqual(Record.decode(payload, many=True), [expected])

    def test_required_binding_freezes_and_detaches_json_values(self):
        from pydis.plugins.events import Event
        shared = [1, {'text': 'hello'}]
        result = Event.snapshot({'a': shared, 'b': shared})
        shared.append(2)
        self.assertEqual(result['a'], result['b'])
        self.assertEqual(len(result['a']), 2)
        with self.assertRaises(TypeError):
            result['a'][1]['text'] = 'changed'
        for value in (2**53, -2**53, 10**100, -0.0, float('inf'), float('nan')):
            with self.subTest(value=value), self.assertRaises(ValueError):
                Payload.freeze(value)
        cycle = []
        cycle.append(cycle)
        with self.assertRaisesRegex(ValueError, 'cycles'):
            Event.snapshot(cycle)

    def test_raw_record_preserves_null_source_and_does_not_construct_events(self):
        from pydis.plugins.sessions import MessageEvent, Message
        original = MessageEvent(role='user', items=(Message('user', 'hello'),)).to_dict()
        raw = {**original, 'source': None}
        with patch('json.loads', side_effect=AssertionError('Python decoder called')):
            self.assertEqual(codec.JsonlCodec.record(json.dumps(raw) + '\n'), raw)
        with self.assertRaises(ValueError):
            codec.JsonlCodec.record('{}\n{}\n')
