"""Rust acceptance must preserve constructor normalization and error behavior."""
import copy
import json
from pathlib import Path
import unittest
from unittest.mock import patch

from pydis.plugins.sessions import SessionEvent, MessageEvent, Message, Reasoning, AssistantMessageEvent
from pydis.plugins.sessions.events import base
from pydis.plugins.persistence.codec import JsonlCodec


class ConstructorPayload:
    """Disable native acceptance when comparing against domain constructors."""
    @staticmethod
    def _accepts(kind, data):
        return False


class EventPayloadTests(unittest.TestCase):
    def outcomes(self, record):
        def restore():
            try:
                return ('ok', SessionEvent.from_dict(copy.deepcopy(record)).to_dict())
            except Exception as error:
                return ('error', type(error))
        actual = restore()
        with patch.object(base, 'Payload', ConstructorPayload):
            expected = restore()
        self.assertEqual(actual, expected)
        try:
            decoded = JsonlCodec('none').records((json.dumps(record) + '\n').encode())[0]
            decoded_outcome = ('ok', decoded.to_dict())
        except Exception as error:
            decoded_outcome = ('error', type(error))
        self.assertEqual(decoded_outcome, expected)

    def test_loaded_payload_retains_stream_until_requested(self):
        from pydis.codec import Payload
        from pydis.plugins.llm import ResponseAccumulator, ItemStarted, TextDelta, ItemFinished, ResponseFinished
        accumulator = ResponseAccumulator()
        for update in (ItemStarted('text',0,'message'),TextDelta('text',0,'hello'),
                       ItemFinished('text',0,Message('assistant','hello')),ResponseFinished()):
            accumulator.push(update, time=1)
        event = AssistantMessageEvent(items=(Message('assistant','hello'),), model='test',
            generation_id='generation', stream=accumulator.snapshot())
        original = event.to_dict()
        records = JsonlCodec('none').records((json.dumps(original)+'\n').encode())
        restored = records[0]
        self.assertIsInstance(restored.data, Payload)
        self.assertTrue(restored.data.matches(restored.type))
        self.assertFalse(restored.data.matches('tool/call'))
        self.assertEqual(restored.id, event.id)
        self.assertNotIn('stream', restored.data.cached_fields())
        self.assertEqual(restored.items, event.items)
        self.assertNotIn('stream', restored.data.cached_fields())
        with self.assertRaises(TypeError):
            restored.data['message']['id'] = 'changed'
        self.assertEqual(restored.to_dict(), original)
        self.assertIn('stream', restored.data.cached_fields())
        self.assertEqual(restored.data, restored.data)
        self.assertIsNone(restored.data.get(7))
        self.assertNotIn(7, restored.data)
        with self.assertRaises(KeyError):
            restored.data[7]
        with self.assertRaises(TypeError):
            restored.data.get([])
        del records
        self.assertEqual(restored.to_dict(), original)

    def test_marker_mapping_semantics_and_wide_objects(self):
        for data in ({'integer':1,'nested':{'float':1.0}}, {str(i):i for i in range(80)}):
            record={'type':'turn/start','seq':0,'time':0,'data':data}
            decoded=JsonlCodec('none').records((json.dumps(record)+'\n').encode())[0]
            event=decoded
            self.assertEqual(event.to_dict(),record)
            self.assertEqual(dict(event.data),data)
        a={'type':'turn/start','seq':0,'time':0,'data':{'value':1,'other':True}}
        b={**a,'data':{'other':1,'value':1.0}}
        loaded=JsonlCodec('none').records(('\n'.join(json.dumps(r) for r in (a,b))+'\n').encode())
        events=loaded
        self.assertEqual(events[0].data,events[1].data)

    def test_payload_acceptance_matches_constructors_on_reference_events_and_mutations(self):
        records = json.loads((Path(__file__).parent / 'fixtures/event-payloads.json').read_text())['records']
        for kind in ('user/message', 'system/message', 'assistant/message', 'tool/call', 'tool/result'):
            self.assertTrue(any(base.Payload._accepts(r['type'], r['data']) for r in records if r['type'] == kind), kind)

        def paths(value, prefix=()):
            if isinstance(value, dict):
                for key, child in value.items():
                    yield (*prefix, key)
                    yield from paths(child, (*prefix, key))
            elif isinstance(value, list):
                for index, child in enumerate(value):
                    yield from paths(child, (*prefix, index))

        # Change every nested field, including stream values and message source,
        # rather than testing only the top-level event shape.
        seen = set()
        for record in records:
            if record['type'] in seen:
                continue
            seen.add(record['type'])
            self.outcomes(record)
            for path in paths(record):
                for replacement in (None, True, -1, 2**54, '', [], {}, 'unexpected'):
                    candidate = copy.deepcopy(record)
                    parent = candidate
                    for key in path[:-1]:
                        parent = parent[key]
                    parent[path[-1]] = replacement
                    with self.subTest(kind=record['type'], path=path, replacement=replacement):
                        self.outcomes(candidate)
                candidate = copy.deepcopy(record)
                parent = candidate
                for key in path[:-1]:
                    parent = parent[key]
                del parent[path[-1]]
                with self.subTest(kind=record['type'], missing=path):
                    self.outcomes(candidate)

    def test_normalization_and_iterable_inputs(self):
        record = MessageEvent(role='user', items=(Message('user', 'hello'),)).to_dict()
        record['data']['message']['items'] = tuple(record['data']['message']['items'])
        self.outcomes(record)
        record = AssistantMessageEvent(items=(Reasoning(content='ab', summary='cd'),),
            model='test', generation_id='g').to_dict()
        reasoning = record['data']['message']['items'][0]
        reasoning['content'] = [{'type': 'reasoning_text', 'text': 'a'}, {'type': 'reasoning_text', 'text': 'b'}]
        reasoning['summary'] = [{'type': 'summary_text', 'text': 'c'}, {'type': 'summary_text', 'text': 'd'}]
        self.outcomes(record)
        reasoning['content'] = []
        reasoning['id'] = None
        self.outcomes(record)
        record['data']['finish'] = {}
        self.outcomes(record)
        record['data']['interrupted'] = False
        self.outcomes(record)

    def test_sources_survive_native_history_and_reject_invalid_envelopes(self):
        from pydis.codec import Payload
        event = MessageEvent(role='user', items=(Message('user', 'hello'),), seq=0, time=1)
        original = event.to_dict()
        for source in (None, 'parent', 'session/🌍', '', False, 42, [], {}):
            with self.subTest(source=source):
                self.outcomes({**original, 'source': source})
        for source in (None, 'parent'):
            raw = {**original, 'source': source}
            restored = JsonlCodec('none').records((json.dumps(raw) + '\n').encode())[0]
            self.assertIsInstance(restored.data, Payload)
            self.assertEqual(restored.source, source)
            self.assertEqual(restored.attribution, {'kind': 'user'})
            updated = restored.update(seq=4, time=5)
            self.assertIs(updated.data, restored.data)
            self.assertEqual(updated.source, source)
            self.assertEqual(updated.items, event.items)
        self.outcomes({**original, 'source': 'parent', 'extra': 1})
        self.outcomes({**original, 'source': 'parent', 'time': None})
        self.outcomes({key: value for key, value in original.items() if key != 'seq'})

    def test_current_domain_records_restore_typed_values_and_cached_config(self):
        from pydis.plugins.llm import RequestConfig, RequestConfigEvent, ToolSchema
        from pydis.plugins.message_queue.events import QueueAppendEvent, QueuePopEvent
        from pydis.plugins.sessions import SessionTitleEvent
        config = RequestConfig('mock', 'model', (ToolSchema('read', 'Read a file', {'type': 'object'}),))
        events = [
            RequestConfigEvent(config, reason='initial'),
            QueueAppendEvent('hello', id='queued'),
            QueuePopEvent(['queued'], reason='cleared'),
            SessionTitleEvent('Example', (0,)),
            MessageEvent(role='user', items=(Message('user', 'cwd'),), attribution={
                'kind': 'runtime-context', 'form': 'snapshot',
                'sections': [{'name': 'working-directory:current', 'text': '/tmp'}]}),
            SessionEvent.create('session/end-seed', 0, {'inherited': True}),
            SessionEvent.create('subagent/catalog', 0, {'version': 3, 'childId': 'child',
                'childCreatedAt': 10, 'mode': 'continuable', 'label': 'Child', 'name': 'research'}),
            SessionEvent.create('subagent/descriptor', 0, {'version': 3, 'provider': 'fork',
                'mode': 'continuable', 'label': 'Child', 'toolFilter': {'allow': ['read']}}),
            SessionEvent.create('subagent/descriptor', 0, {'version': 99, 'future': 'retained'}),
        ]
        events = [event.update(seq=i, time=i + 1, source='parent') for i, event in enumerate(events)]
        raw = [event.to_dict() for event in events]
        restored = JsonlCodec('none').records(('\n'.join(map(json.dumps, raw)) + '\n').encode())
        self.assertEqual([type(event) for event in restored], [type(event) for event in events])
        self.assertEqual([event.to_dict() for event in restored], raw)
        self.assertEqual(restored[0].config, config)
        self.assertIs(restored[0].config, restored[0].config)
        self.assertEqual(restored[0].update(seq=20, time=30).config, config)
        self.assertEqual(restored[1].message, 'hello')
        self.assertEqual(restored[2].ids, ('queued',))
        self.assertEqual(restored[3].message_seqs, (0,))
        self.assertEqual(restored[4].attribution['sections'][0]['text'], '/tmp')
        for record in raw:
            self.outcomes(record)
            self.outcomes({**record, 'source': False})
            self.outcomes({**record, 'data': {}})
        for old in ('request/header', 'request/context'):
            self.outcomes({'type': old, 'seq': 0, 'time': 1, 'data': {}})

    def test_public_codec_keeps_header_and_typed_events_separate(self):
        from pydis.plugins.persistence.codec import DecodedLog, SessionHeader
        event = MessageEvent(role='user', items=(Message('user', 'hello'),), seq=0, time=1).update(
            seq=0, time=1, source='producer')
        header = SessionHeader('saved', metadata={'cwd': '/tmp'})
        for compression in ('none', 'zstd'):
            codec = JsonlCodec(compression)
            encoded = codec.encode([header.to_dict(), event.to_dict()])
            decoded = codec.decode(encoded)
            self.assertIsInstance(decoded, DecodedLog)
            self.assertEqual(decoded.header, header)
            self.assertIsInstance(decoded.events[0], MessageEvent)
            self.assertEqual(decoded.events[0].to_dict(), event.to_dict())
        codec = JsonlCodec('none')
        for record in (header.to_dict(), {'example': 'object'},
                       {'type': 'unsupported', 'seq': 0, 'time': 1, 'data': {}}):
            with self.subTest(record=record), self.assertRaises((ValueError, TypeError, NotImplementedError)):
                codec.records((json.dumps(record) + '\n').encode())
