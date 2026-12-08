"""Generic recorded-event envelope and JSON contracts, independent of Sessions."""
import json
import unittest

from pydis.core.utils import Log
from pydis.plugins.events import Event


class EventSerializationTests(unittest.TestCase):
    def test_round_trip_preserves_envelope_and_detaches_nested_payload(self):
        event = Event.create('turn/start', 0, {'nested': [{'value': 'hello'}]}, time=123)
        record = json.loads(json.dumps(event.to_dict()))
        restored = Event.from_dict(record)
        self.assertEqual(restored, event)
        record['data']['nested'][0]['value'] = 'changed'
        self.assertEqual(restored.data['nested'][0]['value'], 'hello')
        export = restored.to_dict()
        export['data']['nested'].append('extra')
        self.assertEqual(len(restored.data['nested']), 1)
        with self.assertRaises(TypeError):
            restored.data['nested'][0]['value'] = 'changed'

    def test_envelope_rejects_missing_extra_and_invalid_metadata(self):
        valid = {'type': 'turn/start', 'seq': 0, 'time': 123, 'data': {}}
        invalid = [None, [], {**valid, 'extra': 1}]
        invalid.extend({k: v for k, v in valid.items() if k != missing} for missing in valid)
        for field in ('seq', 'time'):
            invalid.extend({**valid, field: value} for value in (None, True, 0.0, '0', 2**53))
        invalid.append({**valid, 'seq': -1})
        invalid.append({**valid, 'type': 5})
        for record in invalid:
            with self.subTest(record=record), self.assertRaises((TypeError, ValueError)):
                Event.from_dict(record)
        self.assertEqual(Event.from_dict({**valid, 'time': 0}).time, 0)
        self.assertEqual(Event.from_dict({**valid, 'time': -1}).time, -1)

    def test_generic_events_allow_domain_specific_names_and_payloads(self):
        record = {'type': 'custom/event', 'seq': 0, 'time': 123, 'data': {'type': 'unknown'}}
        self.assertEqual(Event.from_dict(record).to_dict(), record)
        with self.assertRaises(ValueError):
            Event.from_dict({**record, 'data': float('nan')})


    def test_custom_events_work_in_generic_log(self):
        log = Log[Event]()
        event = Event.create('job/finished', 0, {'result': 'done'}, time=12)
        log.append(event)
        self.assertIs(log.events[0], event)
        self.assertEqual(Event.from_dict(event.to_dict()), event)

    def test_snapshot_is_generic_and_rejects_cycles_and_lossy_values(self):
        cyclic = []
        cyclic.append(cyclic)
        for value in (cyclic, float('inf'), -0.0, 2**53, {1: 'bad'}, object()):
            with self.subTest(value=value), self.assertRaises((TypeError, ValueError)):
                Event.snapshot(value)
        original = {'items': [{'value': 1}]}
        frozen = Event.snapshot(original)
        original['items'][0]['value'] = 2
        self.assertEqual(frozen['items'][0]['value'], 1)
        with self.assertRaises(TypeError):
            frozen['items'][0]['value'] = 3
