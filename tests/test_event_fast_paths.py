"""Caching must not weaken saved event validation or expose mutable payloads."""
import copy
import unittest

from pydis.plugins.sessions import SessionEvent, MessageEvent, Message, ToolCallEvent, FunctionCall


class EventFastPathTests(unittest.TestCase):
    def test_update_preserves_concrete_types_payloads_and_parsed_values(self):
        from pydis.plugins.llm import RequestConfig, RequestConfigEvent
        from pydis.plugins.sessions import AssistantMessageEvent, ToolResultEvent

        events = [
            MessageEvent(role='user', items=(Message('user', 'hello'),), seq=0, time=1),
            AssistantMessageEvent(items=(Message('assistant', 'hello'),), model='mock', generation_id='g'),
            ToolCallEvent(call=FunctionCall('c', 'read', '{}')),
            ToolResultEvent(call_seq=0, call_id='c', output='hello'),
            RequestConfigEvent(RequestConfig('mock', 'model'), reason='initial'),
        ]
        for original in events:
            before = original.to_dict()
            updated = original.update(seq=42, time=123, source='producer')
            with self.subTest(event=original.type):
                self.assertIs(type(updated), type(original))
                self.assertIsNot(updated, original)
                self.assertIs(updated.data, original.data)
                self.assertEqual(updated.source, 'producer')
                if hasattr(original, 'attribution'):
                    self.assertEqual(updated.attribution, original.attribution)
                    self.assertEqual(updated.to_dict()['data']['message']['source'], before['data']['message']['source'])
                self.assertEqual(updated.update(seq=43, time=124).source, 'producer')
                self.assertEqual((updated.seq, updated.time), (42, 123))
                self.assertEqual(original.to_dict(), before)
                self.assertEqual(SessionEvent.from_dict(updated.to_dict()), updated)
                for attribute in ('items', 'call', 'config'):
                    if hasattr(original, attribute):
                        self.assertIs(getattr(updated, attribute), getattr(original, attribute))
                with self.assertRaises(TypeError):
                    updated.data['changed'] = True

    def test_update_rejects_invalid_envelope_without_changing_the_event(self):
        event = MessageEvent(role='user', items=(Message('user', 'hello'),), seq=0, time=1)
        for seq, time in ((-1, 1), (True, 1), (0, None), (0, 'now'), (0, 2**54)):
            with self.subTest(seq=seq, time=time), self.assertRaises((TypeError, ValueError)):
                event.update(seq=seq, time=time)
        self.assertEqual((event.seq, event.time), (0, 1))

    def test_saved_message_requires_explicit_identity_and_source(self):
        original = MessageEvent(role='user', items=(Message('user', 'hello'),)).to_dict()
        for field in ('id', 'source', 'role', 'items'):
            for action in ('missing', 'null'):
                record = copy.deepcopy(original)
                if action == 'missing':
                    del record['data']['message'][field]
                else:
                    record['data']['message'][field] = None
                with self.subTest(field=field, action=action), self.assertRaises((TypeError, ValueError)):
                    SessionEvent.from_dict(record)
        self.assertEqual(SessionEvent.from_dict(original).to_dict(), original)

    def test_cached_items_are_detached_from_input_and_serialized_copies(self):
        items = [{'type': 'message', 'role': 'user', 'content': 'hello'}]
        event = MessageEvent(role='user', items=items)
        items[0]['content'] = 'mutated'
        event.to_dict()['data']['message']['items'][0]['content'] = 'other'
        self.assertEqual(event.items, (Message('user', 'hello'),))
        self.assertEqual(event.data['message']['items'][0]['content'], 'hello')
        restored = SessionEvent.from_dict(event.to_dict())
        self.assertEqual(restored.items, event.items)
        self.assertIs(restored.items, restored.items)

    def test_tool_call_subclasses_cannot_mutate_cached_identity(self):
        class MutableCall(FunctionCall):
            pass
        call = MutableCall('call', 'read', '{}')
        event = ToolCallEvent(call=call)
        object.__setattr__(call, 'call_id', 'changed')
        self.assertEqual(event.call.call_id, 'call')
        self.assertEqual(event.data['call_id'], 'call')


class CompactValidationTests(unittest.TestCase):
    def test_compact_validation_matches_full_replay_on_malformed_records(self):
        from pydis.plugins.llm import (
            ResponseAccumulator, ItemStarted, TextDelta, ReasoningDelta,
            ToolArgumentsDelta, ItemFinished, TokenUsage, ResponseFinished,
        )
        accumulator = ResponseAccumulator()
        updates = [ItemStarted('text', 0, 'message'), TextDelta('text', 0, 'a'),
                   TextDelta('text', 0, 'b'), ItemFinished('text', 0, Message('assistant', 'ab')),
                   ItemStarted('reason', 1, 'reasoning'), ReasoningDelta('reason', 1, 'thinking'),
                   ItemStarted('tool', 2, 'function_call', 'call', 'read'),
                   ToolArgumentsDelta('tool', 2, '{}', 'call', 'read'),
                   ItemFinished('tool', 2, FunctionCall('call', 'read', '{}')),
                   TokenUsage(10, 2), ResponseFinished('tool-calls')]
        for index, update in enumerate(updates):
            accumulator.push(update, time=index)
        records = accumulator.snapshot()
        from pydis.codec import Stream
        self.assertTrue(Stream.valid(records))
        candidates = [records]
        for index, record in enumerate(records):
            for key in record:
                candidate = copy.deepcopy(records)
                del candidate[index][key]
                candidates.append(candidate)
            for key in record['update']:
                for bad in (None, True, -1, [], '', 2**54):
                    candidate = copy.deepcopy(records)
                    candidate[index]['update'][key] = bad
                    candidates.append(candidate)
            candidate = copy.deepcopy(records)
            candidate[index]['extra'] = 1
            candidates.append(candidate)
        for index, candidate in enumerate(candidates):
            outcomes = []
            for operation in (ResponseAccumulator.restore, ResponseAccumulator.validate):
                try:
                    operation(candidate)
                except (TypeError, ValueError, KeyError):
                    outcomes.append(False)
                else:
                    outcomes.append(True)
            with self.subTest(index=index):
                self.assertEqual(outcomes[0], outcomes[1])
                if not outcomes[0]:
                    self.assertFalse(Stream.valid(candidate), 'stream validator must not accept invalid records')
