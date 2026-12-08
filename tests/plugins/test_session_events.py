"""Typed event constructors, strict reload, identity assignment and tool pairing."""
import unittest
from dataclasses import FrozenInstanceError

from pydis.plugins.events import Event
from pydis.plugins.sessions import (
    SessionEvent, MessageEvent, AssistantMessageEvent, AssistantAttemptEvent,
    ToolCallEvent, ToolResultEvent, Message, FunctionCall, FunctionCallOutput,
)
from pydis.plugins.llm import ResponseFinished, ResponseAccumulator, TextDelta, TokenUsage
from pydis.plugins.tools import ToolDefinition
from tests.plugins.test_loops import harness


class SessionEventTests(unittest.TestCase):
    def test_every_typed_event_roundtrips_without_inventing_identity(self):
        stream = ResponseAccumulator()
        stream.push(TextDelta('item', 0, 'hello'), time=10)
        events = [
            MessageEvent(role='user', items=(Message('user', 'hi'),)),
            MessageEvent(role='system', items=()),
            AssistantMessageEvent(items=(Message('assistant', 'hello'),), model='mock',
                generation_id='g1', stream=stream.snapshot(), usage=TokenUsage(1, 2)),
            AssistantAttemptEvent(generation_id='g2', stream=stream.snapshot()),
            ToolCallEvent(call=FunctionCall('c', 'echo', '{}')),
            ToolResultEvent(call_seq=0, call_id='c', output='hello'),
        ]
        for event in events:
            with self.subTest(event=event):
                restored = SessionEvent.from_dict(event.to_dict())
                self.assertIs(type(restored), type(event))
                self.assertEqual(restored, event)
                self.assertEqual(restored.to_dict(), event.to_dict())
                with self.assertRaises(FrozenInstanceError):
                    restored.seq = 20
        self.assertEqual(events[2].usage, TokenUsage(1, 2))
        self.assertEqual(events[2].finish, ResponseFinished())
        self.assertFalse(events[2].interrupted)
        self.assertEqual(events[-1].output, 'hello')

    def test_reload_rejects_missing_ids_and_unknown_fields(self):
        event = AssistantMessageEvent(items=(), model='mock', generation_id='g')
        for key in ('generation_id', 'stream', 'finish'):
            payload = event.to_dict()
            del payload['data'][key]
            with self.subTest(key=key), self.assertRaises((TypeError, ValueError)):
                SessionEvent.from_dict(payload)
        for key in ('id', 'source', 'role', 'items'):
            payload = event.to_dict()
            del payload['data']['message'][key]
            with self.subTest(key=key), self.assertRaises((TypeError, ValueError)):
                SessionEvent.from_dict(payload)
        payload = event.to_dict()
        payload['data']['unexpected'] = True
        with self.assertRaises(TypeError):
            SessionEvent.from_dict(payload)

    def test_position_requires_a_complete_positive_pair(self):
        for turn, step in ((1, None), (None, 1), (0, 1), (1, True)):
            with self.subTest(turn=turn, step=step), self.assertRaises(ValueError):
                MessageEvent(role='user', items=(Message('user', 'hi'),), turn=turn, step=step)

    def test_reload_preserves_valid_stream_run_boundaries(self):
        stream = ResponseAccumulator()
        stream.push(TextDelta('m', 0, 'a'), time=1)
        first = stream.snapshot()[0]
        second = {**first, 'time0': 2, 'texts': ['b']}
        event = AssistantAttemptEvent(generation_id='g', stream=[first, second])
        restored = SessionEvent.from_dict(event.to_dict())
        self.assertEqual(len(restored.stream), 2)
        self.assertEqual(restored.to_dict(), event.to_dict())


class TypedSessionTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.app = await harness().build()
        self.addAsyncCleanup(self.app.aclose)
        self.session = self.app.sessions.create()

    async def test_append_assigns_envelope_and_seed_preserves_it(self):
        draft = MessageEvent(role='user', items=(Message('user', 'hi'),), seq=99, time=1)
        event = self.session.append(draft)
        self.assertIsInstance(event, MessageEvent)
        self.assertEqual(event.seq, 0)
        self.assertEqual(event.id, draft.id)
        self.assertNotEqual(event.time, 1)
        restored = self.app.sessions.create('restored', events=[Event.from_dict(event.to_dict())])
        self.assertIsInstance(restored.events[0], MessageEvent)
        self.assertEqual(restored.events[0], event)

    async def test_standalone_tools_use_typed_events_and_project_once(self):
        self.app.ctx.tools.register(ToolDefinition('echo', 'echo', {'type': 'object'}, lambda args: 'ok'))
        call = FunctionCall('c', 'echo', '{}')
        await self.app.ctx.tools.execute(call, session=self.session)
        request, result = self.session.events
        self.assertIsInstance(request, ToolCallEvent)
        self.assertIsNone(request.assistant_seq)
        self.assertIsInstance(result, ToolResultEvent)
        self.assertEqual(result.call_seq, request.seq)
        self.assertEqual(self.app.ctx.projection.view(self.session).items, (call, FunctionCallOutput('c', 'ok')))
        with self.assertRaisesRegex(ValueError, 'unanswered'):
            self.session.append(ToolResultEvent(call_seq=request.seq, call_id='c', output='duplicate'))
        self.assertEqual(self.session.seq, 2)

    async def test_relationship_validation_does_not_reserve_rejected_ids(self):
        result = ToolResultEvent(call_seq=0, call_id='c', output='ok')
        with self.assertRaisesRegex(ValueError, 'unanswered'):
            self.session.append(result)
        self.session.append(ToolCallEvent(call=FunctionCall('c', 'echo', '{}')))
        self.session.append(result)
        self.assertEqual(self.session.events[-1].id, result.id)
