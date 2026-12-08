"""Responses-format item contracts and transactional session storage."""
from tests.session_fixtures import append_item
from dataclasses import FrozenInstanceError
import json
import unittest

from pydis.harness import Harness
from pydis.plugins.sessions import (
    ConversationItem, FunctionCall, FunctionCallOutput, Message, Sessions, MessageEvent, ToolCallEvent,
)


class ConversationItemTests(unittest.TestCase):
    def test_wire_format_and_round_trip(self):
        cases = [
            (Message('user', 'Hello'), {'type': 'message', 'role': 'user', 'content': 'Hello'}),
            (FunctionCall('call_1', 'read', '{"path":"notes.txt"}'), {
                'type': 'function_call', 'call_id': 'call_1', 'name': 'read',
                'arguments': '{"path":"notes.txt"}',
            }),
            (FunctionCallOutput('call_1', 'notes'), {
                'type': 'function_call_output', 'call_id': 'call_1', 'output': 'notes',
            }),
        ]
        for item, wire in cases:
            with self.subTest(item=item):
                self.assertEqual(item.to_dict(), wire)
                self.assertEqual(ConversationItem.parse(json.loads(json.dumps(wire))), item)
                self.assertIs(ConversationItem.parse(item), item)
                with self.assertRaises(FrozenInstanceError):
                    setattr(item, 'content' if isinstance(item, Message) else 'call_id', 'mutation')
                detached = item.to_dict()
                detached['type'] = 'changed'
                self.assertEqual(item.to_dict(), wire)

    def test_roles_and_empty_text(self):
        for role in ('system', 'developer', 'user', 'assistant'):
            self.assertEqual(Message(role, '').to_dict()['role'], role)
        self.assertEqual(FunctionCallOutput('call_1', '').output, '')
        with self.assertRaises(ValueError):
            Message('tool', 'Use FunctionCallOutput instead')

    def test_raw_arguments_are_not_parsed_or_rewritten(self):
        for arguments in ('{invalid', '', '  {"a": 1}  '):
            self.assertEqual(FunctionCall('call_1', 'read', arguments).to_dict()['arguments'], arguments)

    def test_validation_rejects_unsupported_data(self):
        invalid = [
            {}, {'type': 'reasoning'}, {'type': []},
            {'type': 'message', 'role': 'user'},
            {'type': 'message', 'role': 'user', 'content': [],},
            {'type': 'message', 'role': 'user', 'content': 'hi', 'metadata': {}},
            {'type': 'function_call', 'call_id': '', 'name': 'read', 'arguments': '{}'},
            {'type': 'function_call', 'call_id': 'c', 'name': '', 'arguments': '{}'},
            {'type': 'function_call', 'call_id': 'c', 'name': 'read', 'arguments': {}},
            {'type': 'function_call_output', 'call_id': 'c', 'output': None},
            object(), ConversationItem(),
        ]
        for value in invalid:
            with self.subTest(value=value), self.assertRaises((TypeError, ValueError)):
                ConversationItem.parse(value)


class ConversationSessionTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.harness = await Harness().plugin(Sessions).build()
        self.addAsyncCleanup(self.harness.aclose)
        self.session = self.harness.sessions.create()

    async def test_conversation_preserves_order_ids_and_notifications(self):
        items = [Message('user', 'Read notes'), FunctionCall('c1', 'read', '{}'),
                 FunctionCallOutput('c1', 'Hello'), Message('assistant', 'The notes say Hello')]
        seen = []
        self.harness.ctx.on('session/event', lambda session, event: seen.append(event))
        self.session.append('turn/start', {})
        for item in items:
            append_item(self.session, item)
        self.session.append('turn/end', {})
        self.assertEqual([event.seq for event in seen], list(range(6)))
        self.assertEqual([event.call if isinstance(event, ToolCallEvent) else event.items[0] for event in seen[1:5]], items)
        self.assertEqual(seen[2].data['call_id'], seen[3].attribution['call_id'])

    async def test_mapping_payload_is_detached_and_immutable(self):
        wire = Message('user', 'original').to_dict()
        event = append_item(self.session, wire)
        wire['content'] = 'changed'
        self.assertEqual(event.data['message']['items'][0]['content'], 'original')
        with self.assertRaises(TypeError):
            event.data['message']['items'][0]['content'] = 'changed'
        self.assertEqual(event.items[0], Message('user', 'original'))

    async def test_rejected_item_does_not_consume_sequence_or_notify(self):
        seen = []
        self.harness.ctx.on('session/event', lambda *args: seen.append(args))
        with self.assertRaises(ValueError):
            append_item(self.session, {'type': 'unknown'})
        self.assertEqual(self.session.seq, 0)
        self.assertEqual(seen, [])
        self.assertEqual(append_item(self.session, Message('user', 'ok')).seq, 0)

    async def test_dispatch_veto_and_closed_session_preserve_log(self):
        def reject(mode, name, args, filter):
            if name == 'session/event':
                raise ValueError('veto')
        hook = self.harness.ctx.on('internal/dispatch', reject)
        with self.assertRaisesRegex(ValueError, 'veto'):
            append_item(self.session, Message('user', 'no'))
        self.assertEqual(self.session.seq, 0)
        hook.close()
        event = append_item(self.session, Message('user', 'yes'))
        self.session.remove()
        with self.assertRaises(RuntimeError):
            append_item(self.session, Message('user', 'closed'))
        self.assertEqual(self.session.events, (event,))
