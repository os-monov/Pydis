"""Durable settlement, exact reload, history projection and linked tool outcomes."""
from tests.session_fixtures import append_item
import asyncio
from dataclasses import asdict
import tempfile
import unittest

from pydis.plugins.events import Event
from pydis.plugins.llm import (
    LlmResponse, MockProvider, ResponseAccumulator, ResponseFinished, TokenUsage,
    TextDelta, ReasoningDelta, ToolArgumentsDelta, ItemFinished,
)
from pydis.plugins.loops import GenerationFinished
from pydis.plugins.persistence import JsonlPersistence
from pydis.plugins.sessions import Message, MessageEvent, SessionEvent, AssistantMessageEvent, Reasoning, FunctionCall, FunctionCallOutput
from pydis.plugins.system_prompt import PromptSection
from pydis.plugins.tools import ToolDefinition
from tests.plugins.test_loops import harness


class SessionHistoryTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.app = await harness().build()
        self.addAsyncCleanup(self.app.aclose)
        self.ctx = self.app.ctx
        self.session = self.app.sessions.create('records', provider='mock', model='mock')

    async def roundtrip(self):
        before = [event.to_dict() for event in self.session.events]
        history = self.ctx.projection.view(self.session).items
        with tempfile.TemporaryDirectory() as directory:
            persistence = self.ctx.plugin(JsonlPersistence, {'directory': directory})
            await persistence.ready()
            await self.ctx.persistence.save(self.session)
            await self.session.aclose()
            self.session = await self.ctx.persistence.load('records')
            await persistence.aclose()  # Release disk ownership before the temp directory.
        self.assertEqual([event.to_dict() for event in self.session.events], before)
        self.assertEqual(self.ctx.projection.view(self.session).items, history)

    async def test_completed_stream_metadata_projection_and_reload(self):
        response = LlmResponse((Reasoning('plan', 'summary', 'reasoning-id', 'opaque'),
            Message('assistant', 'hello')), TokenUsage(10, 5, 15), ResponseFinished('stop'))
        self.ctx.llm.register('mock', MockProvider([response], chunk_size=1))
        settled = []
        def observe(session, generation, update):
            if isinstance(update, GenerationFinished):
                settled.append((generation, update, session.events[update.event_seq]))
        self.ctx.on('session/generation', observe)
        await self.session.run('hi')
        generation, update, event = settled[0]
        record = event.to_dict()['data']
        self.assertEqual(event.type, 'assistant/message')
        self.assertEqual(record['generation_id'], generation)
        self.assertEqual((record['turn'], record['step']), (1, 1))
        self.assertEqual(record['message']['source'], {'kind': 'model', 'model': 'mock', 'provider': 'mock'})
        self.assertEqual(record['usage'], asdict(response.usage))
        self.assertEqual(record['finish'], asdict(response.finish))
        self.assertEqual(ResponseAccumulator.restore(record['stream']).response(), response)
        self.assertEqual(self.ctx.projection.view(self.session).items, (Message('user', 'hi'), *response.output))
        ids = [event.data['message']['id'] for event in self.session.events if 'message' in event.data]
        self.assertEqual(len(ids), len(set(ids)))
        await self.roundtrip()

    async def test_nonstream_response_does_not_invent_stream_records(self):
        class Provider:
            async def generate(self, request):
                return LlmResponse((Message('assistant', 'complete'),))
        self.ctx.llm.register('mock', Provider())
        await self.session.run('hi')
        event = next(e for e in self.session.events if e.type == 'assistant/message')
        self.assertEqual(event.data['stream'], ())
        self.assertEqual(self.ctx.projection.view(self.session).items[-1], Message('assistant', 'complete'))

    async def test_cancel_retains_safe_prefix_and_audits_unfinished_tool(self):
        started = asyncio.Event()
        class Provider:
            async def generate(self, request):
                request.on_update(ReasoningDelta('r', 0, 'think'))
                request.on_update(ItemFinished('r', 0, Reasoning('think', id='r', encrypted_content='secret')))
                request.on_update(TextDelta('m', 1, 'prefix'))
                request.on_update(ToolArgumentsDelta('t', 2, '{', 'c', 'echo'))
                request.on_update(TokenUsage(10, 3))
                started.set()
                await asyncio.Event().wait()
        self.ctx.llm.register('mock', Provider())
        task = asyncio.create_task(self.session.run('hi'))
        await started.wait()
        await self.session.loop.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        event = next(e for e in self.session.events if e.type == 'assistant/message')
        data = event.to_dict()['data']
        self.assertTrue(data['interrupted'])
        self.assertEqual(data['finish']['reason'], 'aborted')
        self.assertEqual(SessionEvent.from_dict(event.to_dict()).items,
                         (Reasoning('think'), Message('assistant', 'prefix')))
        self.assertTrue(any(isinstance(u, ToolArgumentsDelta) for _, u in ResponseAccumulator.expand(data['stream'])))
        self.assertFalse(any(e.type == 'tool/call' for e in self.session.events))
        await self.roundtrip()

    async def test_failure_retains_audit_stream_without_polluting_history(self):
        error = ValueError('transport failed')
        class Provider:
            async def generate(self, request):
                request.on_update(TextDelta('m', 0, 'not committed'))
                raise error
        self.ctx.llm.register('mock', Provider())
        with self.assertRaises(ValueError) as raised:
            await self.session.run('hi')
        self.assertIs(raised.exception, error)
        event = next(e for e in self.session.events if e.type == 'assistant/attempt')
        self.assertEqual(ResponseAccumulator.restore(event.data['stream']).response().output,
                         (Message('assistant', 'not committed'),))
        self.assertEqual(self.ctx.projection.view(self.session).items, (Message('user', 'hi'),))
        await self.roundtrip()

    async def test_cancel_without_visible_prefix_records_attempt(self):
        started = asyncio.Event()
        class Provider:
            async def generate(self, request):
                request.on_update(TextDelta('m', 0, '  '))
                request.on_update(ToolArgumentsDelta('t', 1, '{', 'c', 'echo'))
                started.set()
                await asyncio.Event().wait()
        self.ctx.llm.register('mock', Provider())
        task = asyncio.create_task(self.session.run('hi'))
        await started.wait()
        await self.session.loop.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        self.assertEqual(sum(e.type == 'assistant/attempt' for e in self.session.events), 1)
        self.assertEqual(self.ctx.projection.view(self.session).items, (Message('user', 'hi'),))

    async def test_system_prompt_replacement_clear_and_existing_history(self):
        append_item(self.session, Message('user', 'old'))
        provider = MockProvider([LlmResponse((Message('assistant', 'ok'),))] * 4)
        self.ctx.llm.register('mock', provider)
        first = self.ctx.system_prompt.section(PromptSection('identity', 'first'))
        await self.session.run('one')
        await self.session.run('two')
        first.close()
        second = self.ctx.system_prompt.section(PromptSection('identity', 'second'))
        await self.session.run('three')
        second.close()
        await self.session.run('four')
        self.assertEqual(sum(e.type == 'system/message' for e in self.session.events), 3)
        self.assertEqual(provider.requests[0].input[:2], (Message('system', 'first'), Message('user', 'old')))
        self.assertEqual(provider.requests[2].input[0], Message('system', 'second'))
        self.assertEqual(provider.requests[3].input[0], Message('user', 'old'))
        self.assertTrue(all(request.instructions == '' for request in provider.requests))
        await self.roundtrip()

    async def test_tool_links_and_cancelled_remaining_batch_resume_safely(self):
        started, stopped = asyncio.Event(), asyncio.Event()
        invoked = []
        async def echo(args):
            invoked.append(1)
            started.set()
            try:
                await asyncio.Event().wait()
            finally:
                stopped.set()
        self.ctx.tools.register(ToolDefinition('echo', 'echo', {'type': 'object'}, echo))
        calls = (FunctionCall('c1', 'echo', '{}'), FunctionCall('c2', 'echo', '{}'))
        self.ctx.llm.register('mock', MockProvider([LlmResponse(calls), LlmResponse((Message('assistant', 'resumed'),))]))
        task = asyncio.create_task(self.session.run('hi'))
        await started.wait()
        await self.session.loop.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        self.assertTrue(stopped.is_set())
        self.assertEqual(invoked, [1])
        requests = [e for e in self.session.events if e.type == 'tool/call']
        results = [e for e in self.session.events if e.type == 'tool/result']
        self.assertEqual([e.data['error']['code'] for e in results], ['ABORTED', 'ABORTED_BEFORE_DISPATCH'])
        for call, result in zip(requests, results):
            self.assertEqual(result.data['call_seq'], call.seq)
            self.assertEqual(result.data['message']['source']['call_id'], call.data['call_id'])
            self.assertEqual(self.session.events[call.data['assistant_seq']].type, 'assistant/message')
        self.assertEqual(self.ctx.projection.view(self.session).items[1:3], calls)
        await self.roundtrip()
        await self.session.run('again')

    async def test_cancel_at_settlement_never_invokes_tool(self):
        invoked = []
        self.ctx.tools.register(ToolDefinition('echo', 'echo', {'type': 'object'}, lambda args: invoked.append(1) or 'ok'))
        self.ctx.llm.register('mock', MockProvider([LlmResponse((FunctionCall('c', 'echo', '{}'),))]))
        def cancel(session, generation, update):
            if isinstance(update, GenerationFinished):
                asyncio.current_task().cancel()
        self.ctx.on('session/generation', cancel)
        with self.assertRaises(asyncio.CancelledError):
            await self.session.run('hi')
        self.assertEqual(invoked, [])
        result = next(e for e in self.session.events if e.type == 'tool/result')
        self.assertEqual(result.data['error']['code'], 'ABORTED_BEFORE_DISPATCH')

    async def test_commit_failure_is_abandoned_without_second_settlement(self):
        self.ctx.llm.register('mock', MockProvider([LlmResponse((Message('assistant', 'ok'),))]))
        original = self.session.append
        attempts, ended = [], []
        def append(kind, data=None):
            if getattr(kind, 'type', kind) in ('assistant/message', 'assistant/attempt'):
                attempts.append(getattr(kind, 'type', kind))
                raise ValueError('write failed')
            return original(kind, data)
        self.session.append = append
        self.ctx.on('session/generation', lambda s, g, u: ended.append(u) if isinstance(u, GenerationFinished) else None)
        with self.assertRaisesRegex(ValueError, 'write failed'):
            await self.session.run('hi')
        self.assertEqual(attempts, ['assistant/message'])
        self.assertEqual(len(ended), 1)
        self.assertIsNone(ended[0].event_seq)
        self.assertEqual(ended[0].status, 'failed')

    async def test_invalid_record_links_and_duplicate_ids_rejected_atomically(self):
        self.ctx.llm.register('mock', MockProvider([LlmResponse((FunctionCall('c', 'missing', '{}'),))]))
        await self.session.run('hi', max_steps=1)
        assistant = next(e for e in self.session.events if e.type == 'assistant/message')
        call = next(e for e in self.session.events if e.type == 'tool/call')
        result = next(e for e in self.session.events if e.type == 'tool/result')
        invalid = [(assistant.type, assistant.to_dict()['data']), (call.type, call.to_dict()['data']),
                   (result.type, result.to_dict()['data'])]
        changed = call.to_dict()['data']; changed['assistant_seq'] = 999
        invalid.append(('tool/call', changed))
        changed = call.to_dict()['data']; changed['step'] = 2
        invalid.append(('tool/call', changed))
        changed = assistant.to_dict()['data']; changed['generation_id'] = 'new'; changed['message']['id'] = 'new'
        changed['interrupted'] = True; changed['finish']['reason'] = 'aborted'
        invalid.append(('assistant/message', changed))
        seq = self.session.seq
        for kind, data in invalid:
            with self.subTest(kind=kind, data=data), self.assertRaises((TypeError, ValueError)):
                self.session.append(kind, data)
            self.assertEqual(self.session.seq, seq)
        # A valid envelope with a corrupt reference fails before publishing a restored session.
        events = [e.to_dict() for e in self.session.events]
        events[call.seq]['data']['assistant_seq'] = 999
        with self.assertRaises(ValueError):
            self.ctx.sessions.create('corrupt', events=[Event.from_dict(e) for e in events], provider='mock', model='mock')
        self.assertIsNone(self.ctx.sessions.get('corrupt'))

    async def test_provider_error_finish_is_retained_in_audit_and_notification(self):
        class Provider:
            async def generate(self, request):
                request.on_update(ResponseFinished('error', 'provider error'))
                raise ValueError('failed')
        self.ctx.llm.register('mock', Provider())
        updates = []
        self.ctx.on('session/generation', lambda s, g, u: updates.append(u))
        with self.assertRaises(ValueError):
            await self.session.run('hi')
        self.assertEqual(updates[-1].reason, 'error')
        self.assertEqual(self.session.events[updates[-1].event_seq].type, 'assistant/attempt')

    async def test_closed_session_abandons_settlement(self):
        started = asyncio.Event()
        class Provider:
            async def generate(self, request):
                request.on_update(TextDelta('m', 0, 'prefix'))
                started.set()
                await asyncio.Event().wait()
        self.ctx.llm.register('mock', Provider())
        updates = []
        self.ctx.on('session/generation', lambda s, g, u: updates.append(u))
        task = asyncio.create_task(self.session.run('hi'))
        await started.wait()
        seq = self.session.seq
        await self.session.aclose()
        with self.assertRaises(asyncio.CancelledError):
            await task
        self.assertEqual(self.session.seq, seq)
        self.assertIsNone(updates[-1].event_seq)

    async def test_reject_unsafe_interrupted_or_failed_messages(self):
        cases = [
            ((FunctionCall('c', 'echo', '{}'),), 'aborted', True),
            ((Message('assistant', ' '),), 'aborted', True),
            ((Reasoning('text', id='opaque-id'),), 'aborted', True),
            ((Message('assistant', 'text'),), 'stop', True),
            ((Message('assistant', 'text'),), 'aborted', False),
            ((Message('assistant', 'text'),), 'error', False),
            ((FunctionCall('c', 'echo', '{}'),), 'max-tokens', False),
        ]
        for items, reason, interrupted in cases:
            with self.subTest(items=items, reason=reason), self.assertRaises(ValueError):
                self.session.append(AssistantMessageEvent(items=items, model='mock', generation_id='g',
                    finish=ResponseFinished(reason), interrupted=interrupted))
            self.assertEqual([event.type for event in self.session.events], ['model/selected'])

    async def test_message_snapshot_and_schema_validation(self):
        source = {'kind': 'user'}
        message = MessageEvent(role='user', items=(Message('user', 'hi'),), attribution=source)
        source['kind'] = 'model'
        self.assertEqual(message.attribution['kind'], 'user')
        for role, items, source in [
            ('user', (), {'kind': 'user'}),
            ('user', (Message('assistant', 'hi'),), {'kind': 'user'}),
            ('assistant', (), {'kind': 'model'}),
            ('tool', (FunctionCallOutput('c', 'ok'),), {'kind': 'tool', 'call_id': 'wrong'}),
        ]:
            with self.subTest(role=role), self.assertRaises(ValueError):
                MessageEvent(role=role, items=items, attribution=source)
        payload = message.to_dict()['data']
        self.session.append('user/message', payload)
        payload['message']['items'][0]['content'] = 'changed'
        self.assertEqual(self.ctx.projection.view(self.session).items, (Message('user', 'hi'),))
