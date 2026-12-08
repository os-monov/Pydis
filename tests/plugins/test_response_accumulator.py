"""Assembly, replay, and executable-source differentials for model streams."""
import asyncio
import json
from pathlib import Path
import unittest

from pydis.plugins.llm import (
    ItemFinished, ItemStarted, ResponseFinished, LlmResponse, MockProvider, ReasoningDelta,
    ResponseAccumulator, ResponseUpdate, TextDelta, TokenUsage, ToolArgumentsDelta,
)
from pydis.plugins.sessions import AssistantMessageEvent, SessionEvent, ConversationItem, FunctionCall, Message, Reasoning
from tests.plugins.test_loops import harness
from pydis.plugins.events import Event
from pydis.plugins.projections import ConversationView


class AccumulatorTests(unittest.TestCase):
    def test_update_base_and_replay_discriminators(self):
        updates = [ItemStarted('m', 0, 'message'), TextDelta('m', 0, 'hi'),
                   ItemFinished('m', 0, Message('assistant', 'hi')),
                   TokenUsage(1, 2), ResponseFinished(reason='stop')]
        stream = ResponseAccumulator()
        for update in updates:
            self.assertIsInstance(update, ResponseUpdate)
            stream.push(update, time=1)
        self.assertEqual([r['update']['type'] for r in stream.snapshot()],
                         ['ItemStarted', 'TextDelta', 'ItemFinished', 'TokenUsage', 'ResponseFinished'])
        self.assertEqual(ResponseAccumulator.restore(stream.snapshot()).response(), stream.response())
        before = stream.snapshot()
        class CustomUpdate(ResponseUpdate):
            pass
        for update in (object(), CustomUpdate()):
            with self.assertRaises(TypeError):
                stream.push(update)
            self.assertEqual(stream.snapshot(), before)

    def test_interleaving_order_completion_and_exact_replay(self):
        updates = [
            ItemStarted('r', 5, 'reasoning'), ReasoningDelta('r', 5, 'Think'),
            TextDelta('m', 0, 'Hel'), ReasoningDelta('r', 5, ' carefully'),
            TextDelta('m', 0, 'lo'), TextDelta('m', 0, '!'),
            ItemFinished('m', 0, Message('assistant', 'Hello!')),
            TextDelta('m', 0, 'ignored'),  # closed block stays authoritative; audit retains straggler
            ItemFinished('m', 0, Message('assistant', 'ignored too')),
            TokenUsage(12, 3, 20, 5), ResponseFinished(),
        ]
        stream = ResponseAccumulator()
        for index, update in enumerate(updates):
            stream.push(update, time=100 - index)  # wall clock is allowed to move backwards
        result = stream.response()
        self.assertEqual(result.output, (Reasoning('Think carefully'), Message('assistant', 'Hello!')))
        self.assertEqual(result.usage, TokenUsage(12, 3, 20, 5))
        records = json.loads(json.dumps(stream.snapshot()))
        self.assertEqual(ResponseAccumulator.expand(records), tuple((100-i, x) for i, x in enumerate(updates)))
        self.assertEqual(ResponseAccumulator.restore(records).response(), result)
        records[0]['update']['kind'] = 'bad'
        self.assertEqual(stream.snapshot()[0]['update']['kind'], 'reasoning')

    def test_partial_tools_never_enter_interrupted_or_limited_output(self):
        stream = ResponseAccumulator()
        stream.push(ReasoningDelta('r', 0, 'why'))
        stream.push(TextDelta('m', 1, 'working'))
        stream.push(ToolArgumentsDelta('t', 2, '{"path":', 'call-1', 'edit'))
        with self.assertRaisesRegex(ValueError, 'not completed'):
            stream.response()
        interrupted = stream.response(interrupted=True)
        self.assertEqual(interrupted.output, (Reasoning('why'), Message('assistant', 'working')))
        self.assertEqual(interrupted.finish, ResponseFinished('aborted'))
        stream.push(ResponseFinished('max-tokens'))
        self.assertEqual(stream.response().output, interrupted.output)
        self.assertEqual(len(ResponseAccumulator.expand(stream.snapshot())), 4)
        stream.push(ResponseFinished('error', 'failed'))
        self.assertEqual(stream.response().output, ())

    def test_closed_tools_still_excluded_on_interrupt_and_limit(self):
        stream = ResponseAccumulator()
        stream.push(TextDelta('blank', 0, '  '))
        stream.push(ItemFinished('tool', 1, FunctionCall('c', 'edit', '{}')))
        self.assertEqual(stream.response(interrupted=True).output, ())
        stream.push(ResponseFinished('max-tokens'))
        self.assertEqual(stream.response().output, (Message('assistant', '  '),))

    def test_reasoning_roundtrip_preserves_summary_and_opaque_replay(self):
        item = Reasoning('raw', 'summary', 'reason-1', 'opaque')
        self.assertEqual(ConversationItem.parse(item.to_dict()), item)
        stream = ResponseAccumulator()
        stream.push(ReasoningDelta('r', 0, 'raw'))
        stream.push(ReasoningDelta('r', 0, 'summary', summary=True))
        stream.push(ItemFinished('r', 0, item))
        self.assertEqual(ResponseAccumulator.restore(stream.snapshot()).response().output, (item,))
        with self.assertRaises(ValueError):
            ConversationItem.parse({'type': 'reasoning', 'summary': [{'type': 'image', 'text': 'no'}]})

    def test_identity_errors_do_not_append_records(self):
        stream = ResponseAccumulator()
        stream.push(TextDelta('m', 0, 'hello'), time=1)
        before = stream.snapshot()
        for update in (TextDelta('other', 0, 'bad'), TextDelta('m', 1, 'bad'), ReasoningDelta('m', 0, 'bad')):
            with self.assertRaises(ValueError):
                stream.push(update)
            self.assertEqual(stream.snapshot(), before)
        with self.assertRaises(ValueError):
            stream.push(TextDelta('m', 0, 'bad'), time=True)
        self.assertEqual(stream.snapshot(), before)

    def test_invalid_record_boundaries_and_metadata(self):
        update = ResponseAccumulator.encode(TextDelta('m', 0, 'hello'))
        header = {k: v for k, v in update.items() if k != 'text'}
        invalid = [
            {'time': 1, 'update': update},
            {'time0': 1, 'update': header, 'dt': [], 'texts': []},
            {'time0': 1, 'update': header, 'dt': [1], 'texts': ['hello']},
            {'time0': True, 'update': header, 'dt': [], 'texts': ['hello']},
            {'time0': 2**53-1, 'update': header, 'dt': [1], 'texts': ['a', 'b']},
            {'time0': 0, 'update': header, 'dt': [True], 'texts': ['a', 'b']},
            {'time': 1, 'update': {'type': 'ResponseFinished', 'reason': 'unknown', 'detail': None}},
        ]
        for record in invalid:
            with self.subTest(record=record), self.assertRaises((ValueError, TypeError)):
                ResponseAccumulator.expand([record])
        for value in (True, -1, 1.5, 2**53):
            with self.assertRaises(ValueError):
                TokenUsage(value, 1)

    def test_delta_only_tools_require_finish_and_metadata(self):
        stream = ResponseAccumulator()
        stream.push(ToolArgumentsDelta('tool', 0, '{', 'c1', 'echo'), time=1)
        stream.push(ToolArgumentsDelta('tool', 0, '}'), time=2)
        stream.push(ResponseFinished('tool-calls'), time=3)
        self.assertEqual(stream.response().output, (FunctionCall('c1', 'echo', '{}'),))
        missing = ResponseAccumulator()
        missing.push(ToolArgumentsDelta('tool', 0, '{}'))
        missing.push(ResponseFinished('tool-calls'))
        with self.assertRaises(ValueError):
            missing.response()

    def test_large_clock_gaps_split_runs_without_losing_timestamps(self):
        stream = ResponseAccumulator()
        stream.push(TextDelta('m', 0, 'a'), time=-(2**53-1))
        stream.push(TextDelta('m', 0, 'b'), time=2**53-1)
        self.assertEqual(len(stream.snapshot()), 2)
        self.assertEqual(ResponseAccumulator.restore(stream.snapshot()).response(), stream.response())

    def test_pinned_benchmark_assembly_and_compaction(self):
        fixture = json.loads((Path(__file__).parents[1] / 'fixtures/stream_reference.json').read_text())
        self.assertEqual(fixture['revision'], '2e39e70496aa02986ca6a820c5d497e816b69d7e')
        def item(block):
            if block['type'] == 'text':
                return Message('assistant', block['text'])
            if block['type'] == 'reasoning':
                return Reasoning(block['text'])
            return FunctionCall(block['id'], block['name'], block['arguments'])
        def update(chunk):
            kind = chunk['type']
            index = chunk.get('index', 0)
            identity = f'item-{index}'
            if kind == 'block-start':
                return ItemStarted(identity, index, {'text': 'message', 'reasoning': 'reasoning', 'tool-call': 'function_call'}[chunk['blockType']])
            if kind == 'block-end':
                return ItemFinished(identity, index, item(chunk['block']))
            if kind == 'text-delta':
                return TextDelta(identity, index, chunk['text'])
            if kind == 'reasoning-delta':
                return ReasoningDelta(identity, index, chunk['text'])
            if kind == 'tool-call-delta':
                return ToolArgumentsDelta(identity, index, chunk['argumentsDelta'], chunk['id'], chunk.get('name'))
            if kind == 'usage':
                return TokenUsage(chunk['usage']['inputTokens'], chunk['usage']['outputTokens'])
            return ResponseFinished(chunk['reason']['kind'])
        for case in fixture['cases']:
            stream = ResponseAccumulator()
            expected_updates = tuple((case['time0'] + i, update(chunk)) for i, chunk in enumerate(case['chunks']))
            for time, chunk in expected_updates:
                stream.push(chunk, time=time)
            self.assertEqual(stream.response().output, tuple(item(block) for block in case['content']))
            self.assertEqual(ResponseAccumulator.expand(stream.snapshot()), expected_updates)
            # Schema differs intentionally (Responses item identities); packing boundaries and times must match.
            ours = stream.snapshot()
            self.assertEqual(len(ours), len(case['stream']))
            for actual, expected in zip(ours, case['stream']):
                if expected['type'] == 'chunk':
                    self.assertEqual(actual['time'], expected['time'])
                    self.assertEqual(ResponseAccumulator.decode(actual['update']), update(expected['chunk']))
                else:
                    self.assertEqual(actual['time0'], expected['time0'])
                    self.assertEqual(actual['dt'], expected['dt'])
                    self.assertEqual(actual['texts'], expected.get('texts', expected.get('args')))
            self.assertEqual(ResponseAccumulator.restore(ours).response(), stream.response())
            # The new durable envelope must project exactly the executed source's content.
            event = AssistantMessageEvent(turn=1, step=1, generation_id='reference', stream=ours,
                finish=stream.finish, items=stream.response().output, model='fixture', time=case['time0'])
            view = ConversationView()
            view.apply(SessionEvent.from_dict(event.to_dict()))
            self.assertEqual(view.items, tuple(item(block) for block in case['content']))



class AccumulatorIntegrationTests(unittest.IsolatedAsyncioTestCase):
    async def test_mock_metadata_and_live_replay_agree(self):
        expected = LlmResponse((Reasoning('think'), Message('assistant', 'hello'), FunctionCall('c', 'echo', '{}')),
                               TokenUsage(10, 5, 15), ResponseFinished('tool-calls'))
        app = await harness().build()
        self.addAsyncCleanup(app.aclose)
        app.ctx.llm.register('mock', MockProvider([expected], chunk_size=2))
        stream = ResponseAccumulator()
        result = await app.ctx.llm.generate(provider='mock', model='mock', input=(), on_update=stream.push)
        self.assertEqual(result, expected)
        self.assertEqual(stream.response(), result)
        self.assertEqual(ResponseAccumulator.restore(stream.snapshot()).response(), result)

    async def test_loop_reports_token_limit_and_does_not_dispatch_tools(self):
        app = await harness().build()
        self.addAsyncCleanup(app.aclose)
        app.ctx.llm.register('mock', MockProvider([LlmResponse((Message('assistant', 'prefix'), FunctionCall('c', 'must-not-run', '{}')), finish=ResponseFinished('max-tokens'))]))
        session = app.sessions.create(provider='mock', model='mock')
        result = await session.run('hi')
        self.assertEqual(result.status, 'max_tokens')
        self.assertEqual(session.events[-1].data['status'], 'max_tokens')
