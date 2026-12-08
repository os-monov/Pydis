"""Offline HTTP contracts and provider ownership."""
import asyncio
import importlib.util
import json
import unittest
from unittest.mock import patch

from pydis.harness import Harness
from pydis.plugins import LlmRuntime
from pydis.plugins.llm import LlmRequest
from pydis.plugins.llm.schema import ToolSchema
from pydis.plugins.sessions import Message, FunctionCall, FunctionCallOutput

AVAILABLE = importlib.util.find_spec('httpx') is not None
if AVAILABLE:
    import httpx
    from pydis.plugins.openrouter import OpenRouter, OpenRouterSettings, OpenRouterError
    from pydis.plugins.ramp_router import RampRouter, RampRouterSettings, RampRouterError


def completed(*items):
    return {'status': 'completed', 'output': list(items)}


@unittest.skipUnless(AVAILABLE, 'requires openrouter extra')
class OpenRouterTests(unittest.IsolatedAsyncioTestCase):
    if AVAILABLE:
        provider_class = OpenRouter
        settings_class = OpenRouterSettings
        error_class = OpenRouterError
    provider_name = 'openrouter'
    endpoint = 'https://openrouter.ai/api/v1/responses'

    async def build(self, handler):
        client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
        with patch('pydis.plugins.llm.responses.provider.httpx.AsyncClient', return_value=client) as factory:
            app = await (Harness().plugin(LlmRuntime).plugin(self.provider_class, {
                'model': 'test/model', 'api_key': 'secret-test-key',
            }).build())
        self.addAsyncCleanup(app.aclose)
        self.assertEqual(factory.call_args.kwargs['headers']['Authorization'], 'Bearer secret-test-key')
        return app, client

    async def test_registered_provider_routes_different_model_ids(self):
        models = []
        def handler(request):
            models.append(json.loads(request.content)['model'])
            return httpx.Response(200, json=completed())
        app, _ = await self.build(handler)
        await app.ctx.llm.generate(provider=self.provider_name, model='first/model', input=())
        await app.ctx.llm.generate(provider=self.provider_name, model='second/model', input=())
        self.assertEqual(models, ['first/model', 'second/model'])

    async def test_request_and_text_tool_response(self):
        received = []
        def handler(request):
            received.append(json.loads(request.content))
            self.assertEqual(str(request.url), self.endpoint)
            return httpx.Response(200, json=completed(
                {'type': 'message', 'role': 'assistant', 'content': [
                    {'type': 'output_text', 'text': 'Hello '}, {'type': 'output_text', 'text': 'world'}]},
                {'type': 'function_call', 'call_id': 'c2', 'name': 'echo', 'arguments': '{}'},
            ))
        app, client = await self.build(handler)
        history = (Message('user', 'hi'), FunctionCall('c1', 'echo', '{}'), FunctionCallOutput('c1', 'ok'))
        response = await app.ctx.llm.generate(provider=self.provider_name, model='test/model', input=history, instructions='Be brief',
                                            tools=(ToolSchema('echo', 'Echo', {'type': 'object'}),))
        self.assertEqual(response.output, (Message('assistant', 'Hello world'), FunctionCall('c2', 'echo', '{}')))
        self.assertEqual(received[0]['input'], [item.to_dict() for item in history])
        self.assertEqual(received[0]['instructions'], 'Be brief')
        self.assertFalse(received[0]['stream'])
        self.assertFalse(received[0]['store'])
        self.assertEqual(received[0]['tools'][0]['name'], 'echo')
        await app.aclose()
        self.assertTrue(client.is_closed)

    async def test_errors_do_not_expose_response_payloads(self):
        for code, body in [(401, {'error': 'secret-test-key'}), (200, {'status': 'incomplete'}),
                           (200, completed({'type': 'reasoning'})), (200, completed({'type': 'message'}))]:
            with self.subTest(code=code, body=body):
                app, _ = await self.build(lambda request: httpx.Response(code, json=body))
                with self.assertRaises(self.error_class) as error:
                    await app.ctx.llm.generate(provider=self.provider_name, model='test/model', input=())
                self.assertNotIn('secret-test-key', str(error.exception))
                await app.aclose()

    async def test_timeout_and_invalid_json(self):
        async def timeout(request):
            raise httpx.ReadTimeout('secret-test-key')
        for handler in [timeout, lambda request: httpx.Response(200, content=b'not json')]:
            app, _ = await self.build(handler)
            with self.assertRaises(self.error_class) as error:
                await app.ctx.llm.generate(provider=self.provider_name, model='test/model', input=())
            self.assertNotIn('secret-test-key', str(error.exception))
            await app.aclose()

    async def test_shutdown_cancels_request_before_closing_client(self):
        started, stopped = asyncio.Event(), asyncio.Event()
        async def handler(request):
            started.set()
            try:
                await asyncio.Event().wait()
            finally:
                self.assertFalse(client.is_closed)
                stopped.set()
        app, client = await self.build(handler)
        task = asyncio.create_task(app.ctx.llm.generate(provider=self.provider_name, model='test/model', input=()))
        await started.wait()
        await app.aclose()
        with self.assertRaises(asyncio.CancelledError):
            await task
        self.assertTrue(stopped.is_set())
        self.assertTrue(client.is_closed)

    def test_settings_and_unsupported_output(self):
        self.assertNotIn('private-key', repr(self.settings_class('private-key', 'test/model')))
        for values in ({}, {'api_key': 'key', 'model': ''}, {'api_key': 'key', 'model': 'model', 'timeout': float('inf')}):
            with self.assertRaises(ValueError):
                self.settings_class.from_mapping(values)
        with self.assertRaises(self.error_class):
            self.provider_class.parse(completed({'type': 'message', 'role': 'assistant', 'content': [{'type': 'refusal'}]}))

    async def test_default_harness_end_to_end_with_mock_http(self):
        from pydis.harness.default import default
        client = httpx.AsyncClient(transport=httpx.MockTransport(lambda request: httpx.Response(200, json=completed(
            {'type': 'message', 'role': 'assistant', 'content': [{'type': 'output_text', 'text': 'Hello'}]},
        ))))
        with patch('pydis.plugins.llm.responses.provider.httpx.AsyncClient', return_value=client):
            app = await default(self.settings_class('test-key', 'test/model')).build()
        try:
            session = app.sessions.create('local', provider=self.provider_name, model='test/model')
            result = await session.run('Hi')
            self.assertEqual(result.output, (Message('assistant', 'Hello'),))
            self.assertEqual(session.events[-1].data['status'], 'completed')
        finally:
            await app.aclose()
        self.assertTrue(client.is_closed)

    async def test_stream_interleaved_items_and_split_sse_frames(self):
        from pydis.plugins.llm import TextDelta, ToolArgumentsDelta
        updates = []
        output = [
            {'id': 'tool', 'type': 'function_call', 'call_id': 'c1', 'name': 'echo', 'arguments': '{"x":1}'},
            {'id': 'text', 'type': 'message', 'role': 'assistant', 'content': [{'type': 'output_text', 'text': 'Héllo'}]},
        ]
        events = [
            {'type': 'response.function_call_arguments.delta', 'item_id': 'tool', 'output_index': 0, 'delta': '{"x":'},
            {'type': 'response.output_text.delta', 'item_id': 'text', 'output_index': 1, 'content_index': 0, 'delta': 'Hé'},
            {'type': 'response.function_call_arguments.delta', 'item_id': 'tool', 'output_index': 0, 'delta': '1}'},
            {'type': 'response.output_text.delta', 'item_id': 'text', 'output_index': 1, 'content_index': 0, 'delta': 'llo'},
            {'type': 'response.completed', 'response': completed(*output)},
        ]
        body = ': keepalive\r\n\r\n' + ''.join('event: ignored-name\r\ndata: ' + json.dumps(event, ensure_ascii=False) + '\r\n\r\n' for event in events)
        class Stream(httpx.AsyncByteStream):
            closed = False
            async def __aiter__(self):
                data = body.encode()
                for index in range(0, len(data), 7):
                    yield data[index:index + 7]
            async def aclose(self):
                self.closed = True
        stream = Stream()
        def handler(request):
            self.assertTrue(json.loads(request.content)['stream'])
            return httpx.Response(200, headers={'content-type': 'text/event-stream'}, stream=stream)
        app, _ = await self.build(handler)
        response = await app.ctx.llm.generate(provider=self.provider_name, model='test/model', input=(), on_update=updates.append)
        self.assertEqual(response.output, (FunctionCall('c1', 'echo', '{"x":1}'), Message('assistant', 'Héllo')))
        self.assertEqual([update for update in updates if isinstance(update, (TextDelta, ToolArgumentsDelta))], [ToolArgumentsDelta('tool', 0, '{"x":'), TextDelta('text', 1, 'Hé'),
                                  ToolArgumentsDelta('tool', 0, '1}'), TextDelta('text', 1, 'llo')])
        self.assertTrue(stream.closed)

    async def test_stream_requires_completion_and_matching_snapshot(self):
        delta = {'type': 'response.output_text.delta', 'item_id': 'm1', 'output_index': 0,
                 'content_index': 0, 'delta': 'partial'}
        end = {'type': 'response.completed', 'response': completed(
            {'type': 'message', 'id': 'm1', 'role': 'assistant',
             'content': [{'type': 'output_text', 'text': 'different'}]},
        )}
        for tail in ['', 'data: [DONE]\n\n', 'data: {bad json}\n\n',
                     'data: ' + json.dumps(end) + '\n\n',
                     'data: {"type":"response.failed","response":{"error":"secret-key"}}\n\n',
                     'data: {"type":"response.incomplete"}\n\n']:
            with self.subTest(tail=tail):
                body = 'data: ' + json.dumps(delta) + '\n\n' + tail
                app, _ = await self.build(lambda request: httpx.Response(200, text=body,
                                           headers={'content-type': 'text/event-stream'}))
                updates = []
                with self.assertRaises(self.error_class) as error:
                    await app.ctx.llm.generate(provider=self.provider_name, model='test/model', input=(), on_update=updates.append)
                self.assertEqual(len(updates), 1)
                self.assertNotIn('secret-key', str(error.exception))
                await app.aclose()

    async def test_cancelling_stream_closes_transport(self):
        started = asyncio.Event()
        class Stream(httpx.AsyncByteStream):
            closed = False
            async def __aiter__(self):
                yield b'data: {"type":"response.output_text.delta","item_id":"m","output_index":0,"content_index":0,"delta":"Hi"}\n\n'
                await asyncio.Event().wait()
            async def aclose(self):
                self.closed = True
        stream = Stream()
        app, client = await self.build(lambda request: httpx.Response(200, stream=stream,
                                      headers={'content-type': 'text/event-stream'}))
        task = asyncio.create_task(app.ctx.llm.generate(provider=self.provider_name, model='test/model', input=(), on_update=lambda update: started.set()))
        await started.wait()
        await app.aclose()
        with self.assertRaises(asyncio.CancelledError):
            await task
        self.assertTrue(stream.closed)
        self.assertTrue(client.is_closed)

    async def test_partial_tool_call_never_executes_or_enters_history(self):
        from pydis.harness.default import default
        from pydis.plugins.tools import ToolDefinition
        body = 'data: {"type":"response.function_call_arguments.delta","item_id":"t","output_index":0,"delta":"{\\"x\\":"}\n\n'
        client = httpx.AsyncClient(transport=httpx.MockTransport(lambda request: httpx.Response(
            200, text=body, headers={'content-type': 'text/event-stream'})))
        with patch('pydis.plugins.llm.responses.provider.httpx.AsyncClient', return_value=client):
            app = await default(self.settings_class('test-key', 'test/model')).build()
        self.addAsyncCleanup(app.aclose)
        calls = []
        app.ctx.tools.register(ToolDefinition('echo', '', {'type': 'object'}, lambda args: calls.append(args)))
        session = app.sessions.create(provider=self.provider_name, model='test/model')
        with self.assertRaises(self.error_class):
            await session.run('Hi')
        self.assertEqual(calls, [])
        self.assertEqual(app.ctx.projection.view(session).items, (Message('user', 'Hi'),))

    async def test_stream_callback_failure_preserves_original_exception(self):
        body = 'data: {"type":"response.output_text.delta","item_id":"m","output_index":0,"content_index":0,"delta":"Hi"}\n\n'
        app, _ = await self.build(lambda request: httpx.Response(200, text=body,
                                  headers={'content-type': 'text/event-stream'}))
        error = ValueError('consumer failed')
        def fail(update):
            raise error
        with self.assertRaises(ValueError) as raised:
            await app.ctx.llm.generate(provider=self.provider_name, model='test/model', input=(), on_update=fail)
        self.assertIs(raised.exception, error)

    async def test_reasoning_usage_boundaries_and_accumulation(self):
        from pydis.plugins.llm import ResponseAccumulator, ResponseFinished, TokenUsage
        from pydis.plugins.sessions import Reasoning
        reasoning = {'type': 'reasoning', 'id': 'r', 'content': [{'type': 'reasoning_text', 'text': 'Think'}],
                     'summary': [{'type': 'summary_text', 'text': 'Brief'}], 'encrypted_content': 'opaque'}
        message = {'type': 'message', 'id': 'm', 'role': 'assistant', 'content': [{'type': 'output_text', 'text': 'Hi'}]}
        final = {**completed(reasoning, message), 'usage': {
            'input_tokens': 100, 'output_tokens': 20, 'total_tokens': 120,
            'input_tokens_details': {'cached_tokens': 30, 'cache_write_tokens': 10},
            'output_tokens_details': {'reasoning_tokens': 5},
        }}
        frames = [
            {'type': 'response.output_item.added', 'output_index': 0, 'item': {'type': 'reasoning', 'id': 'r'}},
            {'type': 'response.reasoning_text.delta', 'item_id': 'r', 'output_index': 0, 'content_index': 0, 'delta': 'Think'},
            {'type': 'response.reasoning_summary_text.delta', 'item_id': 'r', 'output_index': 0, 'summary_index': 0, 'delta': 'Brief'},
            {'type': 'response.output_item.done', 'output_index': 0, 'item': reasoning},
            {'type': 'response.output_text.delta', 'item_id': 'm', 'output_index': 1, 'content_index': 0, 'delta': 'Hi'},
            {'type': 'response.completed', 'response': final},
        ]
        payload = ''.join('data: ' + json.dumps(frame) + '\n\n' for frame in frames)
        app, _ = await self.build(lambda request: httpx.Response(200, text=payload, headers={'content-type': 'text/event-stream'}))
        stream = ResponseAccumulator()
        result = await app.ctx.llm.generate(provider=self.provider_name, model='test/model', input=(), on_update=stream.push)
        self.assertEqual(result.output, (Reasoning('Think', 'Brief', 'r', 'opaque'), Message('assistant', 'Hi')))
        self.assertEqual(result.usage, TokenUsage(60, 20, 120, 30, 10, 5))
        self.assertEqual(result.finish, ResponseFinished())
        self.assertEqual(stream.response(), result)
        self.assertEqual(ResponseAccumulator.restore(stream.snapshot()).response(), result)
        self.assertEqual(self.provider_class.parse(final), result)

    async def test_token_limit_retains_text_and_excludes_tool_arguments(self):
        from pydis.plugins.llm import ResponseAccumulator, ResponseFinished
        final = {'status': 'incomplete', 'incomplete_details': {'reason': 'max_output_tokens'}, 'output': [
            {'id': 'm', 'type': 'message', 'role': 'assistant', 'status': 'incomplete',
             'content': [{'type': 'output_text', 'text': 'prefix'}]},
            {'id': 't', 'type': 'function_call', 'status': 'incomplete', 'arguments': '{"path":'},
        ]}
        frames = [
            {'type': 'response.output_text.delta', 'item_id': 'm', 'output_index': 0, 'content_index': 0, 'delta': 'prefix'},
            {'type': 'response.function_call_arguments.delta', 'item_id': 't', 'output_index': 1, 'delta': '{"path":'},
            {'type': 'response.incomplete', 'response': final},
        ]
        payload = ''.join('data: ' + json.dumps(frame) + '\n\n' for frame in frames)
        app, _ = await self.build(lambda request: httpx.Response(200, text=payload, headers={'content-type': 'text/event-stream'}))
        stream = ResponseAccumulator()
        result = await app.ctx.llm.generate(provider=self.provider_name, model='test/model', input=(), on_update=stream.push)
        self.assertEqual(result.output, (Message('assistant', 'prefix'),))
        self.assertEqual(result.finish, ResponseFinished('max-tokens'))
        self.assertEqual(stream.response(), result)
        self.assertTrue(any(record['update']['type'] == 'ToolArgumentsDelta' for record in stream.snapshot()))

    async def test_terminal_callback_error_is_not_wrapped(self):
        from pydis.plugins.llm import ResponseFinished
        payload = 'data: ' + json.dumps({'type': 'response.completed', 'response': completed()}) + '\n\n'
        app, _ = await self.build(lambda request: httpx.Response(200, text=payload, headers={'content-type': 'text/event-stream'}))
        expected = ValueError('callback failed')
        def observe(update):
            if isinstance(update, ResponseFinished):
                raise expected
        with self.assertRaises(ValueError) as raised:
            await app.ctx.llm.generate(provider=self.provider_name, model='test/model', input=(), on_update=observe)
        self.assertIs(raised.exception, expected)

    def test_usage_validation_and_inconsistent_total(self):
        for usage in ({'input_tokens': True, 'output_tokens': 1},
                      {'input_tokens': 5, 'output_tokens': 1, 'input_tokens_details': {'cached_tokens': 6}},
                      {'input_tokens': 5, 'output_tokens': 1, 'input_tokens_details': []}):
            with self.assertRaises(ValueError):
                self.provider_class.parse({**completed(), 'usage': usage})
        result = self.provider_class.parse({**completed(), 'usage': {'input_tokens': 5, 'output_tokens': 1, 'total_tokens': 20}})
        self.assertIsNone(result.usage.total_tokens)

    async def test_reasoning_request_does_not_replay_unattributed_provider_state(self):
        from pydis.plugins.sessions import Reasoning
        received = []
        def handler(request):
            received.append(json.loads(request.content))
            return httpx.Response(200, json=completed())
        app, _ = await self.build(handler)
        item = Reasoning('thinking', 'summary', 'provider-id', 'opaque-state')
        await app.ctx.llm.generate(provider=self.provider_name, model='test/model', input=(item,))
        sent = received[0]['input'][0]
        self.assertNotIn('id', sent)
        self.assertNotIn('encrypted_content', sent)
        self.assertEqual(sent['summary'][0]['text'], 'summary')
        self.assertEqual(item.encrypted_content, 'opaque-state')


@unittest.skipUnless(AVAILABLE, 'requires ramp-router extra')
class RampRouterTests(OpenRouterTests):
    if AVAILABLE:
        provider_class = RampRouter
        settings_class = RampRouterSettings
        error_class = RampRouterError
    provider_name = 'ramp-router'
    endpoint = 'https://api.router.com/v1/responses'
