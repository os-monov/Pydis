"""Model contracts, mock scripting, provider ownership, and cancellation."""
import asyncio
from dataclasses import FrozenInstanceError
import unittest

from pydis.core import Fiber
from pydis.harness import Harness
from pydis.plugins.llm import LlmRequest, LlmResponse, LlmRuntime, MockProvider
from pydis.plugins.sessions import FunctionCall, FunctionCallOutput, Message


class BlockingProvider:
    def __init__(self):
        self.started = asyncio.Event()
        self.stopped = asyncio.Event()

    async def generate(self, request):
        self.started.set()
        try:
            await asyncio.Event().wait()
        finally:
            self.stopped.set()


class LlmTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.harness = await Harness().plugin(LlmRuntime).build()
        self.addAsyncCleanup(self.harness.aclose)
        self.ctx = self.harness.ctx
        self.llm = self.ctx.llm

    async def test_mock_text_and_tool_calls_preserve_order_and_record_input(self):
        outputs = (LlmResponse((FunctionCall('c1', 'read', '{}'),)),
                   LlmResponse((Message('assistant', 'Hello'),)))
        provider = MockProvider(outputs)
        self.llm.register('mock', provider)
        items = [Message('user', 'Read')]
        first = await self.llm.generate(provider='mock', model='mock', input=items)
        items.append(FunctionCallOutput('c1', 'hello'))
        second = await self.llm.generate(provider='mock', model='mock', input=items)
        self.assertEqual((first, second), outputs)
        self.assertEqual(len(provider.requests[0].input), 1)
        self.assertEqual(len(provider.requests[1].input), 2)
        with self.assertRaisesRegex(RuntimeError, 'exhausted'):
            await self.llm.generate(provider='mock', model='mock', input=())

    async def test_errors_propagate_without_retry_or_losing_registration(self):
        error = ValueError('provider failed')
        provider = MockProvider([error, LlmResponse(())])
        self.llm.register('mock', provider)
        with self.assertRaises(ValueError) as caught:
            await self.llm.generate(provider='mock', model='mock', input=())
        self.assertIs(caught.exception, error)
        self.assertEqual((await self.llm.generate(provider='mock', model='mock', input=())).output, ())
        self.assertEqual(len(provider.requests), 2)

    async def test_unknown_model_duplicate_and_replacement(self):
        with self.assertRaises(KeyError):
            await self.llm.generate(provider='missing', model='missing', input=())
        provider = MockProvider([LlmResponse(())])
        registration = self.llm.register('mock', provider)
        with self.assertRaises(ValueError):
            self.llm.register('mock', provider)
        registration.close()
        await registration.closed()
        replacement = self.llm.register('mock', provider)
        registration.close()
        self.assertEqual((await self.llm.generate(provider='mock', model='mock', input=())).output, ())
        replacement.close()

    async def test_caller_cancellation_reaches_provider(self):
        provider = BlockingProvider()
        self.llm.register('blocking', provider)
        call = asyncio.create_task(self.llm.generate(provider='blocking', model='blocking', input=()))
        await provider.started.wait()
        call.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await call
        self.assertTrue(provider.stopped.is_set())

    async def test_unregister_cancels_and_joins_inflight_call(self):
        provider = BlockingProvider()
        registration = self.llm.register('blocking', provider)
        call = asyncio.create_task(self.llm.generate(provider='blocking', model='blocking', input=()))
        await provider.started.wait()
        registration.close()
        await registration.closed()
        with self.assertRaises(asyncio.CancelledError):
            await call
        self.assertTrue(provider.stopped.is_set())
        with self.assertRaises(KeyError):
            await self.llm.generate(provider='blocking', model='blocking', input=())

    async def test_caller_unload_cancels_request_but_keeps_provider(self):
        provider = BlockingProvider()
        registration = self.llm.register('blocking', provider)
        caller = self.ctx.extend(fiber=Fiber())
        caller.fiber.ctx = caller
        call = asyncio.create_task(caller.llm.generate(provider='blocking', model='blocking', input=()))
        await provider.started.wait()
        await caller.fiber.aclose()
        with self.assertRaises(asyncio.CancelledError):
            await call
        self.assertTrue(provider.stopped.is_set())
        self.assertTrue(registration.pending())

    async def test_provider_plugin_unload_removes_registration(self):
        class ProviderPlugin:
            requirements = ('llm',)
            def __init__(self, ctx):
                ctx.llm.register('owned', MockProvider([LlmResponse(())]))
        owner = self.ctx.plugin(ProviderPlugin)
        await owner.ready()
        await owner.aclose()
        with self.assertRaises(KeyError):
            await self.llm.generate(provider='owned', model='owned', input=())

    async def test_runtime_shutdown_cancels_calls_and_rejects_stale_view(self):
        provider = BlockingProvider()
        self.llm.register('blocking', provider)
        call = asyncio.create_task(self.llm.generate(provider='blocking', model='blocking', input=()))
        await provider.started.wait()
        runtime = next(iter(self.ctx.registry.get(LlmRuntime).fibers))
        await runtime.aclose()
        with self.assertRaises(asyncio.CancelledError):
            await call
        self.assertTrue(provider.stopped.is_set())
        with self.assertRaises(RuntimeError):
            self.llm.register('later', provider)
        with self.assertRaises(RuntimeError):
            await self.llm.generate(provider='blocking', model='blocking', input=())

    async def test_invalid_provider_results_fail_explicitly(self):
        class WrongResult:
            async def generate(self, request):
                return 'wrong'
        self.llm.register('wrong', WrongResult())
        with self.assertRaisesRegex(TypeError, 'LlmResponse'):
            await self.llm.generate(provider='wrong', model='wrong', input=())
        class SyncProvider:
            def generate(self, request):
                return LlmResponse(())
        self.llm.register('sync', SyncProvider())
        with self.assertRaises(TypeError):
            await self.llm.generate(provider='sync', model='sync', input=())

    async def test_input_is_snapshotted_before_provider_runs(self):
        gate = asyncio.Event()
        started = asyncio.Event()
        requests = []
        class Provider:
            async def generate(self, request):
                requests.append(request)
                started.set()
                await gate.wait()
                return LlmResponse(())
        self.llm.register('snapshot', Provider())
        items = [Message('user', 'original')]
        call = asyncio.create_task(self.llm.generate(provider='snapshot', model='snapshot', input=items))
        await started.wait()
        items.clear()
        gate.set()
        await call
        self.assertEqual(requests[0].input, (Message('user', 'original'),))

    async def test_concurrent_calls_keep_their_own_results(self):
        first_ready, second_ready = asyncio.Event(), asyncio.Event()
        gates = {'first': asyncio.Event(), 'second': asyncio.Event()}
        class Provider:
            async def generate(self, request):
                name = request.input[0].content
                (first_ready if name == 'first' else second_ready).set()
                await gates[name].wait()
                return LlmResponse((Message('assistant', name),))
        self.llm.register('concurrent', Provider())
        first = asyncio.create_task(self.llm.generate(provider='concurrent', model='concurrent', input=(Message('user', 'first'),)))
        second = asyncio.create_task(self.llm.generate(provider='concurrent', model='concurrent', input=(Message('user', 'second'),)))
        await first_ready.wait()
        await second_ready.wait()
        gates['second'].set()
        self.assertEqual((await second).output[0].content, 'second')
        self.assertFalse(first.done())
        gates['first'].set()
        self.assertEqual((await first).output[0].content, 'first')

    async def test_swallowed_provider_cancellation_does_not_return_success(self):
        started = asyncio.Event()
        class Provider:
            async def generate(self, request):
                started.set()
                try:
                    await asyncio.Event().wait()
                except asyncio.CancelledError:
                    return LlmResponse((Message('assistant', 'late'),))
        self.llm.register('swallow', Provider())
        call = asyncio.create_task(self.llm.generate(provider='swallow', model='swallow', input=()))
        await started.wait()
        call.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await call

    async def test_invalid_registration_and_input_do_not_call_provider(self):
        provider = MockProvider([LlmResponse(())])
        for model in ('', None):
            with self.assertRaises(ValueError):
                self.llm.register(model, provider)
        with self.assertRaises(TypeError):
            self.llm.register('invalid', object())
        self.llm.register('mock', provider)
        with self.assertRaises((TypeError, ValueError)):
            await self.llm.generate(provider='mock', model='mock', input=(object(),))
        self.assertEqual(provider.requests, ())


class LlmContractTests(unittest.TestCase):
    def test_immutable_request_response_and_input_validation(self):
        items = [Message('user', 'hello')]
        request = LlmRequest('mock', items)
        items.clear()
        self.assertEqual(len(request.input), 1)
        with self.assertRaises(FrozenInstanceError):
            request.model = 'changed'
        for model in ('', None, 1):
            with self.assertRaises(ValueError):
                LlmRequest(model, ())
        with self.assertRaises((TypeError, ValueError)):
            LlmRequest('mock', (object(),))

    def test_response_only_accepts_model_output(self):
        for item in (Message('user', 'hello'), FunctionCallOutput('c1', 'result')):
            with self.assertRaises(ValueError):
                LlmResponse((item,))
        response = LlmResponse([Message('assistant', 'ok')])
        self.assertIsInstance(response.output, tuple)
        with self.assertRaises(FrozenInstanceError):
            response.output = ()
        with self.assertRaises(TypeError):
            MockProvider(['not a response'])
