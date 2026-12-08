"""Prompt ordering/ownership and assembly across the prompt, tool and LLM plugins."""
import asyncio
from dataclasses import FrozenInstanceError
import unittest

from pydis.core import Fiber
from pydis.harness import Harness
from pydis.plugins import LlmRuntime, SystemPrompt, Tools, ToolCalls
from pydis.plugins.llm import LlmRequest, LlmResponse, MockProvider, ToolSchema
from pydis.plugins.sessions import Message, FunctionCall
from pydis.plugins.system_prompt import PromptSection
from pydis.plugins.tools import ToolDefinition


class SystemPromptTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.harness = await Harness().plugin(SystemPrompt).build()
        self.addAsyncCleanup(self.harness.aclose)
        self.ctx = self.harness.ctx

    async def test_ordering_literal_text_empty_sections_and_unicode_ties(self):
        self.assertEqual(self.ctx.system_prompt.assemble(), '')
        for section in (
            PromptSection('z', 'last', 10),
            PromptSection('b', 'B'), PromptSection('a', 'A'),
            PromptSection('empty', '', -10),
            PromptSection('literal', '{{unchanged}}', 5),
            PromptSection('spaces', '  ', 6),
        ):
            self.ctx.system_prompt.section(section)
        self.assertEqual(self.ctx.system_prompt.assemble(), 'A\n\nB\n\n{{unchanged}}\n\n  \n\nlast')
        # JS code-unit order differs from Python code-point order here.
        self.ctx.system_prompt.section(PromptSection('\ue000', 'private', 20))
        self.ctx.system_prompt.section(PromptSection('\U00010000', 'astral', 20))
        self.assertTrue(self.ctx.system_prompt.assemble().endswith('astral\n\nprivate'))

    async def test_registration_owner_removal_and_replacement(self):
        owner = Fiber()
        self.addAsyncCleanup(owner.aclose)
        child = self.ctx.extend(fiber=owner)
        old = child.system_prompt.section(PromptSection('identity', 'old'))
        with self.assertRaises(ValueError):
            self.ctx.system_prompt.section(PromptSection('identity', 'duplicate'))
        self.assertEqual(self.ctx.system_prompt.assemble(), 'old')
        old.close()
        self.ctx.system_prompt.section(PromptSection('identity', 'new'))
        await owner.aclose()
        self.assertEqual(self.ctx.system_prompt.assemble(), 'new')
        with self.assertRaises(RuntimeError):
            child.system_prompt.assemble()

    async def test_dropped_registration_handle_remains_owned(self):
        owner = Fiber()
        self.addAsyncCleanup(owner.aclose)
        self.ctx.extend(fiber=owner).system_prompt.section(PromptSection('x', 'owned'))
        self.assertEqual(self.ctx.system_prompt.assemble(), 'owned')
        await owner.aclose()
        self.assertEqual(self.ctx.system_prompt.assemble(), '')

    async def test_runtime_shutdown_closes_external_registrations(self):
        owner = Fiber()
        self.addAsyncCleanup(owner.aclose)
        prompt = self.ctx.extend(fiber=owner).system_prompt
        registration = prompt.section(PromptSection('x', 'text'))
        await self.harness.aclose()
        await registration.closed()
        with self.assertRaises(RuntimeError):
            prompt.section(PromptSection('y', 'more'))
        with self.assertRaises(RuntimeError):
            prompt.assemble()

    async def test_separate_harnesses_do_not_share_sections(self):
        other = await Harness().plugin(SystemPrompt).build()
        self.addAsyncCleanup(other.aclose)
        self.ctx.system_prompt.section(PromptSection('x', 'one'))
        other.ctx.system_prompt.section(PromptSection('x', 'two'))
        self.assertEqual(self.ctx.system_prompt.assemble(), 'one')
        self.assertEqual(other.ctx.system_prompt.assemble(), 'two')

    async def test_invalid_sections_and_immutability(self):
        for order in (True, '0', float('nan'), float('inf')):
            with self.subTest(order=order), self.assertRaises(ValueError):
                PromptSection('x', 'text', order)
        with self.assertRaises(ValueError):
            PromptSection('', 'text')
        with self.assertRaises(TypeError):
            PromptSection('x', lambda: 'dynamic')
        with self.assertRaises(TypeError):
            self.ctx.system_prompt.section(object())
        section = PromptSection('x', 'text')
        with self.assertRaises(FrozenInstanceError):
            section.text = 'changed'

    async def test_complete_request_and_tool_result_round_trip(self):
        harness = await (Harness().plugin(SystemPrompt).plugin(Tools)
                         .plugin(ToolCalls).plugin(LlmRuntime).build())
        self.addAsyncCleanup(harness.aclose)
        ctx = harness.ctx
        ctx.system_prompt.section(PromptSection('identity', 'Be helpful.', -1))
        ctx.system_prompt.section(PromptSection('policy', 'Use tools when needed.'))
        ctx.tools.register(ToolDefinition('echo', 'Echo text', {
            'type': 'object', 'properties': {'text': {'type': 'string'}},
            'required': ['text'], 'additionalProperties': False,
        }, lambda args: args['text']))
        provider = MockProvider([
            LlmResponse((FunctionCall('c1', 'echo', '{"text":"hello"}'),)),
            LlmResponse((Message('assistant', 'hello'),)),
        ])
        ctx.llm.register('mock', provider)
        history = [Message('user', 'Say hello')]
        response = await ctx.llm.generate(
            provider='mock', model='mock', input=history, instructions=ctx.system_prompt.assemble(),
            tools=ctx.tools.describe(),
        )
        result = await ctx.tools.execute(response.output[0])
        history.extend((*response.output, result.item()))
        final = await ctx.llm.generate(
            provider='mock', model='mock', input=history, instructions=ctx.system_prompt.assemble(),
            tools=ctx.tools.describe(),
        )
        self.assertEqual(final.output, (Message('assistant', 'hello'),))
        request = provider.requests[0]
        self.assertEqual(request.instructions, 'Be helpful.\n\nUse tools when needed.')
        self.assertEqual(request.input, (Message('user', 'Say hello'),))
        self.assertEqual(request.tools[0].name, 'echo')
        self.assertEqual(request.tools[0].to_dict()['type'], 'function')
        self.assertFalse(hasattr(request.tools[0], 'execute'))
        self.assertEqual(provider.requests[1].input[-1].call_id, 'c1')

    async def test_request_snapshot_survives_source_changes_and_unregistration(self):
        harness = await Harness().plugin(SystemPrompt).plugin(Tools).plugin(ToolCalls).plugin(LlmRuntime).build()
        self.addAsyncCleanup(harness.aclose)
        ctx = harness.ctx
        section = ctx.system_prompt.section(PromptSection('x', 'before'))
        parameters = {'type': 'object', 'properties': {'text': {'type': 'string'}}}
        registration = ctx.tools.register(ToolDefinition('echo', '', parameters, lambda args: 'ok'))
        started, release = asyncio.Event(), asyncio.Event()
        requests = []
        class Provider:
            async def generate(self, request):
                requests.append(request)
                started.set()
                await release.wait()
                return LlmResponse(())
        ctx.llm.register('mock', Provider())
        tools = list(ctx.tools.describe())
        task = asyncio.create_task(ctx.llm.generate(
            provider='mock', model='mock', input=(), instructions=ctx.system_prompt.assemble(), tools=tools,
        ))
        await started.wait()
        section.close()
        registration.close()
        ctx.system_prompt.section(PromptSection('x', 'after'))
        tools.clear()
        parameters['properties']['text']['type'] = 'number'
        exported = requests[0].tools[0].to_dict()
        exported['parameters']['properties']['text']['type'] = 'boolean'
        release.set()
        await task
        self.assertEqual(requests[0].instructions, 'before')
        self.assertEqual(requests[0].tools[0].to_dict()['parameters']['properties']['text']['type'], 'string')

    async def test_request_validation_happens_before_provider_invocation(self):
        harness = await Harness().plugin(LlmRuntime).build()
        self.addAsyncCleanup(harness.aclose)
        provider = MockProvider([])
        harness.ctx.llm.register('mock', provider)
        schema = ToolSchema('x', '', {'type': 'object'})
        for kwargs in ({'instructions': None}, {'tools': [schema, schema]},
                       {'tools': [{}]}, {'tools': [ToolDefinition('x', '', {'type': 'object'}, lambda args: '')]}):
            with self.subTest(kwargs=kwargs), self.assertRaises((TypeError, ValueError)):
                await harness.ctx.llm.generate(provider='mock', model='mock', input=(), **kwargs)
        self.assertEqual(provider.requests, ())
        self.assertEqual(LlmRequest('mock', ()).instructions, '')
        self.assertEqual(LlmRequest('mock', ()).tools, ())

    async def test_model_schema_is_immutable_and_validated(self):
        schema = ToolSchema('x', '', {'type': 'object'})
        with self.assertRaises(FrozenInstanceError):
            schema.name = 'y'
        for parameters in ({}, {'type': 'array'}, {'type': 'object', 'required': 42}):
            with self.assertRaises(Exception):
                ToolSchema('x', '', parameters)
