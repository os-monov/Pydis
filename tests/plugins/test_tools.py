"""Tool contracts, strategy selection, and ownership through caller-bound views."""
import asyncio
from dataclasses import FrozenInstanceError
import unittest

from pydis.core import Fiber
from pydis.harness import Harness
from pydis.plugins import Tools, ToolCalls
from pydis.plugins.tools import ToolDefinition, ToolResult
from pydis.plugins.sessions import FunctionCall


def definition(callback=lambda args: str(args['value'])):
    return ToolDefinition('echo', 'Echo text', {
        'type': 'object', 'properties': {'value': {'type': 'string'}},
        'required': ['value'], 'additionalProperties': False,
    }, callback)


def call(arguments='{"value":"hello"}', name='echo', id='c1'):
    return FunctionCall(id, name, arguments)


class ToolsTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.harness = await Harness().plugin(ToolCalls).plugin(Tools).build()
        self.addAsyncCleanup(self.harness.aclose)
        self.ctx = self.harness.ctx

    async def test_sync_result_and_async_result(self):
        cleanup = self.ctx.tools.register(definition())
        result = await self.ctx.tools.execute(call())
        self.assertEqual(result, ToolResult('c1', 'hello'))
        self.assertEqual(result.item().call_id, 'c1')
        cleanup.close()
        await cleanup.closed()
        async def callback(args):
            await asyncio.sleep(0)
            return args['value'].upper()
        self.ctx.tools.register(definition(callback))
        self.assertEqual((await self.ctx.tools.execute(call())).output, 'HELLO')

    async def test_schema_is_detached_and_definition_frozen(self):
        schema = {'type': 'object', 'properties': {'value': {'type': 'string'}}}
        tool = ToolDefinition('echo', '', schema, lambda args: 'ok')
        schema['properties']['value']['type'] = 'number'
        self.ctx.tools.register(tool)
        shown = self.ctx.tools.describe()
        shown[0].to_dict()['parameters']['properties']['value']['type'] = 'boolean'
        self.assertFalse((await self.ctx.tools.execute(call())).error)
        with self.assertRaises(FrozenInstanceError):
            tool.name = 'other'
        self.assertEqual(self.ctx.tools.definitions(), (tool,))

    async def test_invalid_arguments_do_not_invoke_callback(self):
        seen = []
        self.ctx.tools.register(definition(lambda args: seen.append(args)))
        for raw in ('bad', '[]', '{}', '{"value":1}', '{"value":"a","x":1}',
                    '{"value":"a","value":"b"}', '{"value":NaN}',
                    '{"value":Infinity}', '{"value":-0.0}'):
            with self.subTest(raw=raw):
                result = await self.ctx.tools.execute(call(raw))
                self.assertTrue(result.error)
                self.assertEqual(result.call_id, 'c1')
        self.assertEqual(seen, [])

    async def test_arguments_are_immutable_including_nested_values(self):
        def callback(args):
            with self.assertRaises(TypeError):
                args['nested']['x'] = 2
            self.assertEqual(args['list'], (1, 2))
            return 'ok'
        self.ctx.tools.register(ToolDefinition('echo', '', {'type': 'object'}, callback))
        self.assertFalse((await self.ctx.tools.execute(call('{"nested":{"x":1},"list":[1,2]}'))).error)

    async def test_callback_errors_and_invalid_outputs_are_results(self):
        def broken(args):
            raise ValueError('broken')
        cleanup = self.ctx.tools.register(definition(broken))
        result = await self.ctx.tools.execute(call())
        self.assertTrue(result.error)
        self.assertIn('broken', result.output)
        cleanup.close()
        self.ctx.tools.register(definition(lambda args: 123))
        self.assertTrue((await self.ctx.tools.execute(call())).error)

    async def test_unknown_duplicate_replacement_and_owner_cleanup(self):
        self.assertTrue((await self.ctx.tools.execute(call())).error)
        owner = Fiber()
        ctx = self.ctx.extend(fiber=owner)
        self.addAsyncCleanup(owner.aclose)
        old = ctx.tools.register(definition())
        with self.assertRaises(ValueError):
            self.ctx.tools.register(definition())
        old.close()
        self.ctx.tools.register(definition(lambda args: 'new'))
        await owner.aclose()
        self.assertEqual((await self.ctx.tools.execute(call())).output, 'new')

    async def test_executor_is_separate_and_owned(self):
        harness = await Harness().plugin(Tools).build()
        self.addAsyncCleanup(harness.aclose)
        harness.ctx.tools.register(definition())
        with self.assertRaises(RuntimeError):
            await harness.ctx.tools.execute(call())
        fiber = harness.ctx.plugin(ToolCalls)
        await fiber.ready()
        self.assertFalse((await harness.ctx.tools.execute(call())).error)
        await fiber.aclose()
        with self.assertRaises(RuntimeError):
            harness.ctx.tools.describe()
        self.assertEqual(len(harness.ctx.tools.definitions()), 1)
        replacement = harness.ctx.plugin(ToolCalls)
        await replacement.ready()
        self.assertFalse((await harness.ctx.tools.execute(call())).error)

    async def test_invalid_definition_and_executor_rejected(self):
        for schema in ({}, {'type': 'array'}, {'type': 'object', 'required': 42}):
            with self.assertRaises(Exception):
                ToolDefinition('x', '', schema, lambda args: '')
        with self.assertRaises(TypeError):
            self.ctx.tools.register(object())
        with self.assertRaises(ValueError):
            self.ctx.tools.executor.set(object())

    async def test_local_schema_references_and_no_external_retrieval(self):
        schema = {'type': 'object', '$defs': {'text': {'type': 'string'}},
                  'properties': {'value': {'$ref': '#/$defs/text'}}}
        cleanup = self.ctx.tools.register(ToolDefinition('echo', '', schema, lambda args: 'ok'))
        self.assertFalse((await self.ctx.tools.execute(call())).error)
        self.assertTrue((await self.ctx.tools.execute(call('{"value":1}'))).error)
        cleanup.close()
        schema['properties']['value']['$ref'] = 'https://example.invalid/schema'
        self.ctx.tools.register(ToolDefinition('echo', '', schema, lambda args: 'unreachable'))
        self.assertTrue((await self.ctx.tools.execute(call())).error)

    async def test_concurrent_calls_have_independent_results(self):
        gates = {name: asyncio.Event() for name in ('a', 'b')}
        async def callback(args):
            await gates[args['value']].wait()
            return args['value']
        self.ctx.tools.register(definition(callback))
        a = asyncio.create_task(self.ctx.tools.execute(call('{"value":"a"}', id='a')))
        b = asyncio.create_task(self.ctx.tools.execute(call('{"value":"b"}', id='b')))
        gates['b'].set()
        self.assertEqual((await b).call_id, 'b')
        self.assertFalse(a.done())
        gates['a'].set()
        self.assertEqual((await a).output, 'a')

    async def test_cancellation_and_unload_join_running_work(self):
        for reason in ('cancel', 'caller', 'tool', 'executor', 'runtime'):
            with self.subTest(reason=reason):
                harness = await Harness().plugin(Tools).build()
                self.addAsyncCleanup(harness.aclose)
                executor = harness.ctx.plugin(ToolCalls)
                await executor.ready()
                started, stopped = asyncio.Event(), asyncio.Event()
                async def callback(args):
                    started.set()
                    try:
                        await asyncio.Event().wait()
                    finally:
                        await asyncio.sleep(0)
                        stopped.set()
                registration = harness.ctx.tools.register(definition(callback))
                owner = Fiber()
                self.addAsyncCleanup(owner.aclose)
                caller = harness.ctx.extend(fiber=owner)
                task = asyncio.create_task(caller.tools.execute(call()))
                await started.wait()
                if reason == 'cancel':
                    task.cancel()
                elif reason == 'caller':
                    await owner.aclose()
                elif reason == 'tool':
                    registration.close()
                    await registration.closed()
                elif reason == 'executor':
                    await executor.aclose()
                else:
                    await harness.ctx.tools.close()
                with self.assertRaises(asyncio.CancelledError):
                    await task
                self.assertTrue(stopped.is_set())

    async def test_swallowed_cancellation_cannot_return_success(self):
        started = asyncio.Event()
        async def callback(args):
            started.set()
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                return 'swallowed'
        registration = self.ctx.tools.register(definition(callback))
        task = asyncio.create_task(self.ctx.tools.execute(call()))
        await started.wait()
        registration.close()
        await registration.closed()
        with self.assertRaises(asyncio.CancelledError):
            await task

    async def test_stale_service_view_rejects_after_shutdown(self):
        tools = self.ctx.tools
        await tools.close()
        await tools.close()
        with self.assertRaises(RuntimeError):
            tools.register(definition())
        with self.assertRaises(RuntimeError):
            await tools.execute(call())

    async def test_simultaneous_unload_does_not_interrupt_callback_cleanup(self):
        started, cleaning, release = asyncio.Event(), asyncio.Event(), asyncio.Event()
        async def callback(args):
            started.set()
            try:
                await asyncio.Event().wait()
            finally:
                cleaning.set()
                await release.wait()
        registration = self.ctx.tools.register(definition(callback))
        task = asyncio.create_task(self.ctx.tools.execute(call()))
        await started.wait()
        registration.close()
        await cleaning.wait()
        shutdown = asyncio.create_task(self.ctx.tools.close())
        await asyncio.sleep(0)
        self.assertFalse(shutdown.done())
        release.set()
        await shutdown
        with self.assertRaises(asyncio.CancelledError):
            await task

    async def test_strategy_contract_validates_results(self):
        harness = await Harness().plugin(Tools).build()
        self.addAsyncCleanup(harness.aclose)
        class Executor:
            def describe(self, definitions):
                return ()
            async def execute(self, definition, call):
                return ToolResult('wrong-id', 'bad')
        with self.assertRaises(TypeError):
            harness.ctx.tools.executor.set(object())
        harness.ctx.tools.executor.set(Executor())
        harness.ctx.tools.register(definition())
        with self.assertRaises(TypeError):
            await harness.ctx.tools.execute(call())

    async def test_executor_holder_shares_selection_but_preserves_caller_owner(self):
        harness = await Harness().plugin(Tools).build()
        self.addAsyncCleanup(harness.aclose)
        owner = Fiber()
        self.addAsyncCleanup(owner.aclose)
        child = harness.ctx.extend(fiber=owner)
        root_holder = harness.ctx.tools.executor
        child_holder = child.tools.executor
        self.assertIsNot(root_holder, child_holder)
        class Strategy:
            def describe(self, definitions):
                return ()
            async def execute(self, definition, call):
                return ToolResult(call.call_id, 'ok')
        implementation = Strategy()
        child_holder.set(implementation)
        self.assertIs(root_holder.get(), implementation)
        with self.assertRaises(ValueError):
            root_holder.set(Strategy())
        await owner.aclose()
        with self.assertRaises(RuntimeError):
            root_holder.get()
        root_holder.set(implementation)
        self.assertIs(harness.ctx.tools.executor.get(), implementation)
        with self.assertRaises(RuntimeError):
            child_holder.get()

    async def test_closed_executor_holder_rejects_new_installation(self):
        holder = self.ctx.tools.executor
        implementation = holder.get()
        await holder.close()
        with self.assertRaises(RuntimeError):
            holder.set(implementation)
