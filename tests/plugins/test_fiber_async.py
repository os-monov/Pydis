"""Explicit lifecycle waits, cancellation, and Fiber-owned execution."""
import asyncio
import gc
import json
from pathlib import Path
import unittest
from unittest.mock import patch

from pydis.core import Fiber


class AsyncFiberTests(unittest.IsolatedAsyncioTestCase):
    async def test_owner_source_traces(self):
        fixture = json.loads((Path(__file__).parents[1] / "fixtures/fiber.json").read_text())
        expected = {case["name"]: case["expected"] for case in fixture["cases"]}
        fiber = Fiber()
        out = []
        gate = asyncio.Event()
        started = asyncio.Event()
        async def cleanup():
            out.append("start")
            started.set()
            await gate.wait()
            out.append("end")
        child = fiber.effect(lambda: cleanup)
        child.close()
        async def shutdown():
            await fiber.aclose()
            out.append("owner-done")
        pending = asyncio.create_task(shutdown())
        await started.wait()
        out.append("waiting")
        gate.set()
        await pending
        self.assertEqual(out, expected["owner-join"])

        fiber = Fiber()
        out = []
        def bad():
            out.append("bad")
            raise ValueError("broken")
        fiber.effect(lambda: lambda: out.append("sibling"))
        fiber.effect(lambda: bad)
        with patch("pydis.core.effects._logger.error") as report:
            report.side_effect = lambda *args, **kwargs: out.append(
                "logged:" + str(kwargs["exc_info"][1])
            )
            await fiber.aclose()
        out.append("done")
        self.assertEqual(out, expected["owner-error-isolation"])

    async def test_recorded_async_source_traces(self):
        fixture = json.loads((Path(__file__).parents[1] / "fixtures/fiber.json").read_text())
        expected = {case["name"]: case["expected"] for case in fixture["cases"]}
        for name in ["pending-disposal", "readiness", "sequential-cleanup",
                     "pending-setup-failure", "async-cleanup-failure"]:
            with self.subTest(name=name):
                fiber = Fiber()
                out = []
                gate = asyncio.Event()
                async def setup():
                    await gate.wait()
                    if name == "pending-setup-failure":
                        raise ValueError("setup failed")
                    out.append("ready")
                    return lambda: out.append("cleanup")
                async def simple_setup():
                    return lambda: out.append("cleanup")
                async def finish():
                    await gate.wait()
                    out.append("end")
                def middle():
                    out.append("start")
                    return finish()
                async def fail():
                    raise ValueError("cleanup failed")
                if name == "readiness":
                    effect = fiber.effect(simple_setup)
                    await effect.ready()
                    out.append("ready")
                    effect.close()
                    await effect.closed()
                elif name == "sequential-cleanup":
                    effect = fiber.effect(lambda: [
                        lambda: out.append("first"), middle, lambda: out.append("last"),
                    ])
                    effect.close()
                    out.append("called")
                    gate.set()
                    await effect.closed()
                elif name == "async-cleanup-failure":
                    effect = fiber.effect(lambda: [lambda: out.append("skipped"), fail])
                    effect.close()
                    try:
                        await effect.closed()
                    except ValueError as error:
                        out.append(str(error))
                    effect.close()
                else:
                    effect = fiber.effect(setup)
                    effect.close()
                    if name == "pending-disposal":
                        effect.close()
                        out.append("remaining:" + str(len(fiber.get_effects())))
                        gate.set()
                        await effect.closed()
                    else:
                        gate.set()
                        for label, wait in [("ready", effect.ready), ("dispose", effect.closed)]:
                            try:
                                await wait()
                            except ValueError as error:
                                out.append(label + ":" + str(error))
                out.append("remaining:" + str(len(fiber.get_effects())))
                self.assertEqual(out, expected[name])

    async def test_disposal_during_setup_waits_and_cleans_once(self):
        fiber = Fiber()
        gate = asyncio.Event()
        calls = []
        async def setup():
            await gate.wait()
            calls.append("ready")
            return lambda: calls.append("cleanup")
        effect = fiber.effect(setup)
        effect.close()
        effect.close()
        self.assertEqual(len(fiber.get_effects()), 1)
        gate.set()
        await effect.closed()
        await effect.closed()
        self.assertEqual(calls, ["ready", "cleanup"])
        self.assertEqual(fiber.get_effects(), [])

    async def test_readiness_does_not_dispose(self):
        fiber = Fiber()
        calls = []
        async def setup():
            return lambda: calls.append("cleanup")
        effect = fiber.effect(setup)
        await effect.ready()
        await effect.ready()
        self.assertEqual(calls, [])
        self.assertEqual(len(fiber.get_effects()), 1)
        effect.close()
        await effect.closed()
        self.assertEqual(calls, ["cleanup"])

    async def test_cleanup_prefix_runs_inline_and_chain_is_sequential(self):
        fiber = Fiber()
        gate = asyncio.Event()
        calls = []
        async def finish():
            await gate.wait()
            calls.append("end")
        def middle():
            calls.append("start")
            return finish()
        effect = fiber.effect(lambda: [
            lambda: calls.append("first"), middle, lambda: calls.append("last"),
        ])
        effect.close()
        self.assertEqual(calls, ["last", "start"])
        self.assertEqual(len(fiber.get_effects()), 1)
        gate.set()
        await effect.closed()
        self.assertEqual(calls, ["last", "start", "end", "first"])
        self.assertEqual(fiber.get_effects(), [])

    async def test_parent_joins_child_cleanup_already_started(self):
        fiber = Fiber()
        gate = asyncio.Event()
        async def cleanup():
            await gate.wait()
        child = fiber.effect(lambda: cleanup)
        child.close()
        parent = fiber.effect(lambda: child)
        parent.close()
        waiter = asyncio.create_task(parent.closed())
        await asyncio.sleep(0)
        self.assertFalse(waiter.done())
        gate.set()
        await waiter
        await child.closed()
        self.assertEqual(fiber.get_effects(), [])

    async def test_canceling_waiter_does_not_cancel_setup_or_cleanup(self):
        for wait_for_setup in [True, False]:
            with self.subTest(wait_for_setup=wait_for_setup):
                fiber = Fiber()
                gate = asyncio.Event()
                finished = asyncio.Event()
                async def cleanup():
                    if not wait_for_setup:
                        await gate.wait()
                    finished.set()
                async def setup():
                    if wait_for_setup:
                        await gate.wait()
                    return cleanup
                effect = fiber.effect(setup)
                if not wait_for_setup:
                    effect.close()
                waiter = asyncio.create_task(
                    effect.ready() if wait_for_setup else effect.closed()
                )
                await asyncio.sleep(0)
                waiter.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await waiter
                gate.set()
                effect.close()
                await effect.closed()
                self.assertTrue(finished.is_set())

    async def test_fiber_retains_work_when_effect_handle_is_dropped(self):
        fiber = Fiber()
        gate = asyncio.Event()
        finished = asyncio.Event()
        async def setup():
            await gate.wait()
            return finished.set
        effect = fiber.effect(setup)
        effect.close()
        del effect
        gc.collect()
        gate.set()
        await fiber.aclose()
        self.assertTrue(finished.is_set())
        self.assertEqual(fiber.get_effects(), [])

    async def test_setup_error_reaches_readiness_and_closure(self):
        fiber = Fiber()
        gate = asyncio.Event()
        error = ValueError("setup failed")
        async def setup():
            await gate.wait()
            raise error
        effect = fiber.effect(setup)
        effect.close()
        gate.set()
        for wait in [effect.ready, effect.closed]:
            with self.assertRaises(ValueError) as caught:
                await wait()
            self.assertIs(caught.exception, error)

    async def test_failed_setup_removes_registration_without_disposal(self):
        fiber = Fiber()
        async def setup():
            return []
        effect = fiber.effect(setup)
        with self.assertRaisesRegex(TypeError, "Invalid effect"):
            await effect.ready()
        self.assertEqual(fiber.get_effects(), [])

    async def test_cleanup_error_is_retained_for_each_closed_waiter(self):
        fiber = Fiber()
        calls = []
        error = ValueError("cleanup failed")
        async def fail():
            raise error
        effect = fiber.effect(lambda: [lambda: calls.append("skipped"), fail])
        effect.close()
        for _ in range(2):
            with self.assertRaises(ValueError) as caught:
                await effect.closed()
            self.assertIs(caught.exception, error)
        self.assertEqual(calls, [])
        self.assertEqual(fiber.get_effects(), [])
        effect.close()

    async def test_sync_setup_failure_starts_async_rollback(self):
        fiber = Fiber()
        gate = asyncio.Event()
        cleaned = asyncio.Event()
        error = ValueError("setup failed")
        async def cleanup():
            await gate.wait()
            cleaned.set()
        def setup():
            yield cleanup
            raise error
        with self.assertRaises(ValueError) as caught:
            fiber.effect(setup)
        self.assertIs(caught.exception, error)
        self.assertEqual(len(fiber.get_effects()), 1)
        gate.set()
        await asyncio.wait_for(cleaned.wait(), 1)
        self.assertEqual(fiber.get_effects(), [])

    async def test_async_generator_still_explicitly_deferred(self):
        fiber = Fiber()
        async def setup():
            yield lambda: None
        with self.assertRaisesRegex(NotImplementedError, "Async generator"):
            fiber.effect(setup)

    async def test_rollback_failure_is_reported_without_replacing_setup_error(self):
        fiber = Fiber()
        gate = asyncio.Event()
        error = ValueError("setup failed")
        async def cleanup():
            await gate.wait()
            raise RuntimeError("rollback failed")
        def setup():
            yield cleanup
            raise error
        with self.assertLogs("pydis.core.fiber", level="ERROR") as logs:
            with self.assertRaises(ValueError) as caught:
                fiber.effect(setup)
            self.assertIs(caught.exception, error)
            gate.set()
            for _ in range(3):
                await asyncio.sleep(0)
        self.assertIn("rollback failed", logs.output[0])

    async def test_future_setup_and_custom_cleanup_awaitable(self):
        fiber = Fiber()
        gate = asyncio.Event()
        calls = []
        class Cleanup:
            def __await__(self):
                async def run():
                    await gate.wait()
                    calls.append("cleanup")
                return run().__await__()
        future = asyncio.get_running_loop().create_future()
        effect = fiber.effect(lambda: future)
        effect.close()
        future.set_result(lambda: Cleanup())
        gate.set()
        await effect.closed()
        self.assertEqual(calls, ["cleanup"])

    async def test_owner_shutdown_starts_reverse_cleanup_and_joins_all(self):
        fiber = Fiber()
        gate = asyncio.Event()
        out = []
        def slow():
            out.append("start-last")
            async def finish():
                await gate.wait()
                out.append("end-last")
            return finish()
        fiber.effect(lambda: lambda: out.append("first"))
        fiber.effect(lambda: slow)
        shutdown = asyncio.create_task(fiber.aclose())
        await asyncio.sleep(0)
        self.assertEqual(out, ["start-last", "first"])
        self.assertFalse(shutdown.done())
        with self.assertRaisesRegex(RuntimeError, "inactive"):
            fiber.effect(lambda: None)
        gate.set()
        await shutdown
        await fiber.aclose()
        self.assertEqual(out, ["start-last", "first", "end-last"])

    async def test_owner_shutdown_does_not_cancel_siblings_on_error(self):
        fiber = Fiber()
        finished = asyncio.Event()
        async def good():
            await asyncio.sleep(0)
            finished.set()
        def bad():
            raise ValueError("cleanup failed")
        fiber.effect(lambda: good)
        fiber.effect(lambda: bad)
        with self.assertLogs("pydis.core.fiber", level="ERROR"):
            await fiber.aclose()
        self.assertTrue(finished.is_set())
        self.assertEqual(fiber.get_effects(), [])

    async def test_canceled_owner_wait_can_be_retried(self):
        fiber = Fiber()
        gate = asyncio.Event()
        finished = asyncio.Event()
        async def cleanup():
            await gate.wait()
            finished.set()
        fiber.effect(lambda: cleanup)
        waiter = asyncio.create_task(fiber.aclose())
        await asyncio.sleep(0)
        waiter.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await waiter
        gate.set()
        await fiber.aclose()
        self.assertTrue(finished.is_set())

    async def test_pending_distinguishes_open_closing_and_closed_effects(self):
        fiber = Fiber()
        self.assertFalse(fiber.pending())
        self.assertFalse(fiber.failed())
        entered, release = asyncio.Event(), asyncio.Event()
        async def cleanup():
            entered.set()
            await release.wait()
        effect = fiber.effect(lambda: cleanup)
        self.assertTrue(effect.pending())
        self.assertTrue(fiber.pending())
        fiber.close()
        await entered.wait()
        self.assertTrue(effect.pending())
        self.assertTrue(fiber.pending())
        self.assertFalse(effect.failed())
        release.set()
        await effect.closed()
        self.assertFalse(effect.pending())
        self.assertFalse(fiber.pending())
        await fiber.aclose()
        self.assertFalse(fiber.pending())

    async def test_failed_is_separate_from_pending_and_retained_on_effect(self):
        fiber = Fiber()
        def cleanup():
            raise ValueError('cleanup failed')
        effect = fiber.effect(lambda: cleanup)
        self.assertFalse(effect.failed())
        fiber.close()
        self.assertFalse(effect.pending())
        self.assertFalse(fiber.pending())
        self.assertTrue(effect.failed())
        self.assertTrue(fiber.failed())
        with self.assertLogs('pydis.core.fiber', level='ERROR'):
            await fiber.aclose()
        self.assertFalse(fiber.failed())
        self.assertTrue(effect.failed())
        with self.assertRaisesRegex(ValueError, 'cleanup failed'):
            await effect.closed()

    async def test_failed_reports_async_setup_error(self):
        fiber = Fiber()
        async def setup():
            raise ValueError('setup failed')
        effect = fiber.effect(setup)
        self.assertTrue(effect.pending())
        with self.assertRaisesRegex(ValueError, 'setup failed'):
            await effect.ready()
        self.assertTrue(effect.failed())
        self.assertFalse(effect.pending())
        with self.assertRaisesRegex(ValueError, 'setup failed'):
            await effect.closed()
        await fiber.aclose()
