"""Synchronous ownership contracts and recorded upstream comparisons."""
import gc
import hashlib
import json
from pathlib import Path
import unittest
from unittest.mock import AsyncMock
import weakref

from pydis.core import Fiber


def metadata(entries):
    return ",".join(entry.label + (
        "(" + metadata(entry.children) + ")" if entry.children else ""
    ) for entry in entries)


def scenario(name):
    fiber = Fiber()
    out = []

    def fail(message):
        raise RuntimeError(message)

    def setup():
        if name == "nested":
            out.append("setup")
            yield lambda: out.append("first")
            yield fiber.effect(lambda: lambda: out.append("child"), "child")
            yield lambda: out.append("last")
        elif name == "rollback":
            yield lambda: out.append("rollback")
            fail("setup failed")
        elif name == "cleanup-failure":
            yield lambda: out.append("first")
            def bad():
                out.append("bad")
                fail("cleanup failed")
            yield bad
            yield lambda: out.append("last")
        elif name == "generator-return":
            yield lambda: out.append("yielded")
            return lambda: out.append("returned")
        elif name == "rollback-failure":
            yield lambda: fail("rollback failed")
            fail("setup failed")
        elif name == "visibility":
            out.append(metadata(fiber.get_effects()))
            yield lambda: out.append("cleanup")
        else:
            raise AssertionError(name)

    try:
        dispose = fiber.effect(setup, "outer")
        if name == "nested":
            out.append(metadata(fiber.get_effects()))
        dispose()
        dispose()
    except RuntimeError as error:
        out.append(str(error))
    out.append("remaining:" + str(len(fiber.get_effects())))
    return out


class FiberTests(unittest.TestCase):
    def test_recorded_source_traces(self):
        fixture = json.loads((Path(__file__).parents[1] / "fixtures/fiber.json").read_text())
        provenance = fixture["provenance"]
        self.assertEqual(provenance["revision"], "2e39e70496aa02986ca6a820c5d497e816b69d7e")
        oracle = Path(__file__).parents[2] / "tools/fiber_oracle.mjs"
        self.assertEqual(provenance["oracleSha256"], hashlib.sha256(oracle.read_bytes()).hexdigest())
        for case in fixture["cases"]:
            if case["name"] not in {"nested", "rollback", "cleanup-failure", "generator-return", "rollback-failure", "visibility"}:
                continue
            with self.subTest(case=case["name"]):
                self.assertEqual(scenario(case["name"]), case["expected"])

    def test_factory_runs_inline_and_registers_before_user_code(self):
        fiber = Fiber()
        seen = []
        def setup():
            seen.append(metadata(fiber.get_effects()))
            return lambda: seen.append("cleanup")
        dispose = fiber.effect(setup, "listener")
        self.assertEqual(seen, ["listener"])
        dispose()
        self.assertEqual(seen, ["listener", "cleanup"])
        self.assertEqual(fiber.get_effects(), [])

    def test_none_and_empty_iterables_are_valid(self):
        for value in [None, [], [None]]:
            fiber = Fiber()
            dispose = fiber.effect(lambda: value)
            self.assertEqual(metadata(fiber.get_effects()), "anonymous")
            dispose()
            self.assertEqual(fiber.get_effects(), [])

    def test_invalid_yield_rolls_back_prior_resources(self):
        fiber = Fiber()
        cleaned = []
        def setup():
            yield lambda: cleaned.append(True)
            yield 42
        with self.assertRaisesRegex(TypeError, "Invalid effect"):
            fiber.effect(setup)
        self.assertEqual(cleaned, [True])
        self.assertEqual(fiber.get_effects(), [])

    def test_exception_identity_is_preserved(self):
        fiber = Fiber()
        error = ValueError("setup failed")
        def setup():
            raise error
        with self.assertRaises(ValueError) as caught:
            fiber.effect(setup)
        self.assertIs(caught.exception, error)
        self.assertEqual(fiber.get_effects(), [])

    def test_reentrant_disposal_is_single_shot(self):
        fiber = Fiber()
        calls = []
        def cleanup():
            calls.append("cleanup")
            dispose()
        dispose = fiber.effect(lambda: cleanup)
        dispose()
        self.assertEqual(calls, ["cleanup"])

    def test_unreturned_nested_effect_stays_independently_owned(self):
        fiber = Fiber()
        child = []
        def setup():
            child.append(fiber.effect(lambda: None, "child"))
        outer = fiber.effect(setup, "outer")
        self.assertEqual(metadata(fiber.get_effects()), "outer,child")
        outer()
        self.assertEqual(metadata(fiber.get_effects()), "child")
        child[0]()
        self.assertEqual(fiber.get_effects(), [])

    def test_transferred_metadata_retains_identity(self):
        fiber = Fiber()
        child = fiber.effect(lambda: None, "child")
        meta = fiber.get_effects()[0]
        outer = fiber.effect(lambda: child, "outer")
        self.assertIs(fiber.get_effects()[0].children[0], meta)
        outer()
        self.assertEqual(fiber.get_effects(), [])

    def test_invalid_result_leaves_no_registration(self):
        for value in [42, False, "text", object()]:
            with self.subTest(value=value):
                fiber = Fiber()
                with self.assertRaisesRegex(TypeError, "Invalid effect"):
                    fiber.effect(lambda: value)
                self.assertEqual(fiber.get_effects(), [])

    def test_dropping_handle_keeps_ownership_and_disposal_releases_callback(self):
        fiber = Fiber()
        class Cleanup:
            def __call__(self):
                pass
        cleanup = Cleanup()
        ref = weakref.ref(cleanup)
        dispose = fiber.effect(lambda: cleanup)
        del cleanup
        gc.collect()
        self.assertIsNotNone(ref())
        dispose()
        gc.collect()
        self.assertIsNone(ref())
        del dispose
        fiber.effect(lambda: lambda: None)
        gc.collect()
        self.assertEqual(len(fiber.get_effects()), 1)

    def test_async_setup_requires_running_loop_and_closes_coroutine(self):
        fiber = Fiber()
        async def setup():
            return None
        pending = setup()
        with self.assertRaisesRegex(RuntimeError, "no running event loop"):
            fiber.effect(lambda: pending)
        self.assertIsNone(pending.cr_frame)
        self.assertEqual(fiber.get_effects(), [])

    def test_known_async_factory_is_not_called_without_running_loop(self):
        fiber = Fiber()
        setup = AsyncMock()
        with self.assertRaisesRegex(RuntimeError, "no running event loop"):
            fiber.effect(setup)
        setup.assert_not_called()
        self.assertEqual(fiber.get_effects(), [])

    def test_async_cleanup_requires_running_loop(self):
        fiber = Fiber()
        async def cleanup():
            pass
        pending = cleanup()
        dispose = fiber.effect(lambda: lambda: pending)
        with self.assertRaisesRegex(RuntimeError, "no running event loop"):
            dispose()
        self.assertIsNone(pending.cr_frame)
        self.assertEqual(fiber.get_effects(), [])
