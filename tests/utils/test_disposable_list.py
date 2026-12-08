import gc
import hashlib
import json
from pathlib import Path
import unittest
import weakref

from pydis.core.utils import DisposableList

FIXTURE = json.loads((Path(__file__).resolve().parents[1] / "fixtures/disposable.json").read_text())


def operations(seed, steps):
    state = seed

    def rand():
        nonlocal state
        state ^= (state << 13) & 0xFFFFFFFF
        state ^= state >> 17
        state ^= (state << 5) & 0xFFFFFFFF
        return state

    for _ in range(steps):
        op = rand() % 10
        value = "abcd"[rand() % 4]
        handle = f"h{rand() % 5}"
        iterator = f"i{rand() % 3}"
        if op < 2:
            yield ["push", value, handle]
        elif op == 2:
            yield ["delete", value]
        elif op == 3:
            yield ["dispose", handle]
        elif op == 4:
            yield ["iter", iterator]
        elif op < 7:
            yield ["next", iterator]
        elif op == 7:
            yield ["clear"]
        elif op == 8:
            yield ["snapshot"]
        else:
            yield ["length"]


def run(program):
    values = {name: {"name": name, "equalPayload": 1} for name in "abcd"}
    collection = DisposableList()
    handles, iterators, output = {}, {}, []
    for operation in program:
        op, *args = operation
        if op == "push":
            handles[args[1]] = collection.add(values[args[0]])
            result = "registered"
        elif op == "delete":
            result = collection.remove(values[args[0]])
        elif op == "dispose":
            result = handles[args[0]]() if args[0] in handles else "absent"
        elif op == "iter":
            iterators[args[0]] = iter(collection)
            result = "iterator"
        elif op == "next":
            if args[0] not in iterators:
                result = "absent"
            else:
                value = next(iterators[args[0]], None)
                result = "done" if value is None else value["name"]
        elif op == "clear":
            result = [value["name"] for value in collection.clear()]
        elif op == "snapshot":
            result = [value["name"] for value in collection]
        elif op == "length":
            result = len(collection)
        else:
            raise AssertionError(op)
        output.append(result)
    return output


class DisposableListTests(unittest.TestCase):
    def test_callback_dispatch_observes_removal_and_addition(self):
        callbacks = DisposableList()
        called = []

        def diana():
            called.append("diana")

        def alice():
            called.append("alice")
            unregister_bob()
            callbacks.add(diana)

        callbacks.add(alice)
        unregister_bob = callbacks.add(lambda: called.append("bob"))
        callbacks.add(lambda: called.append("charlie"))
        for callback in callbacks:
            callback()
        self.assertEqual(called, ["alice", "charlie", "diana"])
        self.assertFalse(unregister_bob())

    def test_duplicate_handles_and_latest_removal(self):
        value = object()
        collection = DisposableList()
        first = collection.add(value)
        second = collection.add(value)
        self.assertTrue(collection.remove(value))
        self.assertFalse(collection.remove(value))
        self.assertFalse(second())
        self.assertEqual(len(collection), 1)
        self.assertTrue(first())
        self.assertFalse(first())

    def test_named_typescript_scenarios(self):
        for case in FIXTURE["cases"]:
            with self.subTest(case=case["name"]):
                self.assertEqual(run(case["operations"]), case["expected"])

    def test_seeded_typescript_scenarios(self):
        for case in FIXTURE["generated"]:
            with self.subTest(seed=case["seed"]):
                result = run(operations(case["seed"], case["steps"]))
                encoded = json.dumps(result, separators=(",", ":")).encode()
                self.assertEqual(hashlib.sha256(encoded).hexdigest(), case["sha256"])

    def test_identity_never_calls_user_hash_or_equality(self):
        class Hostile:
            def __eq__(self, other):
                raise AssertionError("value equality must not be called")

            def __hash__(self):
                raise AssertionError("value hashing must not be called")

        first, second = Hostile(), Hostile()
        collection = DisposableList()
        collection.add(first)
        collection.add(second)
        self.assertTrue(collection.remove(first))
        self.assertIs(next(iter(collection)), second)
        self.assertFalse(collection.remove(first))

    def test_unhashable_equal_objects_are_distinct(self):
        first, second = {}, {}
        collection = DisposableList()
        collection.add(first)
        collection.add(second)
        self.assertTrue(collection.remove(first))
        self.assertEqual(len(collection), 1)
        self.assertIs(next(iter(collection)), second)

    def test_dropping_disposer_does_not_remove_registration(self):
        value = object()
        collection = DisposableList()
        collection.add(value)
        gc.collect()
        self.assertIs(next(iter(collection)), value)

    def test_deleted_value_is_not_retained_by_disposer_or_live_iterator(self):
        class Value:
            pass

        value = Value()
        reference = weakref.ref(value)
        collection = DisposableList()
        dispose = collection.add(value)
        iterator = iter(collection)
        del value
        self.assertIsNotNone(reference())
        self.assertTrue(dispose())
        gc.collect()
        self.assertIsNone(reference())
        self.assertFalse(dispose())
        self.assertEqual(list(iterator), [])

    def test_clear_releases_values_after_returned_snapshot_is_dropped(self):
        class Value:
            pass

        collection = DisposableList()
        value = Value()
        reference = weakref.ref(value)
        collection.add(value)
        iterator = iter(collection)
        del value
        cleared = collection.clear()
        self.assertIsNotNone(reference())
        del cleared
        gc.collect()
        self.assertIsNone(reference())
        self.assertEqual(list(iterator), [])

    def test_invalid_key_failure_preserves_source_partial_mutation(self):
        for case in FIXTURE["invalidKeys"]:
            with self.subTest(value=case["value"]):
                collection = DisposableList()
                with self.assertRaises(TypeError) as caught:
                    collection.add(case["value"])
                self.assertEqual(type(caught.exception).__name__, case["error"])
                self.assertEqual(len(collection), case["length"])
                self.assertEqual(list(collection), case["snapshot"])
                self.assertEqual(collection.remove(case["value"]), case["deleted"])
                self.assertEqual(collection.clear(), case["cleared"])
                self.assertEqual(len(collection), case["finalLength"])

    def test_fork_does_not_offer_unshift(self):
        self.assertFalse(hasattr(DisposableList(), "unshift"))


if __name__ == "__main__":
    unittest.main()
