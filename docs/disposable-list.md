# DisposableList

An ordered collection of independent registrations with live iteration and
reverse-order clearing. Disposing a registration returns whether that
registration existed.

Python exposes `add`, `remove`, `clear`, `len()` and normal iteration.
The source oracle's `push`, `delete` and `length` operations map to those Python
names in the test adapter; the underlying behavior is unchanged. Values compare
by identity, never `__eq__` or `__hash__`; dictionaries, lists and callbacks are
valid values. Primitive scalars are rejected by `add` after insertion, matching
the source Map-before-WeakMap failure order: the value remains iterable and
clearable, but cannot be deleted by value. Dropping a returned
disposer does not call it. A second registration of the same object gets a new
sequence number. `remove(value)` removes the latest registration only; after it
is removed, another `remove(value)` does not fall back to an older duplicate.

## Representation and language adaptations

JavaScript Map permits insertion and removal during iteration. Python dict
iterators do not, so pydis uses a linked sequence plus a sequence-number lookup
and an identity-to-latest-sequence lookup. Appending and removing a registration
are O(1); iteration and clear are linear. The linked end marker becomes the next
entry on append. Iterators parked there can observe that append, including after
clear or removal; an iterator that has already returned StopIteration remains
exhausted. Removed nodes retain forward links for existing cursors, but release
their values immediately. New iterators start at the first live node.

The latest-sequence index is cleaned when its registration is removed. The
reference WeakMap instead retains a weak stale sequence number. Both produce the same
public lookup result, including duplicate behavior. pydis never retains values
solely through that identity index, and addresses cannot be reused while their
active entry still holds the original object. Python's WeakKeyDictionary would
reject ordinary dictionaries and consult user hashing/equality, so it would not
preserve this contract.

## Executable evidence

`tests/fixtures/disposable.json` contains results from the actual TypeScript
class: seven named cases and 128 seeded mutation programs of 96 operations each.
Five additional invalid-key traces preserve this partial mutation on failure.
Python replays the same operations and compares full named traces and generated
trace digests. Additional tests cover hostile equality/hash methods, equal
unhashable objects, dropping disposer handles, value release and invalid keys.

Regenerate or check with the pinned checkout and its installed tsx loader:

```sh
node --import /absolute/harness/node_modules/tsx/dist/esm/index.mjs \
  tools/disposable_oracle.mjs /absolute/harness --check
```

The generator checks the exact source revision and clean tracked files, imports
`utils.ts` directly, and hashes that source, the executed Cosmokit dependency,
its manifest and lockfile. The recorded Node version is part of the fixture.
No full runtime compatibility or performance claim follows from these tests.
