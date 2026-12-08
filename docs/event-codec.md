# Event codec ownership and builds

pydis ships one required Rust extension, `pydis.codec`, built through PyO3
and Maturin. Python owns the framework, plugins, event classes, session
relationships and persistence lifecycle. Rust handles JSON decoding, immutable
JSON snapshots, and conservative validation of canonical core payloads and
streams. Encoding still uses Python's JSON encoder; Zstandard framing and
recovery remain in the persistence plugin.

There is no backend flag, optional native import or Python JSON decoder fallback.
Source and editable installs require a Rust toolchain with `cargo` on PATH:

```sh
python -m pip install -e '.[terminal]'
python -m unittest discover -s tests -v
```

The extension targets the CPython 3.11+ stable ABI. A compatible binary wheel
does not need a compiler to install. To build local wheel and source artifacts:

```sh
python -m pip install 'maturin>=1.9,<2'
RUSTFLAGS="--remap-path-prefix=$HOME=/build" \
  maturin build --release --strip --sdist --out dist
```

For distributable wheels, remap local source paths as above and strip symbols.
Add mappings for checkout or Cargo directories outside your home directory.
Stripping alone does not remove paths embedded in Rust panic messages.

## Public codec classes

```python
from pydis.codec import Record, Stream, Payload

raw = Record.encode({'message': 'Hello', 'source': None})  # bytes, no newline
record = Record.decode(raw)                              # dict[str, object]
batch = Record.decode(raw + b'\n', many=True)            # list[dict[str, object]]

records = [{'time': 0, 'update': {'type': 'ResponseFinished'}}]
assert Stream.valid(records)                            # definitive boolean
Stream.validate(records)                                # raises on invalid input
frozen = Payload.freeze({'arguments': ['example']})      # detached immutable JSON
```

`Record` and `Stream` group stateless codec operations; callers do not need to
instantiate them. `Record.decode()` parses exactly one JSON object and rejects
duplicate keys or trailing data. `Record.decode(data, many=True)` parses
newline-terminated JSONL and returns a list of dictionaries; empty input returns
an empty list, while incomplete records reject. Both modes preserve original
envelope keys, including explicit null fields. Canonical event dictionaries in
batches retain their `data` as a read-only lazy `Payload`; typed event construction
belongs to Sessions. `Record.encode()` can re-encode these payloads and their
immutable nested mappings. It uses the existing Python JSON
encoder, returns UTF-8 bytes without a newline, and rejects nonfinite numbers.
Persistence adds JSONL framing and compression.

`Stream` validates recorded model updates, not a session's JSONL file.
`valid()` returns false for malformed records; `validate()` preserves the
underlying validation exception. Both accept iterables and consume iterators
once. Canonical inputs use Rust validation; other representations use the
existing Python domain rules. Unexpected iterator/runtime failures propagate.

A decoded `Payload` is already validated for its event type. Use
`payload.matches(event_type)` to check whether it can be reused for that type;
this checks the stored type without revalidating or materializing its fields.
The canonical acceptance predicate remains private. Public persistence callers
receive concrete typed events through `SessionEvent.from_dict()`, which reuses
validated lazy payloads without materializing their fields.

## Typed persistence boundary

The public codec keeps the header separate from concrete session events:

```python
from pydis.plugins.persistence.codec import JsonlCodec, SessionHeader
from pydis.plugins.sessions import Message, MessageEvent

codec = JsonlCodec('none')
event = MessageEvent(role='user', items=(Message('user', 'Hello'),)).update(
    seq=0, time=1, source='example',
)
wire = codec.encode([SessionHeader('example').to_dict(), event.to_dict()])
decoded = codec.decode(wire)
assert decoded.header.id == 'example'
assert isinstance(decoded.events[0], MessageEvent)
assert decoded.events[0].source == 'example'
```

`records(bytes)` accepts event-only JSONL and returns `list[SessionEvent]`.
`decode(bytes)` and `recover(bytes)` return `DecodedLog`, including the typed
header, event tuple, and recovery instructions. `record(str)` parses exactly
one newline-terminated raw object and preserves explicit null fields; it does
not construct an event. Cross-event validation still runs before a restored
session is published or its damaged tail is repaired.

## Lazy payloads and validation

Canonical core records can retain their JSON trees in a read-only Rust `Payload`.
Individual fields materialize as immutable Python values when accessed; the
payload caches them for subsequent reads. Message items and tool calls retain
their existing Python caches. `event.update(...)` shares immutable payload and
parsed values while preserving the concrete event class and source semantics.

Other valid JSON takes the general Rust decoding path. Python domain constructors
then validate and normalize it. In particular, request/config, queue, title and
subagent records keep their current constructors and typed state. This avoids
silently bypassing domain initialization as new event schemas are added.

Both paths preserve generic `Event.source`. Missing or null legacy sources stay
unknown on replay. Message `attribution` is separate: its stored location remains
`data.message.source`. The exported projection keys remain `subagents.list`,
`subagents.identity` and `subagents.timing`.

The general decoder preserves large integers, signed zero and Unicode (including
escaped lone surrogates) until the appropriate schema validates the result. Event
snapshots still reject unsafe integers, negative zero, nonfinite numbers, cycles
and non-JSON objects. Duplicate JSON keys reject during decoding. Tests compare
parser behavior with the standard library and compare native payload acceptance
with Python constructors, including malformed inputs and newer event domains.

See the [benchmark suite](../benchmarks/harness/README.md) for workloads,
measurement boundaries and current results.
