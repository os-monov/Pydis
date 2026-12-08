# Incremental local persistence

Local persistence requires macOS or Linux: atomic publication includes POSIX
directory syncing. Windows wheels support in-memory agents only.

`JsonlPersistence` requires Sessions. `save()` starts tracking a session and
persists its current events; `load()` restores and tracks an existing log. Live
appends enqueue immutable events for an owned background writer. `flush()`,
session removal and shutdown join those writes. Unsaved sessions stay in memory.
Optional immutable session metadata is stored in the typed version-2 header.
Headers without metadata remain readable; older readers may reject headers
containing this new field. Metadata validation precedes recovery repair and
session publication.

```python
from pydis.harness import Harness
from pydis.plugins import JsonlPersistence, Projection, Sessions
from pydis.plugins.sessions import Message, MessageEvent

harness = await (Harness().plugin(Sessions).plugin(Projection)
    .plugin(JsonlPersistence, {
        'directory': '.pydis/sessions',
        'compression': 'zstd',  # 'none' by default
    }).build())
try:
    session = harness.sessions.create('demo')
    await harness.ctx.persistence.save(session)
    session.append(MessageEvent(role='user', items=(Message('user', 'Hello'),)))
    await harness.ctx.persistence.flush(session)  # Or flush() for all tracked sessions.
    session.remove()
    restored = await harness.ctx.persistence.load('demo')
    assert harness.ctx.projection.view(restored).items[0].content == 'Hello'
finally:
    await harness.aclose()
```

Save, load, flush and close are asynchronous APIs. Compression, serialization,
file writes, fsync, reading and physical repair run in worker threads. Each session
has one strongly owned writer task, which batches pending events and serializes
its disk operations. Live append stays synchronous and only enqueues work.
Background writes coalesce for up to 10 ms. Explicit flushes, session removal,
and shutdown wake the writer immediately; they do not wait for that timer.
Buffered events become durable after successful disk synchronization; callers use
`await flush()` as the explicit durability barrier in benchmarks and applications.

Cancelling a flush/save waits for its disk work to settle before raising
`CancelledError`; repeated cancellation cannot detach the worker. Other waiters
can still join the same work. A cancelled load joins its read/repair operation and
does not publish a Session. Service shutdown rejects new operations, waits for
active reads, drains writers, and remains joined even if its waiter is cancelled.
Session removal starts a final drain; reloading the ID joins it first.

## Storage and ownership

The required directory is resolved during settings validation and created on
first save. Filenames hash the session ID using SHA-256, with `.jsonl` or
`.jsonl.zst` according to the configured representation. `path(id)` exposes the
location. This is a trusted local directory, not a filesystem sandbox.

The version-2 header contains `format: "pydis.session"`, `version: 2`, `id`,
and optional `metadata`. Unknown fields are rejected. Complete event envelopes
follow, one per newline-terminated JSON record. Events may carry `source`;
missing/null sources remain unknown on replay. New appends fill missing sources
with the session ID. Older readers reject this optional envelope extension.
There is no mutable total count: subsequent flushes append only new records and
retain the original file prefix and inode. The old version-1 snapshot format is
rejected; this implementation does not migrate those files. Switching
compression selects a different filename, not an automatic conversion.

Persistence uses independent checksummed Zstandard frames,
with level 2 for batches of at least 256 KiB and level 13 for smaller batches.
This is a different compression policy from the reference's level 3. The faster
large-batch strategy compressed the repetitive histories better; the denser
small-batch strategy reduced checkpoint overhead. The frame layout is unchanged:
one header frame,
then one frame per nonempty flush batch. Empty flushes do not add frames. The
[python-zstandard decompressor](https://python-zstandard.readthedocs.io/en/latest/decompressor.html)
checks frame completion and exposes unused bytes for concatenated-frame decoding.
Compression does not change the logical event format.

Each writer belongs to one Session identity and one Sessions service scope.
Derived Context views share it; an isolated Sessions service needs its own
persistence installation. Saving a new session with an existing disk ID refuses
to overwrite the file: load that ID to continue it. This backend assumes a single
writer per path. File-size checks catch stale append positions but are not locks;
cross-process leases and concurrent same-directory writers are not supported.

## Flush and failure behavior

Initial creation writes and fsyncs a temporary file, publishes it with an atomic
no-clobber hard link, and fsyncs the parent directory. Temporary files are removed
on ordinary success/failure. Process death may leave an unused temporary file;
it is never treated as a session log. As usual, storage guarantees depend on the
filesystem honoring fsync; directory-tree creation is not a general power-loss
transaction.

Later flushes serialize only buffered events, append, and fsync the file before
advancing the durable cursor. Partial writes or fsync failures attempt to truncate
and sync the old prefix. Pending events survive a successful rollback and can be
retried without duplication. If rollback fails, or initial publication has an
uncertain sync outcome, the writer refuses blind retries. Stop the writer and
inspect/reload the file with a fresh service before continuing.

`flush()` joins all tracked writers and aggregates failures. Background failures
are logged and leave pending data intact. An explicit flush retries a finished
failed attempt; failures during that flush propagate. A failed removal drain keeps
its writer until a successful retry or shutdown. Core teardown may log cleanup
errors, so explicitly await `flush()` or `close()` when the caller needs to handle
a durability failure. A failed initial save detaches an unmaterialized writer;
its events remain in the in-memory Session for another save attempt.

## Reload and limits

The codec returns a typed `DecodedLog`: a separate `SessionHeader`, an immutable
tuple of concrete `SessionEvent` objects, and optional `truncate`/`tail` recovery
instructions. `decode()` rejects incomplete tails; `recover()` can describe a
repair. `records()` decodes event-only JSONL into `list[SessionEvent]`; it does not
mix the file header with events or return raw dictionaries. This changes the
in-process API, not the version-2 file format.

The required Rust codec decodes JSON and retains canonical core event payloads
in immutable Rust storage, materializing fields on access. Other supported
event schemas go through their Python constructors after Rust JSON decoding.
Request configuration, queues, titles and subagent projections retain their
existing validation and typed values. Generic `source` survives both paths;
message `attribution` remains a separate payload property. `record()` parses one
raw object (including explicit null fields) for header validation. See
[codec ownership and builds](event-codec.md).

Loading validates headers, duplicate keys, JSON values, complete records/frames,
Zstandard checksums, contiguous sequences and session cross-event references
before publishing a session. It restores event timestamps, IDs, model selection,
and projected conversation history. Historical events do not re-emit live append
notifications. Normal creation listeners and caller-owned cleanup still apply.
Provider credentials are never persisted; install them separately to resume runs.

Recovery distinguishes incomplete physical tails from complete corruption:

- Plain JSONL retains complete newline-terminated records and discards only the
  incomplete final record, including any partial UTF-8 bytes.
- Zstandard first scans frame structure. Complete frames must decode and pass
  checksums. An incomplete final frame can contribute complete decoded JSONL
  records; the remaining partial record is discarded. An incomplete header is
  never accepted as an empty session.
- Complete malformed records, invalid event sequences/references, bad checksums,
  invalid magic and reserved structural fields reject without modifying the file.

After validating the recovered history, load builds a repaired file from the
original complete prefix plus freshly encoded recovered tail records. It fsyncs
and atomically replaces the file before publishing a Session. Repair is the only
operation that replaces an existing file; ordinary appends retain its prefix and
inode. Failed pre-publication repair preserves the original bytes. This atomic
replacement differs mechanically from the source's truncate/rewrite repair, while
preserving valid records. A cancelled load may finish physical repair but never
publishes a Session.

Removing an entire valid trailing record/frame is indistinguishable from a shorter
valid log; there is no external committed-length manifest. Plain JSONL has no
checksum. Reload reads/decompresses the complete file in memory, and final session
validation/publication runs on the event-loop thread. Cross-process locking,
read-only handles, catalogs, migrations and fork storage remain out of scope.

Reference: `packages/session/session-persistence-jsonl/src/{index,zstd,storage}.ts`
and `packages/session/session-persistence/src/handle.ts` at
`2e39e70496aa02986ca6a820c5d497e816b69d7e`. The pinned backend also provides leases, read/write handles, catalogs, migrations
and fork storage. Those guarantees and its wire schema are not claimed here.

`tools/persistence_oracle.mjs` executes the actual pinned frame primitives.
`tests/fixtures/persistence-zstd.json` records source hashes, compressed artifact
hash, Node version, and checksummed frames. Tests decode those frames and continue
the log in Python. Every byte truncation is compared against the source scanner
and recoverable record count. The oracle also accepts Python frames for reverse decoding:

```sh
node --experimental-transform-types tools/persistence_oracle.mjs CHECKOUT OUTPUT [PYTHON_FRAMES]
```

This verifies codec interoperability, not full storage parity or a speedup.
## Execution durability

Install `Durability` alongside the session, persistence, loop, tool and LLM
plugins to await stored history before each loop step, model request and
session-associated tool dispatch:

```python
from pydis.plugins import Durability

# Add this to the configured harness builder before build():
builder.plugin(Durability)

# Attach a new session before executing it; loaded sessions are already attached.
await app.ctx.persistence.save(session)
await session.run("Read the project files")
```

The plugin drains the existing persistence writer; it does not add another
buffer, timer or storage format. The `tools/execute` hook keeps both the call
and session arguments, with a small adapter forwarding the session to flush.
Flush failures prevent model/tool dispatch, and execution checks cancellation
after the awaited hooks. Calls to the LLM service outside the loop do not emit
the loop's `llm/request` hook. Tools invoked without a session have no session
history to flush.

Turn completion alone is not a durability acknowledgement: responses and
results drain in the background, at a subsequent boundary, on explicit flush,
or at shutdown. Flush explicitly before reading the final history from disk.
This policy does not provide exactly-once external effects: a process can fail
after a tool succeeds but before its result is stored.

The name **checkpoint** is reserved for saved reconstruction state, and
**compaction** for conversation/model-input management. Neither is implemented
by Durability.
