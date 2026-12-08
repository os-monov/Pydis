# Session snapshots

Install `SessionSnapshots` alongside Sessions, Projection and JsonlPersistence.
Its service is exposed through the caller-bound `sessions.snapshots` accessor:

```python
from pydis.plugins import SessionSnapshots

builder.plugin(SessionSnapshots)
app = await builder.build()
snapshot = await app.sessions.snapshots.get("research")
print(snapshot.id, snapshot.cursor, snapshot.source)
print(snapshot.events)
print(snapshot.views["session_list_metadata"])
```

`SessionSnapshot` is a frozen object containing `id`, immutable `metadata`, the
last included event sequence (`cursor`, -1 when empty), read-only `events`,
immutable exported projection `views`, and a `source` of `live` or `stored`.
Events and views describe the same synchronous history boundary. Later events,
cache eviction, and plugin shutdown do not invalidate returned snapshots.
There is no retain/close protocol and no executable Session on the result.

Live sessions take precedence. Otherwise, the plugin reads a validated stored
prefix using `persistence.load(id, publish=False)`. This does not publish a live
session, create a writer, execute queued work, repair the file, or automatically
balance an unfinished turn. Missing files and corruption raise; unfinished
stored turns raise `ValueError` pending explicit recovery. A live snapshot can
include unflushed events; a stored snapshot contains only the readable disk
prefix. Flush explicitly when final durability is required.

The cache retains at most five reconstructed sessions. Each stored lookup checks
device, inode, size and nanosecond modification/change timestamps. Initial reads
check the revision before and after loading and retry if it changed. A new
persistence instance invalidates reuse. Returned event snapshots retain their
log independently of cache ownership; retaining snapshots can retain memory.

`get(id, projections=False)` skips projection exports. By default, registered
JSON exporters supply `views`; the built-in conversation projection has no
exporter and remains available through `projection.view(session)`. The plugin
adds `session_list_metadata` with `blank` and `lastPromptAt`. Snapshot exporters
must be synchronous and must not mutate session history; detected history
mutation rejects the snapshot rather than returning inconsistent data.

The accessor fails clearly if SessionSnapshots is missing or belongs to a
different isolated Sessions scope. Snapshotting is an in-memory read operation,
not a persisted reconstruction checkpoint or conversation compaction.
