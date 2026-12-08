# Recorded events

```python
from pydis.core.utils import Log
from pydis.plugins.events import Event

log = Log[Event]()
event = Event.create('job/finished', log.seq, {'result': 'done'}, source='worker-7')
log.append(event)
restored = Event.from_dict(event.to_dict())
```

`Event` is a data type, not a registered plugin or a dispatched Core event.
It carries a string `type`, zero-based `seq`, Unix-millisecond `time`, and JSON
`data`, plus an optional `source`. Event names are unrestricted. `Log` enforces contiguous sequence numbers;
Event validates individual metadata and payload values.

`create()` freezes detached plain JSON into immutable mappings/tuples. `snapshot()`
exposes the same JSON operation to schemas and tool arguments without depending
on Sessions. The required Rust binding performs validation and freezing; Python
owns the Event API and domain types. See [codec ownership](event-codec.md). Cycles, non-JSON objects, non-string mapping keys, nonfinite numbers,
negative zero, and integers outside the exact JavaScript range are rejected.
`to_dict()` exports detached mutable JSON. `from_dict()` requires the complete
envelope (`type`, `seq`, `time`, `data`, and optional `source`), preserving
timestamps and rejecting missing required or unknown fields. A source is a
nonempty string; `None` means unknown or not yet assigned and is omitted on export.
Use these factories at boundaries: direct dataclass construction, as before,
does not validate or freeze its inputs.

Sessions separately defines `SessionEventType`. Its append and replay paths
validate supported names and parse conversation items before committing events.
Consequently a generic Event can represent `job/finished`, but seeding a Session
with it fails before session publication. Older supported records without `source` continue to load with unknown provenance;
readers predating this field reject sourced records. The event envelope extension
also applies within the existing version-2 session format. No file rewrite is needed.

Import migration:

```python
from pydis.plugins.events import Event, JsonValue
from pydis.plugins.sessions import SessionEventType
```

These replace the old SessionEvent, session EventType and session JsonValue
imports. There are no compatibility aliases or additional service registrations.

## Source identity

`source` identifies the logical source that originally produced the event.
It is generic: a job, stream, session, or other producer can supply its own ID.
It is not a tenant identifier or an authorization boundary; producers sharing a
log must choose distinguishable IDs.

Sessions fill a missing source with `session.id` on append. Appending a sourced
event to another session preserves its source while assigning the destination's
sequence and append time. Seed/replay preserves the entire original envelope,
including `None` for old events; the destination is not evidence of origin.

`event.update(seq=..., time=..., source=...)` returns the same concrete type
with shared immutable payload and parsed values. Omitting `source` (or passing
`None`) preserves the existing source. An explicit nonempty source replaces it.
New typed drafts may omit a source; Session assigns it when committed.

Message attribution remains separate from this generic origin. In 0.3.0, the
former `MessageEvent.source` mapping and constructor argument are named
`attribution`. The stored payload remains `data.message.source`; only the
Python API changes. For example:

```python
event.source       # "session-1", or None before attribution
event.attribution  # {"kind": "user"}, or model/tool/runtime attribution
```
