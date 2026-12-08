# Session projections

`Projection` is the service plugin. `ProjectionView[Event]` describes an object
that consumes events with `apply(event)`. `Projector[View]` describes the returned
registration/reader: `key`, `view(session)`, and `unregister()`.

```python
from pydis.harness import Harness
from pydis.plugins import Projection, Sessions
from pydis.plugins.sessions import Message, MessageEvent

async def example():
    harness = await Harness().plugin(Sessions).plugin(Projection).build()
    try:
        session = harness.sessions.create('demo')
        session.append(MessageEvent(role='user', items=(Message('user', 'Hello'),)))
        view = harness.ctx.projection.view(session, 'conversation')
        request_input = [item.to_dict() for item in view.items]
        assert request_input == [{'type': 'message', 'role': 'user', 'content': 'Hello'}]
    finally:
        await harness.aclose()
```

The service installs `ConversationView` automatically. It preserves conversation
items in log order and also reads `message.items` from identified user, assistant
and tool-result records. It ignores stream chunks, audit attempts, tool-call
metadata for assistant-linked calls and turn/step markers. Standalone tool calls
project their request once, since no assistant message contains it. The newest system record replaces earlier system
messages at the head of history; an empty system record clears the prompt. Its `items` property is a tuple
of frozen items: retaining that tuple retains a snapshot. The view itself is a
live object that changes as events arrive. Callers must treat views as read-only.

## Custom views and projectors

```python
from pydis.plugins.events import Event

class EventCount:
    def __init__(self, id: str):
        self.count = 0

    def apply(self, event: Event) -> None:
        self.count += 1

# Inside a plugin declaring requirements = ('projection',):
projector = ctx.projection.register('event_count', EventCount)
view = projector.view(session)  # EventCount, inferred from the factory.
projector.unregister()         # Stops eager updates and releases the key.
view = projector.view(session)  # Retained projector catches up on demand.
```

The factory receives the session ID as a string and must return a fresh view
per call. It never receives or retains the Session object. Registration replays existing visible sessions, then session notifications
advance each view. `SessionProjector` implements the `Projector` protocol using
weak Session keys, each mapped to a `ProjectionCursor`. The cursor owns the
source ID, view, next-event offset, and recursion guard, including during factory creation.
The projector retains its registration Effect as `_cleanup`. Reads catch up
to the event snapshot taken at their start. Missing or released registry keys
raise `KeyError`; register a custom view and retain its typed projector when a
statically precise result type is needed.

`apply(event)` mutates the view and must return None. Validate before mutation:
**a failed apply must leave the view unchanged**. The projector advances the
cursor only on success; a failed event is retried. It cannot roll back arbitrary
custom object mutations. `ConversationView` parses first and assigns its new tuple
only after success. Views must not append events, mutate registrations, perform
async work, or retain their Session. Factories/apply methods returning awaitables
are rejected, and unstarted coroutine results are closed.

## Ownership

Registration belongs to the calling Context's Fiber. Closing that owner removes
the registry entry and listener; provider shutdown unregisters all projectors.
`unregister()` is idempotent. Retained projectors still read with their original
factory/cache. Re-registering a key creates independent views. Weak cache keys
do not own Sessions, though active session cleanup registrations retain them.

Duplicate keys fail. Initial replay failures roll back the registry entry and
listener. Eager update failures are logged by session publication: the event stays
committed, and other listeners continue. Explicit reads propagate errors. Session
notification filtering keeps isolated stores from driving other scopes; explicit
reads can still accept any retained Session, including removed sessions.

## Scope and reference

Source inspected: `packages/session/session-projection/src/index.ts` at
`2e39e70496aa02986ca6a820c5d497e816b69d7e`. Weak caches, event cursors, ownership,
and retained readers follow that structure. The mutable view/factory interface
and Responses conversation representation are deliberate Python adaptations;
there is no claim of full source parity.

Deferred: shared duplicate-key registrations, state schemas/versions, checkpoints,
restore, client change feeds and wire views, summary selection, and fork prefixes.
Event snapshots and growing item tuples allocate; the
[benchmark suite](../benchmarks/harness/README.md) measures the exercised workloads.

`view.tools.validate()` checks the recorded tool-call history for duplicate pending
calls, unmatched results, or unresolved calls. It raises `ValueError` when the
conversation needs recovery; it does not validate the registry of available tools.

The conversation view accumulates items in a mutable list and exposes a cached
immutable tuple through `view.items`. Appending invalidates that cache. The next
read builds a new tuple; existing request inputs retain their previous contents.
This snapshot is an in-memory collection, not a persistence checkpoint.

## Exported snapshots

`register(key, factory, snapshot=exporter)` optionally supplies a synchronous
JSON exporter for that view. `projection.snapshot(session)` advances the
registered views and freezes exported values into one read-only mapping. Views
without exporters are omitted from that mapping and remain available through
`view()`. Async exporters and exporters that change the session log are rejected.
Exporters must not mutate history; rejection does not undo their side effects.
See [SessionSnapshots](session-snapshots.md) for live/stored snapshot retrieval.

## Filtering by source

A view can use its injected ID to select events originating in that session:

```python
class OwnEvents:
    def __init__(self, id: str):
        self.id = id
        self.count = 0

    def apply(self, event: Event) -> None:
        if event.source == self.id:
            self.count += 1
```

All projections still advance incrementally through the log. Filtering belongs
to the view; unknown sources do not match. Conversation views intentionally
include inherited history. This works for interleaved sources, not only a seed
prefix.

Migration in 0.3.0: projection factories now accept one `str` argument. For views
that do not need it, register `lambda source: ExistingView()`. Factory errors
still propagate, failed construction can be retried, and recursive reads are
rejected. This injected-ID API is a deliberate Python adaptation.
