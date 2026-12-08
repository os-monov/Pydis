# Session event-log foundation

`Sessions` is a Service plugin registered as `sessions`. Install it with
`Harness().plugin(Sessions)` and access it through `harness.sessions` or
`ctx.sessions`.

```python
session = harness.sessions.create("demo")
started = session.append("turn/start", {"turn": 1})
finished = session.append("turn/end", {"turn": 1, "reason": {"kind": "completed"}})
assert started.seq == 0
assert finished.seq == 1
assert session.seq == 2
assert harness.sessions.get("demo") is session
```

`create(id=None)` generates `session-N` IDs when omitted, skipping occupied IDs.
Explicit IDs must be nonempty strings and unique among live sessions.
`create(..., metadata={...})` accepts a plain JSON object without an `id` key.
Metadata is detached from caller-owned containers and exposed through the
read-only `session.metadata` property, with immutable nested mappings/tuples.
It is fixed at creation and stored in the session header by JsonlPersistence;
older headers without metadata restore an empty mapping. See
[working-directory context](working-directory.md) for a consumer of `cwd`.
`get(id)` returns the live Session or None; `list()` returns a tuple in insertion
order. `session.events` is a read-only `SessionEvents` snapshot; old snapshots remain unchanged
when more events are appended. Event fields are `type`, `seq`, `time` (Unix
milliseconds), and `data`. Sequence numbers begin at zero.

Supported events are `turn/start`, `turn/end`, `step/start`, `step/end`,
`user/message`, `system/message`, `assistant/message`, `assistant/attempt`,
`tool/call`, `tool/result`, `model/selected`, `queue/append`, `queue/pop`, and
`request/config`, `session/title`, `session/end-seed`, `subagent/catalog`, and
`subagent/descriptor`. See [subagent catalogs](subagents.md) for the latter schemas
and source-ID filtering of inherited catalog entries.
Payloads must be plain JSON values: dicts with string keys, lists, strings, bools,
None, finite numbers, and integers within the exact JavaScript numeric range.
Negative zero, cycles, custom objects, and other lossy values are rejected before
commit. Data is copied into read-only mappings and tuples. Event-specific turn/step
payload schemas are not yet enforced; no model-message history is derived here.

## Typed history queries and turn state

With the optional [SessionSnapshots plugin](session-snapshots.md),
`await sessions.snapshots.get(id)` reads a fixed live or stored view without
starting execution. [SessionTitle](session-title.md) optionally generates a
fallback title; `session.title` reads the latest recorded title with or without
that generator installed.

```python
previous = session.events.latest(type="system/message")  # MessageEvent | None
config = session.events.latest(type="request/config")   # RequestConfigEvent | None
new_events = session.events.since(offset)                # tuple[SessionEvent, ...]
turn = session.turn                                     # Turn | None
if turn is not None:
    print(turn.number, turn.open)
```

History supports iteration, indexing and slicing, but not mutation. `latest()`
scans backward in O(n) and returns None if absent. A future O(1) index would use
additional memory and must preserve snapshot boundaries. `since(offset)` returns
only the suffix from that sequence offset, rejecting offsets outside the snapshot.
Snapshots retain a read-only prefix of the append-only backing log without copying
the entire history on every query.

`Turn` is an immutable snapshot of recorded execution, available without installing
Loops. It is None before the first turn starts; after a turn finishes its number
remains available with `open=False`. Replay reconstructs it from lifecycle events.

`event.update(seq=42, time=timestamp)` returns a new event of the same concrete type,
sharing its immutable payload and parsed values. The original is unchanged. It
validates the new envelope but does not append, persist or notify listeners.
`session.append(event)` uses this operation for validated events while assigning
its own sequence and time.

## Ownership and notifications

A created session belongs to the calling Context's Fiber, not automatically to the
Sessions provider. A plugin declaring `requirements = ("sessions",)` can create
sessions through its bound service; closing that plugin removes its sessions.
Existing handles can still read the retained log but cannot append after removal.
Root-created sessions live until the root closes.

- `session/created(session)` runs after lookup registration, before appends are
  enabled. A synchronous failure rolls back registration and emits disposal.
- `session/event(session, event)` runs after commit. Listener selection and internal
  dispatch validation happen before commit. Observer failures are logged, and
  later selected observers still run. Append cannot reenter during publication.
- `session/disposed(session)` runs after removal. Observer failures are contained.

Callbacks in pydis must be synchronous. An awaitable is rejected on
creation or logged on observation; coroutine objects are closed rather than left
unawaited. This differs from the source's promise-returning observer support.
Isolated `sessions` service labels filter notifications; unfiltered listeners
bypass that filter. Full source scope carriers are not implemented here.

Closing an owning Fiber during creation or append defers session removal until
the current publication ends. Selected listeners finish before disposal. Creation
rollback owns its detach callback before user observers run.

## Plugin boundaries

Sessions owns the event log and synchronous notifications. Add
[projections](projections.md) for model-input history,
[persistence and durability](persistence.md) for storage, and
[loops](loops.md) for `session.run()`. Creating a session does not run an agent.
Observers must be synchronous; batch append and multimodal items are unsupported.

Four executed comparisons in `tests/fixtures/session.json` cover snapshot/order,
owner closure during append, creation rollback, and dispatch/listener snapshots.
`tools/session_oracle.mjs` requires the pinned clean reference revision and records
hashes of the compiled modules and their statically imported dependencies plus
key source files. Run it with the pinned Node runtime and checkout path; `--check`
verifies the committed fixture. Timestamps are excluded from trace comparisons.
Python container types, ID validation, integer bounds, observer behavior, and the
restricted initial event vocabulary are explicit adaptations or limits, not full
Sessions parity claims.


## Package layout

```text
pydis/plugins/sessions/
  __init__.py  Public Sessions, Session, and event types
  store.py     Sessions service: creation, lookup, ownership
  session.py   Event log, append, and publication lifecycle
  history.py   Read-only SessionEvents snapshots and typed queries
  events/      Typed envelopes, per-event validation and deserialization
    base.py       SessionEvent and SessionEventType
    message.py    MessageEvent
    assistant.py  AssistantMessageEvent and AssistantAttemptEvent
    tool.py       ToolCallEvent and ToolResultEvent
  messages.py  Responses-format conversation item types
  turns.py     Turn snapshots and TurnEventType
  step.py      StepEventType
```

Import the plugin with `from pydis.plugins.sessions import Sessions` and queue it
with `Harness().plugin(Sessions)`. Turn and step modules define event vocabulary;
they are not separately registered plugins or execution engines. `SessionEventType`
lists the supported stored event names.

## Conversation items

Messages are data types, not plugins. `Sessions` stores their events; the
[Projection plugin](projections.md) interprets them. This plugin supports the text-only
[Responses input format](https://developers.openai.com/api/reference/resources/responses/methods/create):

```python
from pydis.plugins.sessions import (
    Message, FunctionCall, MessageEvent, AssistantMessageEvent,
    ToolCallEvent, ToolResultEvent,
)

session.append(MessageEvent(role="user", items=(Message("user", "Read notes.txt"),)))
call = session.append(ToolCallEvent(call=FunctionCall(
    "call_1", "read_file", '{"path":"notes.txt"}',
)))
session.append(ToolResultEvent(
    call_seq=call.seq, call_id="call_1", output="Hello from the notes",
))
session.append(AssistantMessageEvent(
    generation_id="generation-1", model="configured-model",
    items=(Message("assistant", "The notes say hello."),),
))
```

`session.append(event)` assigns sequence and time, returning the committed typed
event. Named events with serialized payloads are also supported through
`session.append(name, data)`. `SessionEvent.from_dict(envelope)` reconstructs the
right subclass and validates it without inventing missing IDs or timestamps.
Session restoration additionally checks ordering and references before publication.

Conversation items are frozen values; `item.to_dict()` serializes them and
`ConversationItem.parse(mapping)` reconstructs them. Message events expose their
immutable `items`, `id`, `role`, and `source`. Assistant events also expose
`generation_id`, `stream`, `finish`, `usage`, and `interrupted`; tool results expose
`call_seq`, `call_id`, `output`, `is_error`, and `error`.

Each event class validates its own content. Session checks cross-event relationships:
message/generation IDs cannot repeat, assistant-linked calls must match the exact
request, and each tool call gets at most one result. Tool execution owns cancellation
and completion bookkeeping; there is no separate records object managing execution.

Standalone tools use `ToolCallEvent` and
`ToolResultEvent`, without inventing an assistant response or turn/step ownership.

These are Responses-oriented item values, not a complete provider wire format.
Text, reasoning and function calls are supported; multimodal content and provider
extensions must not be silently discarded. Generic `Event` remains independent
of the session-specific subclasses.

## Log storage

`Session` owns a `Log[Event]` from `pydis.core.utils`. The plain `Log`
object stores records by identity, requires contiguous zero-based integer `seq`
values, and exposes stable tuple snapshots. It has no service registration,
notifications, persistence, or cleanup. Records must be immutable; the generic
container does not validate or freeze payloads.

`Event.create()` validates the generic envelope and freezes JSON payloads.
Session append and replay separately validate supported names and conversation items. Session
checks its lifecycle and selects listeners before calling `Log.append(event)`,
then notifies observers after commit. `session.seq`, `session.events`, and
`session.append(type, data)` retain their existing behavior. Conversation views
are derived state and do not inherit `Log`.

## Serialization and replay

```python
import json
from pydis.plugins.events import Event

# Serialize supported events using plain dictionaries/lists.
saved = json.dumps([event.to_dict() for event in session.events])

# In a fresh harness, validate every record and restore the full history.
events = (Event.from_dict(record) for record in json.loads(saved))
restored = harness.sessions.create("demo", events=events)
view = harness.ctx.projection.view(restored)
```

Every envelope requires exactly `type`, `seq`, `time`, and `data`. Sequence
numbers are nonnegative safe integers; timestamps are signed safe integers in
Unix milliseconds (zero and pre-epoch times are preserved). Booleans/floats are
not accepted as integer metadata. `create(..., time=...)` is the shared validation
path, with the timestamp optional only for new events. Extra envelope fields
fail during generic parsing. Unsupported session event names fail when Sessions
accepts the history; unsupported history is never silently discarded.

`create(events=...)` accepts Event objects and revalidates/detaches them,
even if someone constructed the dataclass directly. The history must be contiguous
from sequence zero. Invalid records, gaps, duplicates, and iterator failures all
reject before registry insertion or creation notifications. A successful restore
emits `session/created` once with the full log visible, but no `session/event`
notifications for historical entries. No tools or model requests are executed.
The next append uses the next sequence; projections catch up on read.

Restore retains ordinary caller ownership and creation rollback. It creates a new
session, never replaces an existing live ID or modifies an existing log. Explicit
reads can still project the retained history after session removal.

This is an in-memory restore boundary, not disk persistence or crash recovery.
The [JSONL plugin](persistence.md) adds explicit atomic snapshot save/load;
incremental writes, flush barriers, and crash recovery remain follow-ups. Reference seed-envelope validation was inspected in
`packages/core/session/src/index.ts` at the pinned revision above; our narrower
vocabulary/envelope is an explicit adaptation, not full seed/fork parity.

## Optional execution

Installing `Loops` adds the lazy `session.loop` capability without making Sessions
require that plugin. Each session has one Loop, with its own active task and
cancellation. A different plugin can use `ctx.loops.get(session)` for a caller-bound
view of the same execution state. See [session loops](loops.md).

`remove()` remains synchronous and defers removal during event publication. It
requests attached-loop shutdown. `await session.aclose()` additionally joins that
cleanup, so no running turn remains when it returns. Session creator unload also
joins the attached loop. Closing a session retains its readable history; execution
cannot restart on the removed session.

## Durable conversation records

The loop produces `user/message`, `system/message`, `assistant/message`,
`assistant/attempt`, `tool/call`, and `tool/result`. A completed response looks like:

```json
{
  "type": "assistant/message",
  "seq": 4,
  "time": 1800000000000,
  "data": {
    "turn": 1,
    "step": 1,
    "generation_id": "generation-id",
    "message": {
      "id": "message-id",
      "role": "assistant",
      "source": {"kind": "model", "model": "configured-alias"},
      "items": [{"type": "message", "role": "assistant", "content": "Hello"}]
    },
    "stream": [],
    "usage": {"input_tokens": 10, "output_tokens": 2},
    "finish": {"reason": "stop", "detail": null}
  }
}
```

`MessageEvent` and its assistant/tool-result subclasses own the identified envelope. IDs are
created once and preserved on reload. Source kinds are `user`, `system-prompt`,
`model`, and `tool`; tool sources include `call_id`, model sources include the
selected provider name and model ID. Source metadata is attribution, not an authorization
boundary or a verified provider route. `items` retain the existing Responses
value types. A single assistant record can hold reasoning, text, and multiple
function calls.

`stream` holds the compact timed updates actually received; it is empty for a
non-streaming provider. `usage` is optional. Interrupted assistant records set
`interrupted: true` with an aborted finish and contain only safe visible
text/reasoning. `assistant/attempt` contains `turn`, `step`, `generation_id`, and
`stream`, but no model-facing message. Generation IDs cannot settle twice.

A `tool/call` carries `call_id`, `name`, and `arguments`. Loop-produced calls
also include `turn`, `step`, and `assistant_seq`; standalone calls omit those fields. A `tool/result` carries matching `turn`/`step`, `call_seq`, a tool
message envelope, and `is_error`. Cancellation adds
`error: {"name": "AbortError", "code": "ABORTED"}` when the executor was invoked,
or `ABORTED_BEFORE_DISPATCH` otherwise. Assistant-linked calls must match the exact originating
assistant request; results must reference an unanswered call. These references
correlate records; they do not make external tool side effects idempotent.

Append and reload validate message IDs, generation IDs, stream encoding, safe
interrupted content, and tool references. JSONL snapshots preserve typed events without
changing their envelope format. Snapshots are still explicit full-log saves;
incremental writes, compression, crash repair and automatic flush are separate work.

## Session model and optional execution

`sessions.create(id, provider='mock', model='example')` records a `model/selected`
event before announcing creation. Both arguments are required together, and
LlmRuntime must be installed for this convenience. Omit them for a plain event
log or when restoring events; replay does not require LlmRuntime.

`session.model` is the latest committed `ModelSelection(provider, model)` value.
Use `ctx.llm.select()` to record changes between turns. Selection events are
validated during append and replay; they never become conversation messages.
An active turn rejects changes. See [LLM selection](llm.md#session-model-selection).

Each session holds its own optional loop and queue. Installing MessageQueue
enables `session.queue`; Sessions itself does not depend on that plugin. See
[message queuing](message-queue.md) for follow-ups and idle waiting.
