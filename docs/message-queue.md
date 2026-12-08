# Message queue

`MessageQueue` is an optional plugin requiring `Sessions` and `Loops`. Sessions
does not require it; direct `session.run()` remains available without a queue.
Each session holds its own queue, created lazily, just as it holds its loop.
The plugin owns cleanup registrations, not a separate session-to-queue map.
Unloading it clears the session attachment so a replacement can attach later.

```python
from pydis.harness import Harness
from pydis.plugins import (
    Sessions, Projection, SystemPrompt, Tools, ToolCalls, LlmRuntime,
    Loops, MessageQueue,
)
from pydis.plugins.llm import LlmResponse, MockProvider
from pydis.plugins.sessions import Message

harness = await (Harness().plugin(Sessions).plugin(Projection)
                 .plugin(SystemPrompt).plugin(Tools).plugin(ToolCalls)
                 .plugin(LlmRuntime).plugin(Loops).plugin(MessageQueue).build())
try:
    harness.ctx.llm.register('mock', MockProvider([
        LlmResponse((Message('assistant', 'Analysis complete.'),)),
        LlmResponse((Message('assistant', 'Here is the summary.'),)),
    ]))
    session = harness.sessions.create('demo', provider='mock', model='mock')
    session.queue.push('Analyze these files')
    session.queue.push('Then summarize')
    await session.idle()
finally:
    await harness.aclose()
```

`push(message, *, max_steps=10)` returns `None` immediately. It validates
input/settings and schedules consumption; it never invokes a model inline.
The consumer starts one turn at a time in FIFO order, waiting for any already
active direct turn. Each entry captures its submitting Context and step limit. The model comes from
`session.model`, shared with direct execution.
Independent sessions can execute concurrently. Direct calls still reject overlap;
use the queue consistently when ordering between submissions matters.

`session.queue.pending()` returns a stable tuple of typed `QueueAppendEvent`
entries in FIFO order. Each exposes `id`, `message` and `max_steps`; reading them
does not start execution. The queue incrementally projects append/pop events from
the session history. A returned snapshot stays unchanged after admission or
clearing, so consumers must query again after awaiting other work.

```python
for entry in session.queue.pending():
    print(entry.id, entry.message, entry.max_steps)
```

`queue.empty()` inspects waiting inputs only. It may be true while the last turn
is running. `await session.idle()` waits for the consumer and active turn,
including cleanup. Canceling an idle waiter does not cancel execution. Without
MessageQueue, `session.idle()` waits only for the session's existing loop, if any.
Idle is a momentary state; another caller can submit work immediately afterward.

Provider/contract failures pause consumption and remain available as `queue.error`.
`idle()` raises that same exception, including for subsequent waiters. The failed
input is consumed, while later inputs remain waiting. New pushes are rejected
until `queue.clear()` discards waiting inputs and acknowledges the failure. It
does not cancel a running turn or erase history. Ordinary tool errors remain
model-visible results and do not inherently fail the queue.

`await session.loop.cancel()` cancels the active turn. If it was a queued turn,
the queue pauses and `idle()` reports cancellation as a `RuntimeError`; it does
not silently launch the next follow-up. A direct turn's cancellation does not
cancel independent queued work waiting behind it.

Closing the session, loop, session owner, or queue provider rejects new inputs,
cancels/joins queued execution, and preserves pending inputs in the session log.
They survive restart once persistence has flushed them. Unloading only the
queue provider leaves the session and loop usable directly. Caller-bound queue
views share pending inputs but each turn belongs to its submitting caller; a
closed caller cannot start its previously queued input.

Configure a session with `sessions.create(id, provider='mock', model='example')`,
or use `ctx.llm.select(session, provider='mock', model='example')` later. A typed
`model/selected` log event records the choice. Neither `run()` nor `push()` accepts
an override. The loop captures the selection at turn admission; changing it
between turns affects inputs not yet started. Changes during active turns are
rejected. Snapshots restore the selection without arguments to `load(id)`;
provider registrations and credentials must still be installed separately.

Queued inputs are recorded as `queue/append` events. Admission records a
`queue/pop` event and reuses the queue entry's ID for the user message; clearing
also records a pop so discarded work does not reappear after restart. Admission
failures leave the input pending. An interrupted, unfinished turn still requires
explicit recovery; replay does not retry it automatically.

Loading a session restores its pending inputs without starting model calls.
After registering the required providers and tools, call `session.queue.resume()`
to start consumption, or `await session.idle()` to start and wait for it. Pushing
a new input also resumes the queue. Replayed entries use the resumed caller's
context because runtime caller references are not persisted.

This plugin supports FIFO follow-ups only. The proposed `mode='steer'` and
`mode='interrupt'` behavior is deferred. All operations assume one owning
asyncio event-loop thread; this is not a thread-safe or distributed message broker.
