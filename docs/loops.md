# Session loops

`Loops` connects the existing plugins without introducing an AgentRegistry:

```python
from pydis.harness import Harness
from pydis.plugins import (
    Loops, Sessions, Projection, SystemPrompt, Tools, ToolCalls, LlmRuntime,
)
from pydis.plugins.llm import LlmResponse, MockProvider
from pydis.plugins.sessions import FunctionCall, Message
from pydis.plugins.tools import ToolDefinition

harness = await (Harness().plugin(Sessions).plugin(Projection).plugin(SystemPrompt)
                 .plugin(Tools).plugin(ToolCalls).plugin(LlmRuntime)
                 .plugin(Loops).build())
try:
    ctx = harness.ctx
    ctx.tools.register(ToolDefinition(
        'echo', 'Echo text',
        {'type': 'object', 'properties': {'text': {'type': 'string'}},
         'required': ['text'], 'additionalProperties': False},
        lambda args: args['text'],
    ))
    ctx.llm.register('mock', MockProvider([
        LlmResponse((FunctionCall('c1', 'echo', '{"text":"hello"}'),)),
        LlmResponse((Message('assistant', 'The tool returned hello.'),)),
    ]))
    session = harness.sessions.create('demo', provider='mock', model='mock')
    result = await session.run('Say hello', max_steps=10)
    assert result.status == 'completed'
    assert result.steps == 2
finally:
    await harness.aclose()
```

`session.run()` delegates to `session.loop.run()` with the same arguments,
result and lifecycle guarantees. Both require the Loops plugin and capture the committed `session.model` selection
at turn admission. Missing model configuration rejects execution before logging input.

For FIFO follow-ups, install the optional [MessageQueue plugin](message-queue.md)
and use `session.queue.push(message)`. `await session.idle()` waits
for both pending inputs and active execution; without the queue it waits only
for the existing loop. Sessions and Loops do not require MessageQueue.

`run()` returns `TurnResult(status, steps, output)`. Status is `completed` when a
response contains no function calls (including an empty response), or `step_limit`
when the bounded number of model requests has been spent; `max_tokens` reports
a token-limited response without executing tools. Output contains the
last response's assistant messages, not the full history. A limit is not a final
answer: all requested tools in that last step settle before the limit is returned.

Each step freshly assembles the system prompt, projected history and tool schemas.
Changed prompts are recorded as `system/message`; projection places the current
prompt at the head of request input. The loop leaves the separate `instructions`
field empty so the prompt is sent only once. Responses settle into identified
assistant messages with stream/usage metadata before tools run.

The loop calls `Tools.execute(calls, session=session, assistant=event)` to link each
tool request/result to that committed assistant event. All calls appear together
in the assistant message; results commit in request order. Execution is sequential by default; opt-in
[tool scheduling](tools.md#batch-scheduling) overlaps safe callbacks with exclusive
barriers. There are no automatic retries. Standalone
`Tools.execute(call, session=session)` writes the same typed call/result events
without an assistant link or fabricated turn/step metadata.

Tool failures become model-visible error text. Provider/contract failures raise;
steps and turns record `status: error` where the session remains writable. Duplicate
call IDs within one model response fail before any of that response is executed.
Turn numbers begin at one and continue from the log; step numbers restart at one
for each turn. Lifecycle payloads use `turn`, `step`, and terminal `status`; turn
end also includes `steps`. These are pydis's initial payloads, not upstream wire
compatibility.

## Ownership and cancellation

One run may own a session at a time; another run on that session fails without
appending input. Independent sessions may run concurrently. Each session has one `Loop` that owns its active task; the shared `Loops` plugin
installs and retains cleanup registrations, not a central task dictionary.
`session.loop` lazily attaches it using the session creator's Context. Sessions
remains usable without Loops; requesting the property then raises a clear error.
Restored and pre-existing sessions acquire their loops the same way.

`await session.loop.cancel()` cancels and joins the active task but allows a later
turn. `await session.loop.close()` permanently closes that loop. `session.remove()`
removes the session and requests loop shutdown; `await session.aclose()` also
joins cleanup. Session-creator or Loops-provider unload closes its attached loops.

A plugin acting on another owner's session can use `ctx.loops.get(session).run(...)`.
This returns a caller-bound view sharing the same loop state and exclusion, but
its run belongs to that plugin's Fiber. Unloading that caller cancels the turn
without closing the session's loop. Ordinary cancellation of the coroutine awaiting
`run()` also cancels and joins its turn.

Cancellation joins started model/tool work rather than abandoning it. Owned
request tasks are shielded from incidental parent-task cancellation so their
cleanup issues cancellation once; a provider/tool must still cooperate. A tool
that was recorded gets a cancelled result where the session remains writable.
Unstarted remaining requests get cancellation records without running their bodies,
then cancellation propagates. Cancelled model generations retain safe visible
prefixes; failed attempts remain audit-only. See [streaming](streaming.md). An already closed session cannot accept terminal
records; persist after joined completion, not during forced session removal.

Completed histories can be explicitly saved with JsonlPersistence and loaded into
a fresh harness before another run. The loop rejects unfinished turns, unresolved
tool calls, and unmatched tool results rather than replaying side effects. Crash
recovery/repair, automatic checkpoints and interrupted-turn resumption remain
unsupported. Manual session edits during a running turn are not serialized; use the loop as the sole writer while it runs.

## Tool observations

```python
ctx.on('tools/call', lambda call, session: print(call.name))
ctx.on('tools/result', lambda call, result, session: print(result.error, result.output))
```

These synchronous observations originate in the tool execution layer. `session`
is None for standalone execution. A call observation follows its log entry; a
result observation follows its result entry when recording succeeds. Listener
failures are logged and contained. Listeners are filtered by Tools service
isolation. These events are observational, not approval gates or result transforms.

## Limits

The inspected source (`packages/core/agent-loop/src/agent.ts`,
`packages/core/tools/src/events.ts` at
`2e39e70496aa02986ca6a820c5d497e816b69d7e`) has richer admission, inbox, policy,
batch admission and recovery machinery. This implementation is a bounded local
adaptation. In particular, tools/call is a pydis observation, not the upstream
pre-execute waterfall; pre/around/post execution policies remain deferred.
Tool definitions currently resolve at execution time, without step-owned admission
snapshots. Dynamic tool replacement while a model request is running is outside
this initial contract. FIFO inbox scheduling and opt-in parallel tool scheduling
are implemented; crash recovery and full upstream parity remain pending. Synthetic cancellation pairs for skipped
calls are session records; they do not currently emit Tools execution observations.

`loop.active()` reports whether a turn or its cleanup is running. An idle loop
can still accept work. `loop.closed()` reports shutdown: a closed loop rejects
new execution. These are different checks; inactivity does not imply closure.
