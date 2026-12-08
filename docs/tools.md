# Tools and direct calls

`Tools` owns definitions and the installed execution strategy. `ToolCalls` is a
separate plugin that installs direct function-call execution:

```python
from pydis.harness import Harness
from pydis.plugins import Tools, ToolCalls
from pydis.plugins.tools import ToolDefinition
from pydis.plugins.sessions import FunctionCall

harness = await Harness().plugin(Tools).plugin(ToolCalls).build()
try:
    harness.ctx.tools.register(ToolDefinition(
        name='uppercase',
        description='Convert text to uppercase',
        parameters={
            'type': 'object',
            'properties': {'text': {'type': 'string'}},
            'required': ['text'],
            'additionalProperties': False,
        },
        execute=lambda arguments: arguments['text'].upper(),
    ))
    result = await harness.ctx.tools.execute(
        FunctionCall('call_1', 'uppercase', '{"text":"hello"}')
    )
    assert result.output == 'HELLO'
    assert not result.error
    item = result.item()  # Model-facing FunctionCallOutput.
finally:
    await harness.aclose()
```

Definitions are frozen, with detached parameter schemas. `definitions()` returns
registered definitions in insertion order. `describe()` delegates to the selected
executor and returns immutable `ToolSchema` declarations; `to_dict()` exports
fresh provider dictionaries. Passing `session=` to `execute()` records the call/result; standalone execution
does not write history. Tools never executes a model request.

Callbacks accept one immutable argument mapping and return text, synchronously
or asynchronously. Synchronous callbacks run on the event loop and must be short
and nonblocking. Async callbacks must cooperate with cancellation and finish their
owned work before returning. Automatic threads would prevent reliable cancellation
of blocking work, so execution does not silently move callbacks to a thread.

Parameters use JSON Schema Draft 2020-12, checked at definition construction and
validated on each call by [jsonschema](https://python-jsonschema.readthedocs.io/en/stable/validate/).
The root must declare `type: object`. Local references work; external schemas
are not fetched. `format` is annotation-only. Defaults do not fill missing fields.
Argument JSON rejects duplicate keys, nonfinite numbers, negative zero and integers
outside the supported exact JSON range. Nested objects and arrays are frozen
before invocation. The parameter schema and all exported schemas are detached
from their callers' mutable dictionaries.

`ToolResult` preserves `call_id`, text `output`, and an `error` flag. Unknown tools,
invalid arguments, callback exceptions, and invalid callback output produce error
results. Cancellation propagates as `CancelledError`; it is never model output.
Missing executors, inactive contexts and invalid custom executor results raise
configuration/contract errors. Error text currently contains exception messages;
there is no error-redaction policy yet.

## Ownership

Both `register()` and `executor.set()` return an Effect owned by the calling
Fiber. Duplicate tool names or a second installed executor fail; unload the old
registration before replacing it. Removing a tool or executor prevents new calls,
cancels its running calls and joins their cleanup. Caller unload cancels only that
batch. Closing `Tools` closes all registrations, including those owned by other
plugins. Independent `execute()` invocations have independent limits; exclusive
tools are barriers within a batch, not cross-session locks. No automatic retries.

`ctx.tools.executor` is an `Executor` holder. Its `set(implementation)` method
owns installation and `get()` returns the selected `ToolExecutor`. Bound holders
share selection but preserve the calling Context for lifecycle ownership.

The executor protocol has `describe(definitions)` and
`async execute(definition, call) -> ToolResult`. `ToolCalls` implements it directly.
A plugin can install an alternative executor. Code execution and its isolation
environment are unsupported.

## Limits

This is a minimal Python adaptation, not full upstream tool parity. The pinned
reference's `packages/core/tools/src/{index,executor,contracts}.ts` and
`packages/core/tool-executor-native/src/index.ts` separate registration from
execution and describe richer batch and scheduling contracts. We preserve the
separation here while deferring agent-scoped visibility, policy admission,
output schemas/renderers, timeouts,
logging and programmatic execution. Context service isolation can provide distinct
Tools instances; derived views otherwise share the same registry.

Model requests now accept `tools=ctx.tools.describe()` alongside instructions
from SystemPrompt; see [request assembly](system-prompt.md). [Loops](loops.md) now coordinates bounded turns, session recording
and synchronous tool observations; policy waterfalls remain follow-up work.

## Batch scheduling

```python
harness = await (Harness()
    .plugin(Tools, {'scheduling': True, 'concurrent': 10})
    .plugin(ToolCalls)
    .build())

harness.ctx.tools.register(ToolDefinition(
    'search', 'Search documents', {'type': 'object'}, search,
    concurrent=True,
))
harness.ctx.tools.register(ToolDefinition(
    'write', 'Write a file', {'type': 'object'}, write,
    concurrent=False,
))
results = await harness.ctx.tools.execute(calls, session=session)
```

`search`, `write`, `calls`, and `session` above are application-defined. Raw plugin
settings validate into `ToolsSettings(scheduling=True, concurrent=10)`. Scheduling
is off by default. `concurrent` on settings is a positive integer; on a tool it is
an explicit boolean safety declaration, defaulting to false. It is not sent to
the model and does not imply automatic dependency analysis.

For `[search A, search B, write C, search D]`, A and B can overlap; C waits for
both, runs alone, then D starts. A completed callback frees capacity even if an
earlier callback is still running. Calls are admitted in request order, and
results commit and emit observations in that order. Definitions are looked up
again before each admission, so changes from result observers affect future calls.
The limit applies per batch, not globally across sessions. Sync callbacks remain
inline; concurrency helps async work, not CPU parallelism.

One call returns `ToolResult`; an iterable returns a tuple in request order.
Ordinary tool errors are results. Executor contract failures and cancellation stop
new starts, cancel/join running callbacks, and settle remaining history before
propagating. Skipped requests get `ABORTED_BEFORE_DISPATCH` results; running
cancelled requests get `ABORTED`. Completed results are preserved. Closed sessions
are not written to. Cancellation requires callbacks to cooperate; there is no
forced timeout. Skipped requests do not emit transient execution observations.

Scheduler-only differential: `tools/tool_scheduler_oracle.mjs` executes
`packages/core/tools/src/batch.ts` at revision
`2e39e70496aa02986ca6a820c5d497e816b69d7e`, using a controlled pipeline and inert
runtime import stubs. `tests/fixtures/tool-scheduler.json` records source and
transformed-artifact hashes. Tests compare start/completion/commit order, peak
concurrency and barriers at limits 1, 2 and 10. Reproduce with:

```sh
node --experimental-vm-modules tools/tool_scheduler_oracle.mjs CHECKOUT tests/fixtures/tool-scheduler.json
```

This establishes scheduling behavior for those cases, not full pipeline parity.
The source uses an argument-dependent safety classifier; pydis deliberately uses
static metadata. Policies, additional result contexts, concludes-turn semantics,
and source cancellation/error envelopes remain adaptations or deferred work.
