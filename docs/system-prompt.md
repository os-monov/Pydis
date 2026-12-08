# System prompts and model requests

`SystemPrompt` collects named, static text sections. Each registration belongs to
its caller's Fiber, just like a tool or model registration.

```python
from pydis.harness import Harness
from pydis.plugins import SystemPrompt, Tools, ToolCalls, LlmRuntime
from pydis.plugins.system_prompt import PromptSection
from pydis.plugins.llm import LlmResponse, MockProvider
from pydis.plugins.sessions import Message

harness = await (Harness().plugin(SystemPrompt).plugin(Tools)
                 .plugin(ToolCalls).plugin(LlmRuntime).build())
try:
    ctx = harness.ctx
    ctx.system_prompt.section(PromptSection('identity', 'You are a helpful assistant.', order=0))
    ctx.system_prompt.section(PromptSection('policy', 'Be concise.', order=10))
    ctx.llm.register('mock', MockProvider([LlmResponse((Message('assistant', 'Hello!'),))]))

    response = await ctx.llm.generate(
        provider='mock', model='example-model',
        input=(Message('user', 'Hello'),),
        instructions=ctx.system_prompt.assemble(),
        tools=ctx.tools.describe(),
    )
finally:
    await harness.aclose()
```

`section(PromptSection(...))` returns an Effect. Closing it removes that section;
dropping the handle does not remove it. Names are unique within the service.
Derived contexts share sections while retaining caller ownership. Separate roots
or isolated service instances can carry different prompts. Closing SystemPrompt
removes contributions even when their owners remain alive.

`assemble()` synchronously returns text sorted by ascending `order`, then name.
Ties use UTF-16 code-unit name order. Empty sections are omitted; nonempty text is
joined with two newlines. Whitespace and literal `{{braces}}` remain untouched.
The returned string is a snapshot: later removal or replacement affects only
future assemblies. Orders must be finite numbers; names must be nonempty.

`LlmRuntime.generate()` now accepts optional `instructions` and `tools`, defaulting
to empty text and an empty tuple. Providers receive both through `LlmRequest`.
The runtime does not look up SystemPrompt or Tools automatically: Loops coordinates assembly, and standalone model calls remain usable.

`ToolSchema` is the immutable model-facing part of a tool definition. It holds a
name, description and detached JSON Schema; `to_dict()` returns a fresh function
declaration. `ToolDefinition.schema()` and `ctx.tools.describe()` now return these
typed declarations instead of mutable dictionaries. Execution callbacks never
enter the request. The request snapshots the iterable, preserves supplied tool
order, and rejects duplicate names or non-ToolSchema entries before calling a
provider. A schema is descriptive, not an authorization token: executing a call
still requires a live Tools registration.

## Deliberate initial scope

This implements static contributions and direct request assembly, not the full
prompt service. Dynamic providers, variables/interpolation, runtime context,
complete-prompt overrides, scoped layering, change notifications, assembly
waterfalls, tool-provider contributions and configurable tool ordering remain
follow-ups. Tool declarations travel directly from Tools to the model request;
SystemPrompt does not yet aggregate them. Instructions are a request field, not
a durable session event. See [Loops](loops.md) for turn coordination, tool observations and
session recording.

Source consulted: `packages/core/system-prompt/src/index.ts` at
`2e39e70496aa02986ca6a820c5d497e816b69d7e`. Section ordering and empty-text joining
follow that source. Synchronous string assembly and the separate request field
are explicit Python adaptations; no full parity is claimed.
