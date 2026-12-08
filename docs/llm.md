# LLM runtime and mock provider

`LlmRuntime` provides `ctx.llm`. It routes a request to a registered
provider name and passes the selected model ID to that provider. Optional `on_update` callbacks
receive text/reasoning/tool deltas and item/usage/finish updates; see [streaming](streaming.md). Direct generation does not require Sessions. Its optional `select()` operation
records session model choices; it does not execute tools or drive the agent loop.

```python
from pydis.harness import Harness
from pydis.plugins.llm import LlmRuntime, LlmResponse, MockProvider
from pydis.plugins.sessions import Message

async def example():
    harness = await Harness().plugin(LlmRuntime).build()
    try:
        provider = MockProvider([
            LlmResponse(output=(Message('assistant', 'Hello!'),)),
        ])
        registration = harness.ctx.llm.register('mock', provider)
        response = await harness.ctx.llm.generate(
            provider='mock', model='example-model', input=(Message('user', 'Hello'),),
        )
        assert response.output[0].content == 'Hello!'
        assert len(provider.requests) == 1
        registration.close()
        await registration.closed()
    finally:
        await harness.aclose()
```

## Provider contract

`LlmProvider` is a structural protocol with
`async generate(request: LlmRequest) -> LlmResponse`. Provider plugins declare
`requirements = ('llm',)` and register their provider object through their Context.
The returned Effect belongs to that caller's Fiber. The provider itself is a plain
object; any HTTP client or other resources it owns belong in the provider plugin's
effects. The mock provider makes no network calls and requires no credentials.

`LlmRequest(model, input, instructions="", tools=())` freezes input and tool
sequences into tuples. Instructions are text; tools are immutable `ToolSchema`
declarations with unique names. `ToolSchema.to_dict()` exports a fresh function
schema for providers. See [prompt/request assembly](system-prompt.md). `LlmResponse(output, usage=None, finish=ResponseFinished())` holds assistant Messages,
Reasoning items and FunctionCalls, plus token accounting and a terminal reason. Empty output is allowed. Tool results and user messages are inputs,
not valid model outputs. The runtime requires an LlmResponse and validates its
output again at the provider boundary. These are a small internal Responses-shaped
contract, not the complete provider API response schema.

Provider names identify registered provider instances. A provider can serve
multiple model IDs. Unknown provider names raise KeyError; duplicate registrations fail until the previous Effect is
closed. Request construction and input validation happen before provider execution.
Provider exceptions propagate unchanged; no retries occur in this layer.

## Lifetime and cancellation

Each request runs in its own task, retained by the selected registration. The
calling Fiber owns an Effect which cancels and joins that task on unload. Closing
a provider registration removes its name immediately and cancels/joins active
calls. Runtime shutdown closes all registrations, including ones owned by callers.
Closing an old Effect cannot remove a replacement registration under the same name.

Cancellation of the awaiting caller propagates to the provider task. A provider
must settle after cancellation; one that suppresses it indefinitely can delay
shutdown. If it suppresses cancellation and returns a result, a canceled caller
still receives cancellation. Provider exceptions are observed by request callers;
cleanup joins tasks without reporting the same request errors as teardown errors.
No detached background requests are kept after joined shutdown.

## Mock behavior

`MockProvider(responses)` consumes a queue of LlmResponse or Exception objects.
It records immutable LlmRequests (without callbacks) in `requests` and returns or raises the next
script entry. Exhaustion raises explicitly. Requests share one queue per provider
instance in arrival order; this is not a per-session script. Use independent
instances/aliases when scripts should be independent. Tests use controlled blocking
providers to exercise cancellation and concurrent response ordering.

## Provider and execution boundaries

[OpenRouter](playground.md) supplies a network provider. [Streaming](streaming.md)
adds reasoning, token accounting, finish reasons and response accumulation.
[Loops](loops.md) records responses and streams into Sessions and coordinates
tool execution. Automatic retries, model discovery and multimodal output are
unsupported.

## Session model selection

```python
session = ctx.sessions.create('demo', provider='openrouter', model='upstage/solar-mini-4-5')
# Or configure a previously created log-only session:
ctx.llm.select(session, provider='openrouter', model='another-model')
await session.run('Hello')
```

`select()` records a typed `model/selected` event with exactly `{provider, model}`.
`session.model` is a read-only `ModelSelection`; replay restores the latest value.
Selection validates identifiers and session ownership without making a network
request or requiring an installed provider. Execution resolves the provider and
reports missing registrations. Credentials remain in runtime configuration.

Both creation options must be supplied together. Without them, Sessions works
without LlmRuntime. With them, creation calls `ctx.llm.select()` before announcing
`session/created`; selection failures roll back the registration. The initial
selection publishes `session/event` before the creation announcement. Observers
that remove the session during selection prevent creation from succeeding.

Changes are accepted between turns, including before queued input starts. An
active turn (including cleanup) rejects selection changes through both `select()`
and raw event append. Loop captures one selection at admission for all its model
steps. Conversation projection ignores selection events. Snapshots restore the
selection automatically; applications must separately install provider plugins
and credentials before continuing execution.

## Recorded request configuration

`RequestConfig` belongs to the LLM package. It contains `provider`, `model`, and a
tuple of immutable `ToolSchema` declarations.
The loop assembles the effective configuration and appends a `RequestConfigEvent`
under `request/config` initially or when it changes. Resuming a session with the
same configuration does not create another declaration.
Unchanged configuration is not repeated on every model call.

```python
from pydis.plugins.llm import RequestConfig, RequestConfigEvent

record = session.events.latest(type="request/config")
if record is not None:
    print(record.config.provider, record.config.model, record.config.tools)
```

The payload is `{"config": {"provider": ..., "model": ..., "tools": [...]},
"reason": "initial" | "change"}`. This is configuration history, not a per-call request log
or a capture of the complete provider wire request. Instructions and conversation
inputs remain separate session events.

Credentials are not part of these records.
