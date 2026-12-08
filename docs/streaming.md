# Streaming generation

Streaming extends the existing provider/runtime/loop path; there is no Streaming
plugin. A provider still implements `generate(request) -> LlmResponse`. Existing
providers can return a completed response without publishing any progress.

```python
from pydis.plugins.llm import TextDelta, ReasoningDelta

def progress(update):
    if isinstance(update, TextDelta) and not isinstance(update, ReasoningDelta):
        print(update.text, end='', flush=True)

response = await ctx.llm.generate(provider='configured-provider', model='configured-model', input=history,
                                  on_update=progress)
```

`LlmRuntime.generate` adds the optional callback to `LlmRequest.on_update`.
Providers call it synchronously on the request task. Runtime validates update
kinds, rejects async callbacks and disallows late or detached-task delivery.
Direct callback failures fail the request; cancellation retains the existing
cancel-and-join ownership behavior. Providers need not implement a second method.

## Updates and final output

All provider updates inherit `ResponseUpdate`, including `ItemStarted`,
`ItemFinished`, deltas, `TokenUsage`, and `ResponseFinished`. Runtime validates
with `isinstance(update, ResponseUpdate)`. The record codec separately maps
supported concrete type names for replay; an unregistered subclass is rejected
before it changes accumulator state. No compatibility aliases for the former
block/finish type names are retained.

- `TextDelta(item_id, output_index, text, content_index=0)` identifies one text part.
- `ReasoningDelta(..., summary=False)` keeps reasoning text separate from summaries.
- `ToolArgumentsDelta(item_id, output_index, text, call_id=None, name=None)` identifies arguments.
- `ItemStarted(item_id, output_index, kind, ...)` and `ItemFinished(..., item)` delimit complete items.
- `TokenUsage(...)` carries disjoint uncached input, cache-read/write and output counts.
- `ResponseFinished(reason, detail=None)` records stop, tool-calls, max-tokens, aborted or error.

`LlmResponse` carries `output`, optional `usage`, and `finish`. Reasoning is a
Responses item alongside messages/function calls; raw reasoning, summary, ID and
opaque encrypted content remain separate. Unsupported content is rejected.
Opaque reasoning replay data and provider IDs are retained in output/records but
omitted from outgoing request history. Records currently identify the configured model
ID and provider registration name; replaying opaque provider state is still deferred.
Token-limited responses omit all tool calls. Loop returns `status='max_tokens'`
instead of treating truncation as a successful completion.

Indexes are nonnegative integers; IDs are stable within one generation. Separate
content/output indices support interleaved items. These updates are transient and
do not append session events. `MockProvider(..., chunk_size=16)` emits deterministic
chunks when a callback is present and returns the same response either way. Its
recorded requests omit callbacks so they do not retain finished request lifetimes.

OpenRouter requests SSE when a callback is present. HTTPX decodes byte/UTF-8/line
boundaries; SSE framing supports comments, CRLF and multiline data. The adapter
accumulates text/argument fragments per item and checks them against the final
`response.completed` or token-limited `response.incomplete` snapshot before returning it. A complete JSON fallback is
also accepted, but does not invent incremental progress.

EOF, `[DONE]` without a terminal response, failed events, and incomplete responses
other than `max_output_tokens` are errors. Conflicting IDs/content and malformed
data also fail. Refusal, multimodal output and retries remain unsupported. No early tool execution is introduced.
Cache hits/writes are subtracted from aggregate input tokens to match disjoint
accounting. Inconsistent provider total-token counts are omitted.
See [usage accounting](https://github.com/OpenRouterTeam/docs/blob/main/cookbook/administration/usage-accounting.mdx)
and [reasoning events](https://github.com/OpenRouterTeam/docs/blob/main/guides/best-practices/reasoning-tokens.mdx).
See the [provider streaming reference](https://github.com/OpenRouterTeam/docs/blob/main/api_reference/streaming.mdx).

## Response accumulation

```python
from pydis.plugins.llm import ResponseAccumulator

stream = ResponseAccumulator()
response = await ctx.llm.generate(provider='configured-provider', model='configured-model', input=history,
                                  on_update=stream.push)
records = stream.snapshot()  # Detached JSON; no Session writes.
replayed = ResponseAccumulator.restore(records).response()
```

For providers emitting full item/finish updates (including MockProvider and the
OpenRouter SSE path), replay yields the same response. Providers that emit no
updates, including JSON fallback responses, still return their authoritative
response; an empty accumulator cannot reconstruct content it never received.

Adjacent deltas with the same identity/part metadata are packed into `texts`
plus a first timestamp and `dt` gaps. Every boundary and timestamp is recoverable
with `ResponseAccumulator.expand(records)`. This is structural packing, not
compression. Snapshots do not share mutable state with the accumulator.

Assembly keeps first-seen item order, uses the first ItemFinished as authoritative,
and ignores later content updates to that item while retaining them in the
record stream. `response(interrupted=True)` returns nonblank text/reasoning only,
without tool calls or opaque reasoning replay data. `max-tokens` also drops tools.
Unclosed tool arguments require an explicit `tool-calls` finish before assembly;
missing call identity/name is an error. The OpenRouter wire validator remains
stricter: its received fragments must agree with the final provider snapshot.

The record schema retains Responses item IDs and content indices and is not the
TypeScript wire schema. `tools/stream_oracle.mjs` executes the pinned benchmark
artifact to produce `tests/fixtures/stream_reference.json`, including revision and
source/artifact hashes. Differential tests compare assembled content, packing
boundaries, timestamp gaps and fragments across both benchmark response types.
This is component evidence, not full harness or persistence parity.

## Loop and session lifetime

Each model request emits synchronous observations:

```python
ctx.on('session/generation', lambda session, generation_id, update: ...)
```

The sequence is `GenerationStarted`, zero or more model updates, then exactly one
`GenerationFinished(status, reason=None, event_seq=None)` where status is `completed`, `cancelled` or `failed`.
The reason is copied from `response.finish.reason` when a response is available;
caller cancellation reports `aborted`, and transport errors without a provider
reason leave it absent. The generation ID is unique per request. Observations use the Sessions scope
filter; listeners in a shared scope must select their session explicitly.
Observers are best-effort and failures are logged/contained, consistent with other
lifecycle observations. They must not block or perform async work in the callback.

The loop commits one `assistant/message` containing the response items, compact
stream, usage, finish reason, message ID and configured-model source before emitting
`GenerationFinished`. Its `event_seq` identifies that record. This means committed
to the in-memory log, not automatically flushed to disk. Tool execution follows
settlement; completion does not mean that the whole turn succeeded.

Cancellation commits nonblank text/reasoning as an assistant message with
`interrupted=True` and an aborted finish. It strips all tool calls and opaque
reasoning replay state from model-facing items, while retaining the complete audit
stream. Cancellation without a visible prefix, or a failed generation, writes
`assistant/attempt` instead; that event never enters conversation history. A closed
session or failed append leaves `event_seq=None`. Failed writes propagate and are
not retried as a second settlement.

Providers' returned responses remain authoritative on success. A provider emitting
no progress still gets a complete message record with an empty stream; the loop
never fabricates updates or timestamps. See [session record schema](sessions.md#durable-conversation-records).

## Terminal behavior

Textual queues lightweight UI messages and renders provisional rows per generation
and item. Session-log notifications render committed items; settlement removes
the matching provisional rows. Cancelled prefixes are replaced by committed rows
marked Interrupted, without duplicates. Failed attempts leave only interrupted UI
previews; those do not enter model-facing history. Reload restores recorded history
and stream data, but the terminal does not yet offer a replay animation.

This first UI renders each update; batching/throttling and backpressure for remote
subscribers remain follow-ups. The headless harness imports no Textual code.
