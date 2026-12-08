# Local playground and Ramp Router

The harness is a headless Python library. `pydis start --harness default` is an
optional Textual client that owns a harness and a new in-memory session. It does
not add execution logic to the UI or require a UI in backend deployments.

## Configuration

Install `"pydis-harness[terminal]>=0.3.5"` for the CLI/UI, or
`"pydis-harness[ramp-router]>=0.3.5"` for the HTTP adapter alone (pydis 0.3.5+).
The base package imports neither Textual nor HTTPX.

```sh
pydis provider set ramp-router
pydis model set gpt-6-luna
pydis start --harness default
pydis start --model another/model
```

Provider setup prompts for the key without echo; a blank entry preserves the
existing key. No key is accepted on the command line. Noninteractive applications
can set `RAMP_ROUTER_API_KEY`. Credentials are never included in settings repr.

`~/.pydis/config.toml`:

```toml
provider = "ramp-router"

[providers.ramp-router]
model = "gpt-6-luna"
```

`~/.pydis/secrets.toml` contains the matching `providers.ramp-router.api_key`.
Both files are atomically replaced with mode 0600; a newly created directory
uses mode 0700. This is plaintext local storage, not a secret manager. Concurrent
configuration writers are unsupported. Explicit flags override saved defaults;
the API-key environment variable overrides the saved key. Model settings belong
to the provider. New configurations default to Ramp Router. Existing OpenRouter configurations
remain supported; use `--provider openrouter` to select that provider explicitly.

## OpenRouter

OpenRouter remains available through `pydis.plugins.openrouter.OpenRouter` and
`OpenRouterSettings`, with the `openrouter` extra. Its provider name is
`openrouter`, its environment variable is `OPENROUTER_API_KEY`, and its endpoint
is `https://openrouter.ai/api/v1/responses`. Each provider has separate saved
credentials and model settings. Switch the CLI with `pydis provider set openrouter`.

## Adapter contract

`RampRouter` (`from pydis.plugins.ramp_router import RampRouter`) is a plugin requiring `llm`. Its `RampRouterSettings` contains an
API key, model identifier and finite positive request timeout (default 120s).
It registers `ramp-router` on LlmRuntime and owns an HTTPX async client.
Each request supplies its selected model ID.
Closing the plugin cancels/joins active registrations before closing the client.
There are no automatic retries or background calls. Cancellation is cooperative;
cancelling local I/O does not guarantee upstream billing or computation stops.

The Ramp Router adapter posts to `https://api.router.com/v1/responses`, with `stream=true` when progress is requested
and `store=false`, the full input history, instructions and function schemas.
Calls without a progress callback use non-streaming responses.
[Ramp Router reference](https://docs.router.com/api/responses-and-messages).
Text blocks become assistant Messages; function calls retain their raw arguments.
Malformed, refused or other unsupported output fails
explicitly instead of silently losing information. The current model contract
preserves reasoning items but does not support multimodal output.
Token-limited responses retain safe text/reasoning and drop tool calls. HTTP/provider errors do
not include response bodies or credentials. Provider/model availability is not
validated by a paid request during setup.

## UI and lifetime

The terminal uses a light palette, compact single-line input and async workers.
Enter submits, Escape cancels the active turn, and Ctrl+Q closes the
harness and joins pending work. A busy session rejects additional UI submissions.
Session events drive transcript and tool displays; the UI does not execute tools
itself. Text and tool arguments appear incrementally. Completed items replace provisional
rows. Cancelled text/reasoning is retained as interrupted history; failed attempts
remain audit-only, with interrupted UI previews. Terminal errors
show their exception category rather than raw payloads that may contain secrets.

`pydis.harness.default.default(settings)` returns an unbuilt Harness, so callers
can add their own plugins before `build()`. It installs no executable tools,
filesystem access or shell access. The terminal does not yet resume/save sessions,
select custom named harnesses, or implement interactive tool permissions. The
existing JSONL persistence plugin remains usable in Python applications.

## Validation

Offline tests exercise request/response translation, error redaction, settings,
secret-file permissions, default overrides, provider cleanup, the complete default
harness, and real Textual pilot interactions for tool turns, cancellation, failure
and quitting during a model request. These do not establish a live provider/model
compatibility result. No API credentials or network charges are required by tests.

See [streaming contracts](streaming.md) for update types and lifecycle boundaries.
