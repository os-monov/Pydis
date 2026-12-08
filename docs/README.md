# Documentation

Build a harness from the plugins your application needs. pydis owns their startup, dependencies and cleanup; your code supplies the behavior.

## Start here

- [Harness assembly](harness.md): choose plugins, build and close the runtime.
- [Write a plugin](intro.md): Context, services and plugin dependencies.
- [Typed settings](config.md): validate plugin configuration.
- [Model providers and terminal playground](playground.md): connect a live model.

## Build an agent

- [Session loops](loops.md) and [system prompts](system-prompt.md).
- [Models and requests](llm.md) and [streaming responses](streaming.md).
- [Tools and scheduling](tools.md).
- [Queued messages](message-queue.md).
- [Working directory](working-directory.md) and [session titles](session-title.md).

## State and persistence

- [Sessions](sessions.md), [recorded events](events.md) and [projections](projections.md).
- [Persistence and durability](persistence.md).
- [Immutable session snapshots](session-snapshots.md).
- [Subagent discovery](subagents.md): list, identity and timing views.
- [Record, Stream and Payload codecs](event-codec.md).

## Runtime and performance

- [Fiber lifecycle](fiber.md) and [disposable resources](disposable-list.md).
- [Building and publishing packages](releasing.md).
- [Benchmark workloads and reproduction](../benchmarks/harness/README.md).

These guides describe the current implementation. Session snapshots are local reads; subagent discovery does not launch child agents. Persistence assumes one writer per path. See the relevant guide for cancellation, recovery and ownership details.
