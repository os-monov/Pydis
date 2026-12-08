# pydis

Build agent harnesses from plugins. Compose model calls, tools, sessions and persistence in Python, then extend the parts your application needs.

pydis is a partial Python rewrite of [DeepSeek Harness](https://github.com/deepseek-ai/deepseek-harness). It provides a headless runtime, a growing set of plugins, and a Rust codec for event data. Bring your own plugins—or contribute one.

## Performance

We run the same scripted workloads through the pinned TypeScript harness and pydis. Model responses are scripted so the measurements capture the exercised harness work.

![Cordis (TypeScript) versus pydis (Python): median wall time](https://raw.githubusercontent.com/os-monov/Pydis/main/docs/assets/performance.png)

| Workload | Cordis (TypeScript) | pydis (Python) |
| --- | ---: | ---: |
| Request history | 61.77 ms | 60.77 ms |
| Cold continuation | 185.22 ms | 218.67 ms |
| Subagent discovery | 11.13 ms | 1.82 ms |
| SDK session | 7,041.26 ms | 993.22 ms |

Median wall time from five fresh-process samples per runtime and workload on Apple M4 / 24 GiB with Python 3.13.11; lower is better. Error bars show the measured range. pydis has lower medians for request history, discovery and the SDK workload in this run; Cordis has a lower median for cold continuation.

Correctness checks cover model inputs, tool results, stored events and reloads before timing. These are local synthetic workloads. The implementations have different installed services and storage mechanics; see the [methodology and limits](https://github.com/os-monov/Pydis/blob/main/benchmarks/harness/README.md).

[Workloads and reproduction](https://github.com/os-monov/Pydis/blob/main/benchmarks/harness/README.md) · [Samples and results](https://github.com/os-monov/Pydis/blob/main/benchmarks/harness/results/current/README.md)

## Get started

Requires Python 3.11+:

```sh
pip install pydis-harness
```

The distribution is `pydis-harness`; Python imports and the CLI use `pydis`.
For the optional terminal playground, install `"pydis-harness[terminal]"`.
Binary wheels cover macOS and Linux on ARM64 and x86-64, plus Windows x86-64.
Windows supports in-memory agents; local persistence requires macOS or Linux.
Source installs require Rust (`cargo` on PATH): `pip install -e .`.

Save this as `myapp.py` and run `python myapp.py`. The mock provider runs locally without an API key.

```python
import asyncio

from pydis.harness import Harness
from pydis.plugins import (
    LlmRuntime, Loops, Projection, Sessions, SystemPrompt, ToolCalls, Tools,
)
from pydis.plugins.llm import LlmResponse, MockProvider
from pydis.plugins.sessions import Message


async def main():
    harness = await (
        Harness()
        .plugin(Sessions).plugin(Projection).plugin(SystemPrompt)
        .plugin(Tools).plugin(ToolCalls).plugin(LlmRuntime).plugin(Loops)
        .build()
    )
    try:
        harness.ctx.llm.register("mock", MockProvider([
            LlmResponse((Message("assistant", "Hello from pydis."),)),
        ]))
        session = harness.sessions.create("demo", provider="mock", model="mock")
        result = await session.run("Say hello")
        print(result.output[0].content)
    finally:
        await harness.aclose()


asyncio.run(main())
```

Each plugin owns a part of the agent's behavior. Add [tools](https://github.com/os-monov/Pydis/blob/main/docs/tools.md), [durable sessions](https://github.com/os-monov/Pydis/blob/main/docs/persistence.md), [queued messages](https://github.com/os-monov/Pydis/blob/main/docs/message-queue.md), or [subagent discovery](https://github.com/os-monov/Pydis/blob/main/docs/subagents.md) as you need them. The runtime handles plugin dependencies and cleanup.

For a live model and terminal UI, see the [provider and playground guide](https://github.com/os-monov/Pydis/blob/main/docs/playground.md).

## Write a plugin

A service can also be a plugin:

```python
from pydis.core import Service


class Greeting(Service):
    provide = "greeting"

    def hello(self, name: str) -> str:
        return f"Hello, {name}!"
```

Add `.plugin(Greeting)` to your harness before `.build()`, then call `harness.ctx.greeting.hello("world")`.

Declare dependencies with `requirements = ("sessions",)`. Register listeners through `ctx.on()` and resources through `ctx.effect()` so they are cleaned up when the plugin closes. [Plugin guide](https://github.com/os-monov/Pydis/blob/main/docs/intro.md) · [Typed settings](https://github.com/os-monov/Pydis/blob/main/docs/config.md)

**Have a useful plugin? Open a pull request.** Include a usage example and tests covering behavior, failures and cleanup. Plugins can also live in your own Python package and be passed directly to `.plugin()`.

## Documentation

[Browse the docs](https://github.com/os-monov/Pydis/blob/main/docs/README.md) for harness assembly, model streaming, tools, persistence and plugin lifecycle contracts.

Run the test suite with:

```sh
python -m unittest discover -s tests -v
```

## Attribution and license

pydis adapts work from DeepSeek Harness and its version of [Cordis](https://github.com/cordiverse/cordis). This is a partial rewrite; the [documentation](https://github.com/os-monov/Pydis/blob/main/docs/README.md) describes the supported APIs and their limits.

[MIT licensed](https://github.com/os-monov/Pydis/blob/main/LICENSE), with upstream copyright notices retained.
