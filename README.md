# pydis

A headless agent harness for Python, built from plugins.

Model calls, tools, sessions and persistence are plugins you choose and extend. pydis handles their dependencies, startup and cleanup.

[Documentation](https://github.com/os-monov/Pydis/blob/main/docs/README.md) · [PyPI](https://pypi.org/project/pydis-harness/) · [Write a plugin](https://github.com/os-monov/Pydis/blob/main/docs/intro.md)

## Get started

Requires Python 3.11+.

```sh
pip install pydis-harness
```

The package installs as `pydis-harness`; import it as `pydis`.

The example below gives an agent a tool to look up Python packages on PyPI. Ask it to compare package requirements, and it fetches the metadata before answering.

Requires pydis 0.3.5+. Install the provider extra and set `RAMP_ROUTER_API_KEY` and `RAMP_ROUTER_MODEL` in your environment. Use a [Ramp Router](https://docs.router.com/api/responses-and-messages) model that supports tool calling.

```sh
pip install "pydis-harness[ramp-router]>=0.3.5"
```

Save this as `myapp.py`:

```python
import asyncio
import json
import os
from urllib.parse import quote

import httpx

from pydis.harness import Harness
from pydis.plugins import (
    LlmRuntime, Loops, Projection, Sessions, SystemPrompt, ToolCalls, Tools,
)
from pydis.plugins.ramp_router import RampRouter
from pydis.plugins.sessions import Message
from pydis.plugins.tools import ToolDefinition


class PyPILookup:
    requirements = ("tools",)

    def __init__(self, ctx):
        self.client = httpx.AsyncClient(timeout=10)
        ctx.effect(lambda: self.client.aclose)
        ctx.tools.register(ToolDefinition(
            name="lookup_package",
            description="Fetch a package's latest version and Python requirement from PyPI.",
            parameters={
                "type": "object",
                "properties": {"package": {"type": "string"}},
                "required": ["package"],
                "additionalProperties": False,
            },
            execute=self.lookup,
        ))

    async def lookup(self, arguments):
        package = quote(arguments["package"], safe="")
        response = await self.client.get(f"https://pypi.org/pypi/{package}/json")
        response.raise_for_status()
        info = response.json()["info"]
        return json.dumps({key: info[key] for key in ("name", "version", "requires_python")})


async def main():
    model = os.environ["RAMP_ROUTER_MODEL"]
    harness = await (
        Harness()
        .plugin(Sessions)
        .plugin(Projection)
        .plugin(SystemPrompt)
        .plugin(Tools)
        .plugin(ToolCalls)
        .plugin(LlmRuntime)
        .plugin(RampRouter, {"api_key": os.environ["RAMP_ROUTER_API_KEY"], "model": model})
        .plugin(PyPILookup)
        .plugin(Loops)
        .build()
    )
    try:
        session = harness.sessions.create("packages", provider="ramp-router", model=model)
        result = await session.run(
            "Look up httpx and rich on PyPI. Compare their latest versions' "
            "Python requirements. Can I use both on Python 3.11?"
        )
        for item in result.output:
            if isinstance(item, Message):
                print(item.content)
    finally:
        await harness.aclose()


asyncio.run(main())
```

Run `python myapp.py`. The model chooses the tool calls and writes the answer from their results. pydis executes the calls and closes the plugin's HTTP client when the harness shuts down.

See the [provider guide](https://github.com/os-monov/Pydis/blob/main/docs/playground.md) for configuration and the optional terminal UI.

Wheels are available for macOS and Linux (ARM64 and x86-64) and Windows (x86-64). Windows supports in-memory agents; persistence requires macOS or Linux. Building from source requires Rust.

## Plugins

Use the bundled plugins or write your own:

- [Tools](https://github.com/os-monov/Pydis/blob/main/docs/tools.md): register functions for an agent to call.
- [Persistence](https://github.com/os-monov/Pydis/blob/main/docs/persistence.md): save session events and restore sessions.
- [Message queues](https://github.com/os-monov/Pydis/blob/main/docs/message-queue.md): queue input for a session.
- [Subagent discovery](https://github.com/os-monov/Pydis/blob/main/docs/subagents.md): inspect child sessions and their timing. This does not launch agents.

`PyPILookup` above is a custom plugin. Its `requirements` declares the service it needs; `ctx.tools.register()` exposes its tool to the model; `ctx.effect()` registers cleanup.

The [plugin guide](https://github.com/os-monov/Pydis/blob/main/docs/intro.md) covers services, dependencies and events. Plugins can live in your application or in a separate Python package.

## Performance

Cordis (TypeScript) and pydis (Python), running four local workloads with scripted model responses:

![Cordis (TypeScript) versus pydis (Python): median wall time](https://raw.githubusercontent.com/os-monov/Pydis/main/docs/assets/performance.png)

Bars show median wall time across five fresh-process runs on Apple M4 with Python 3.13.11; error bars show the range. Lower is better. pydis was faster in three workloads; Cordis was faster in cold continuation. These measure harness work, not model latency; installed services and storage differ.

[Results and samples](https://github.com/os-monov/Pydis/blob/main/benchmarks/harness/results/current/README.md) · [Methodology and reproduction](https://github.com/os-monov/Pydis/blob/main/benchmarks/harness/README.md)

## Contributing

Plugin contributions are welcome. Include a usage example and tests for behavior, failures and cleanup.

To develop locally, clone the repository and run these commands from its root. You will need Python 3.11+ and Rust:

```sh
pip install -e ".[terminal]"
python -m unittest discover -s tests -v
```

The full test suite requires macOS or Linux.

## License

pydis is a partial Python rewrite of [DeepSeek Harness](https://github.com/deepseek-ai/deepseek-harness), which builds on [Cordis](https://github.com/cordiverse/cordis). [MIT licensed](https://github.com/os-monov/Pydis/blob/main/LICENSE), with upstream copyright notices retained.
