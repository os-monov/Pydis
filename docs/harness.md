# Harness assembly

`Harness` owns a root Context. It collects plugin registrations before building,
then delegates activation and shutdown to the core.

```python
from pydis.core import Context, Service
from pydis.harness import Harness

class Storage(Service):
    provide = "storage"

    def __init__(self, ctx: Context):
        self.values: dict[str, str] = {}
        super().__init__(ctx)

class Writer:
    requirements = ("storage",)

    def __init__(self, ctx: Context):
        ctx.storage.values["message"] = "hello"

async def main():
    harness = await Harness().plugin(Writer).plugin(Storage).build()
    try:
        print(harness.ctx.storage.values["message"])
    finally:
        await harness.aclose()
```

`plugin(plugin, values=None)` queues a registration and shallow-copies its settings
mapping. It does not construct plugins or validate their schemas; registration
performs that validation during build. Duplicate plugins retain separate Fibers.

`build()` registers all queued plugins in order before waiting concurrently for
their readiness. Required providers may therefore appear after their consumers.
It returns the same Harness. Configuration and build are single-use: calls after
build has started, failed, or the harness has closed raise `RuntimeError`.

A missing requirement leaves build waiting, preserving core activation behavior.
Use `asyncio.timeout()` around build when the application needs a deadline.
On startup failure or cancellation, build closes the root and joins cleanup
before propagating the outcome. A timeout initiates graceful shutdown; it is not
a hard deadline for owned initializers or cleanup that have not settled.
Readiness covers queued plugins, not background work or nested plugins that their
initializers did not explicitly await.

`aclose()` permanently closes the root and can be repeated. Canceling a shutdown
waiter does not cancel core-owned cleanup; call `aclose()` again to join it. Each
Harness owns an independent root, and closing one does not close another.

Services use `harness.ctx`; installing Sessions also enables the typed
`harness.sessions` shortcut. Add [model providers](llm.md), [tools](tools.md),
and [session loops](loops.md) for agent execution. The wrapper delegates service
registration and lifecycle management to the core.
