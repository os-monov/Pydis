# Write a plugin

A plugin adds behavior to a Context. Its Fiber owns its dependencies, listeners
and resources. A Fiber is a lifecycle owner, not a thread or an asyncio task.
Use [Harness](harness.md) to assemble plugins into an application.

## Provide a service

A `Service` subclass can be both the plugin and the named implementation:

```python
import asyncio

from pydis.core import Context, Service
from pydis.harness import Harness


class Storage(Service):
    provide = "storage"

    def __init__(self, ctx: Context):
        self.values: dict[str, str] = {}
        super().__init__(ctx)

    def write(self, key: str, value: str) -> None:
        self.values[key] = value
        self.ctx.emit("storage/write", key)


class Writer:
    requirements = ("storage",)

    def __init__(self, ctx: Context):
        ctx.on("storage/write", lambda key: print(f"Wrote {key}"))
        ctx.storage.write("message", "hello")


async def main():
    harness = await Harness().plugin(Writer).plugin(Storage).build()
    try:
        print(harness.ctx.storage.values["message"])
    finally:
        await harness.aclose()


asyncio.run(main())
```

`provide` selects the service name. Service lookups share instance state while
binding `self.ctx` to the consumer's Context. Constructors do not run again on
lookup. Keep state in ordinary attributes; additional storage slots are rejected.
Plain objects registered with `ctx.provide(name, value)` retain their own receiver.

`ctx.get(name)` returns `None` for an absent service. Missing dot access raises
`AttributeError`. Duplicate registrations in the same slot raise `ValueError`.
Closing a registration removes the service; closing its underlying resource is
separate cleanup that the plugin must register.

## Dependencies and startup

`requirements` is a tuple of service names. A required plugin waits until every
provider is available, so providers can be registered after consumers. Its
constructor receives a Context bound to those provider registrations.

Classes may define `initialize()`, returning a cleanup callback or an awaitable
that resolves to one. `await fiber.ready()` waits for initialization and raises
startup errors. It does not wait for unrelated background work. A missing
requirement leaves readiness pending; the application can set a timeout.

Functions, callable instances and objects with `apply(ctx)` can also be plugins.
Their result may be a cleanup callback or an awaitable producing one. Generator
plugin entrypoints are unsupported.

When a dependency disappears or changes, its consumers retire their current
activation and wait for replacement providers. Consumer cleanup completes before
the old provider is released. Initializers and cleanup are joined before a new
activation starts. Permanent closure prevents reactivation.

Optional requirements, availability predicates and dependency-cycle detection
are unsupported. A dependency cycle or missing provider can leave startup waiting.

## Own resources

Register resource acquisition through `ctx.effect()`:

```python
def initialize(self):
    def connect():
        connection = open_connection()
        self.connection = connection
        return connection.close

    return self.ctx.effect(connect).close
```

`ctx.on()` and `ctx.provide()` also return owned Effects. They are removed when
the owning activation closes. Cleanup runs in reverse registration order; use
`await harness.aclose()` or `await ctx.fiber.aclose()` to join asynchronous cleanup
before ending the event loop. See [Fiber effects](fiber.md) for errors and waiting.

## Contexts and isolation

`ctx.extend()` creates a derived Context sharing its root, Fiber and service
scopes. An explicit `fiber=` selects a different owner without attaching that
owner to the parent's lifetime. Close independently supplied Fibers yourself.
Arbitrary instance attributes use shallow-copy behavior, not prototype inheritance.

`ctx.isolate("storage")` selects a fresh service slot without parent fallback.
To share an isolated slot across contexts in one root, pass the same opaque
`object()` as the second argument. Isolation selects services; it is not a
security boundary for retained object references.

`ctx.set(name, value)` replaces a registered value only from its providing Fiber;
another owner gets `PermissionError`. Replacement retains the registration's
identity and does not restart dependents.

For computed properties, use `ctx.accessor(name, get=..., set=...)`. Callbacks
receive the calling Context; the setter must return whether it accepted the
assignment. `ctx.mixin("storage", {"write": "save"})` exposes the service method
as `ctx.save()`. Both registrations are owned Effects.

## Events

Listeners registered through `ctx.on(name, callback)` belong to the calling Fiber.
`prepend=True` changes order; `once=True` removes the listener before invocation.
Duplicate registrations are independent. Dispatch snapshots the selected list,
so listener changes affect the next dispatch.

| Operation | Behavior |
| --- | --- |
| `ctx.emit(name, *args)` | Synchronous listeners in order; first error stops dispatch. |
| `ctx.bail(name, *args)` | Synchronous listeners until the first result other than `None` or `False`. |
| `await ctx.serial(name, *args)` | Sequential listeners until the first result other than `None` or `False`. |
| `await ctx.parallel(name, *args)` | Wait for every listener; failures form an exception group. |
| `ctx.waterfall(name, *args, callback)` | Listeners wrap the final callback using a one-use `next()`. |

Synchronous dispatch rejects awaitables. Canceling parallel dispatch cancels and
joins outstanding listener work; one listener's failure does not cancel siblings.
Waterfall return values, including awaitables, pass through unchanged.

Dispatch accepts `filter=` predicates over listener Contexts. Listeners registered
with `unfiltered=True` bypass that selection. The `internal/listener`,
`internal/event` and `internal/invoke` hooks intercept registration and dispatch.
These hooks are synchronous; the normal return and failure rules still apply.

## Settings and updates

A plugin can declare a `Settings` type with `from_mapping()`. Registration
validates values before creating a Fiber, then passes the validated object as the
constructor's second argument. See [typed settings](config.md) for an example.
Plugins without `Settings` receive only Context and reject supplied values.

`await fiber.update(values)` replaces the complete settings mapping. It validates
the candidate, retires the current activation and starts a replacement. Updates
are serialized per Fiber. Canceling the caller does not abandon an update that
has started; permanent shutdown joins it and prevents a restart.

An `internal/update` listener can apply settings without reconstruction:

```python
def update(fiber, settings, next):
    if settings.path == self.path:
        self.apply_settings(settings)
        return None
    return next()

ctx.on("internal/update", update)
```

Normal update handlers are local to their Fiber and run before global
`unfiltered=True` handlers. Omitting `next()` retains the instance; returning or
awaiting it performs the restart. Hooks own their side effects: framework
validation cannot roll back arbitrary application mutations.

`internal/config(fiber, next)` wraps candidate validation.
`internal/commit(fiber, raw)` observes accepted raw input before application;
`save=False` suppresses that notification. Commit failure leaves previous values
untouched. `fiber.values` retains accepted raw input and `fiber.settings` the
validated settings.

## Lifecycle and registry

`fiber.status` exposes `PENDING`, `INITIALIZING`, `ACTIVE`, `RETIRING`, `CLOSING`
or `CLOSED`. Root Fibers begin active; required plugins begin pending.
`close()` requests shutdown, while `await aclose()` joins it. Both are repeatable.

`await fiber.aclose(terminal=False)` retires only the current activation. It is
not a pause: a required plugin can reactivate immediately if providers remain
available. Ordinary startup failure removes the registration; `ready()` raises
the retained error. A canceled waiter does not cancel owned initialization or
cleanup. There is no implicit shutdown timeout.

Lifecycle observations are synchronous:

- `internal/plugin(fiber)` reports publication and permanent removal.
- `internal/status(fiber, previous)` reports phase changes.
- `internal/service(name, value)` reports registration, removal and readiness
  in the listener's service scope.

Publication errors roll back registration and propagate. Status, service and
removal observer failures are logged so other observers and cleanup can continue.

`ctx.registry.get(plugin)` returns its Runtime. `has`, `size`, `keys`, `values`
and `items` support inspection. Iterators are live: removals are skipped and
entries appended before exhaustion are visible. `delete(plugin)` requests
closure of all its Fibers; await those Fibers or the root to join cleanup.
Each Fiber has a root-wide `uid`, cleared on permanent removal.
