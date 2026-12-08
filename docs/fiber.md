# Fiber effects

The Fiber owns registrations; each Effect owns its setup and cleanup tasks.
There is no global task registry. The application must retain the Fiber and
await `fiber.aclose()` before ending its event loop.

```python
from pydis.core import Fiber

fiber = Fiber()
try:
    effect = fiber.effect(setup, label="storage")
    await effect.ready()       # Setup completed, or raises its error.
    effect.close()             # Request cleanup immediately; safe to repeat.
    await effect.closed()      # Cleanup settled, or raises its error.
finally:
    await fiber.aclose()       # Join everything this Fiber still owns.
```

`effect()` is an alias for `close()`, so an effect can be used as a cleanup
callback. Effects are not awaitable. Readiness and closure have separate, explicit methods.

## Ownership and waiting

Effects retain their private setup/cleanup tasks. Completion events wake callers
waiting on `ready()` and `closed()`; errors are retained separately and raised
to those callers. Canceling a waiter does not cancel a task because the waiter
does not await that task directly.

Dropping an effect handle is safe while its owner remains retained. A nested
effect transferred to a parent is retained by that parent's cleanup list.
`aclose()` retains its draining registrations until their cleanup settles.
Abandoning the entire Fiber and shutting down its loop without awaiting cleanup
is unsupported.

## Setup and cleanup

The factory runs inline, after ownership registration. It may return one cleanup
callback, None, or a synchronous iterable of callbacks. Generator return values
are also collected. An awaitable must resolve to one callback or None.

Cleanup runs in reverse order. Synchronous prefixes run immediately until the
first awaitable; later callbacks wait for that awaitable. If closure is requested
during setup, the effect remembers it and starts cleanup when setup settles.
Repeated close requests do nothing; repeated `closed()` calls observe the same
stored result. A parent joins a child's cleanup even if another caller started it.

Python coroutine bodies begin when scheduled. Use an ordinary factory returning
an awaitable for an inline prefix. Known async callbacks are checked for a running
loop before invocation. An ordinary factory returning an unexpected coroutine
without a loop still requires a small defensive close before raising.
Purely synchronous effects continue to work outside an event loop.

## Failure and owner shutdown

Setup failure requests the same cleanup path as explicit closure. Synchronous
rollback failure replaces a synchronous setup error. Async rollback failure is
logged while setup's original error remains available through `ready()`.
`closed()` reports cleanup failure first, otherwise setup failure.

`Fiber.aclose()` stops registration, starts directly owned cleanup in reverse
order, and joins all effects. It logs failures rather than canceling siblings.
Canceling that wait leaves owned work running; the retained Fiber can be awaited
again through `aclose()`.

Plugins also have activation, dependency and settings-update lifecycles. See
[plugin lifecycle](intro.md#lifecycle-and-registry). Async generator setup and
cleanup are unsupported.

## Source comparison

The reference exposes a callable-and-awaitable handle. This Python API deliberately
separates those operations; it does not claim return-value/API parity. The oracle
compares readiness, resource cleanup, ordering, failures, and ownership outcomes.
The TypeScript-only identity of the separate await-returned disposer is no longer
a Python API requirement.

`tests/fixtures/fiber.json` records thirteen freshly executed reference traces.
It includes the six synchronous cases, five async cases, and two owner-draining
cases. Provenance retains the reference commit, source/dependency hashes, Node
version, and oracle script hash.

```sh
node --import /path/to/harness/node_modules/tsx/dist/esm/index.mjs \
  tools/fiber_oracle.mjs /path/to/harness
python3 -W error -m unittest discover -s tests -v
```

Add `--check` to compare without rewriting the fixture. Python-specific tests
cover canceled waiters, retained-owner lifetime, cleanup error replay, owner
shutdown, custom awaitables, and preflight validation.
