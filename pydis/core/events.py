"""Snapshot-based dispatch with Fiber-owned listener registrations."""
from __future__ import annotations

import asyncio
from collections.abc import Callable
from copy import copy
from dataclasses import dataclass
import inspect
import logging
from typing import TYPE_CHECKING

from .fiber import Effect

if TYPE_CHECKING:
    from .context import Context


@dataclass
class EventOptions:
    prepend: bool = False
    unfiltered: bool = False


@dataclass(eq=False)
class Hook:
    ctx: Context
    callback: Callable[..., object]
    unfiltered: bool = False

    def match(self, predicate: Callable[[Context], bool] | None) -> bool:
        """Check eligibility against the registration context synchronously."""
        return self.unfiltered or predicate is None or bool(Hook(self.ctx, predicate).invoke(self.ctx, sync=True))

    def invoke(self, *args: object, sync: bool = False) -> object:
        result = self.callback(*args)
        if sync and inspect.isawaitable(result):
            if inspect.iscoroutine(result):
                result.close()
            raise TypeError("synchronous event callback returned an awaitable")
        return result


class EventsService:
    """One event bus, bound to the caller for listener ownership."""

    def __init__(self, ctx: Context) -> None:
        self.ctx = ctx
        self._hooks: dict[object, list[Hook]] = {}

    def bind(self, ctx: Context) -> EventsService:
        """Share this bus while registering effects through the caller."""
        bound = copy(self)
        bound.ctx = ctx
        return bound

    def on(
        self, name: str, listener: Callable[..., object], *,
        prepend: bool = False, once: bool = False, unfiltered: bool = False,
    ) -> Effect:
        """Register a listener; duplicate registrations are independent."""
        self.ctx.fiber.active(raise_=True)
        options = EventOptions(prepend, unfiltered)

        def invoke(*args: object) -> object:
            if once:
                registration.close()
            return listener(*args)

        def register() -> Callable[[], None]:
            key = (name, self.ctx.fiber) if name == "internal/update" and not options.unfiltered else name
            hooks = self._hooks.setdefault(key, [])
            hook = Hook(self.ctx, invoke, options.unfiltered)
            if options.prepend:
                hooks.insert(0, hook)
            else:
                hooks.append(hook)

            def unregister() -> None:
                hooks.remove(hook)
                if not hooks:
                    del self._hooks[key]

            return unregister

        intercepted = self.bail("internal/listener", self.ctx, name, invoke, options)
        if intercepted is not None and intercepted is not False:
            if not isinstance(intercepted, Effect):
                raise TypeError("listener interceptors must return an Effect, None, or False")
            registration = intercepted
        else:
            registration = self.ctx.effect(register, label=f"ctx.on({name!r})")
        return registration

    def once(
        self, name: str, listener: Callable[..., object], *,
        prepend: bool = False, unfiltered: bool = False,
    ) -> Effect:
        return self.on(name, listener, prepend=prepend, once=True, unfiltered=unfiltered)

    def _select(
        self, mode: str, name: str, args: list[object],
        filter: Callable[[Context], bool] | None,
    ) -> tuple[Hook, ...]:
        if not name.startswith("internal/") and self._hooks.get("internal/dispatch"):
            self.emit("internal/dispatch", mode, name, args, filter)
        hooks = self._hooks.get(name, [])
        if name == "internal/update":
            owner = args[0] if args else self.ctx.fiber
            hooks = self._hooks.get((name, owner), []) + hooks
        selected: list[Hook] = []
        # Match Array.filter: fixed initial length, with live indexed reads.
        for index in range(len(hooks)):
            if index >= len(hooks):
                break
            hook = hooks[index]
            if hook.match(filter):
                selected.append(hook)
        return tuple(selected)

    def observe(self, name: str, *args: object, filter: Callable[[Context], bool] | None = None) -> None:
        """Notify lifecycle observers without letting one failure skip the rest."""
        values = list(args)
        for hook in self._select("emit", name, values, filter):
            try:
                hook.invoke(*values, sync=True)
            except Exception:
                logging.getLogger(__name__).exception("Lifecycle observer failed")

    def emit(
        self, name: str, *args: object, filter: Callable[[Context], bool] | None = None,
    ) -> None:
        """Run a snapshot synchronously; a failure stops dispatch."""
        values = list(args)
        for hook in self._select("emit", name, values, filter):
            hook.invoke(*values, sync=True)

    def bail(
        self, name: str, *args: object, filter: Callable[[Context], bool] | None = None,
    ) -> object:
        """Return the first synchronous result other than None or False."""
        values = list(args)
        for hook in self._select("bail", name, values, filter):
            result = hook.invoke(*values, sync=True)
            if result is not None and result is not False:
                return result
        return None

    async def serial(
        self, name: str, *args: object, filter: Callable[[Context], bool] | None = None,
    ) -> object:
        """Await listeners in order until one returns a bail value."""
        values = list(args)
        for hook in self._select("serial", name, values, filter):
            result = hook.invoke(*values)
            if inspect.isawaitable(result):
                result = await result
            else:
                # Like awaiting a resolved source promise, permit other work.
                await asyncio.sleep(0)
            if result is not None and result is not False:
                return result
        return None

    async def parallel(
        self, name: str, *args: object, filter: Callable[[Context], bool] | None = None,
    ) -> None:
        """Wait for all listeners, then raise their failures as an exception group.

        Canceling this dispatch cancels and joins its outstanding listeners.
        A listener failure alone never cancels siblings.
        """
        values = list(args)
        hooks = self._select("parallel", name, values, filter)

        async def invoke(hook: Hook) -> BaseException | None:
            try:
                result = hook.invoke(*values)
                if inspect.isawaitable(result):
                    await result
            except BaseException as error:
                return error
            return None

        results = await asyncio.gather(*(invoke(hook) for hook in hooks))
        errors = [error for error in results if error is not None]
        if errors:
            raise BaseExceptionGroup(f"one or more listeners of event {name!r} failed", errors)

    def waterfall(
        self, name: str, *args: object, filter: Callable[[Context], bool] | None = None,
    ) -> object:
        """Wrap the final callback with listeners receiving a one-use next().

        Return values, including awaitables, pass through unchanged.
        """
        values = list(args)
        callbacks = iter(self._select("waterfall", name, values, filter))
        if not values or not callable(values[-1]):
            raise TypeError("waterfall requires a final callable")
        inner = values.pop()

        def dispatch() -> object:
            hook = next(callbacks, None)
            if hook is None:
                return inner()
            called = False

            def continuation() -> object:
                nonlocal called
                if called:
                    raise RuntimeError("next() called multiple times")
                called = True
                return dispatch()

            return hook.callback(*values, continuation)

        return dispatch()
