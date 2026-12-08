"""Sequence initialization, dependency retirement, and permanent shutdown."""
from __future__ import annotations

import asyncio
from collections.abc import Callable
from enum import Enum
import inspect
from typing import TYPE_CHECKING

from .effects import Callback, Disposable, Effect, EffectResult

if TYPE_CHECKING:
    from .fiber import Fiber


class FiberStatus(Enum):
    """Lifecycle phase; unfinished startup/cleanup is tracked by its Effects."""

    PENDING = "pending"
    INITIALIZING = "initializing"
    ACTIVE = "active"
    RETIRING = "retiring"
    CLOSING = "closing"
    CLOSED = "closed"


class FiberController:
    """Own lifecycle execution separately from an activation's resource Effects."""

    def __init__(self, fiber: Fiber) -> None:
        self.fiber = fiber
        self._status = FiberStatus.ACTIVE
        # Startup and its returned disposer belong to the activation's Effects.
        self.initialization: Effect | None = None
        self.execute: Callable[[], object] | None = None
        # Owns the activation loop or a plain Fiber's ordered shutdown.
        # Never placed in fiber.effects: that would make cleanup wait on itself.
        self._execution: Effect | None = None
        # Completion of one activation cleanup, separate from permanent closure.
        self._released = asyncio.Event()

    @property
    def status(self) -> FiberStatus:
        return self._status

    @status.setter
    def status(self, value: FiberStatus) -> None:
        previous, self._status = self._status, value
        if previous is value or self.fiber.ctx is None:
            return
        # Notifications cannot strand cleanup when an observer throws.
        self.fiber.ctx.events.observe("internal/status", self.fiber, previous)
        if (previous is FiberStatus.ACTIVE) != (value is FiberStatus.ACTIVE):
            self.fiber.services.notify()

    async def restart(self) -> None:
        """Retire the current instance and activate its registered factory again."""
        if self.status in (FiberStatus.CLOSING, FiberStatus.CLOSED):
            raise RuntimeError("cannot restart a closed plugin")
        if self.execute is None:
            raise RuntimeError("Fiber has no plugin factory")
        if self.status is FiberStatus.PENDING and self.fiber.requirements:
            if not self.fiber.missing():
                await self.ready()
            return
        await self.aclose(terminal=False)
        if self.status in (FiberStatus.CLOSING, FiberStatus.CLOSED):
            raise RuntimeError("plugin closed during restart")
        if not self.fiber.requirements:
            self.initialize(self.execute)
        if not self.fiber.missing():
            await self.ready()

    def stale(self) -> bool:
        """Inspect retained providers without mutating this activation."""
        return self.fiber.dependencies.stale()

    def invalidate(self, *, notify: bool = True) -> bool:
        """Retire stale providers; registry sweeps batch their own notification."""
        if self.status in (FiberStatus.RETIRING, FiberStatus.CLOSING, FiberStatus.CLOSED):
            return False
        if not self.stale():
            return False
        self.status = FiberStatus.RETIRING
        if notify and self.fiber.ctx is not None:
            self.fiber.ctx.reflect.notify()
        return True

    def pending(self) -> bool:
        return self._execution is not None and self._execution.pending()

    def run(self, execute: Callable[[], EffectResult]) -> None:
        """Start the owned activation loop; each replacement waits for cleanup."""
        asyncio.get_running_loop()
        if self._execution is not None:
            raise RuntimeError("Fiber controller has already started")
        ctx = self.fiber.ctx
        assert ctx is not None

        async def run() -> None:
            try:
                while self.status not in (FiberStatus.CLOSING, FiberStatus.CLOSED):
                    if self.status is FiberStatus.RETIRING:
                        await self._close()
                        continue
                    updated = ctx.root.reflect.updated
                    if self.fiber.dependencies.missing():
                        await updated.wait()
                        continue
                    self.fiber.dependencies.register()
                    self.status = FiberStatus.INITIALIZING
                    if self.status is not FiberStatus.INITIALIZING:
                        continue
                    self.fiber.effects.reset()
                    self._released = asyncio.Event()
                    self.initialization = self.fiber.effect(execute, label="plugin initialize")
                    try:
                        await self.initialization.ready()
                    except asyncio.CancelledError:
                        if asyncio.current_task().cancelling():
                            raise
                    except BaseException:
                        pass  # Initialization retains the outcome.
                    ctx.reflect.notify()
                    while self.status is FiberStatus.ACTIVE:
                        updated = ctx.root.reflect.updated
                        await updated.wait()
                    await self._close()
            finally:
                await self._close()

        self._execution = Effect(self.fiber, "plugin lifecycle")
        self._execution._remove = lambda: False
        self._execution._initialize(run)

    def initialize(self, execute: Callable[[], object]) -> None:
        """Initialize once, or repeat when declared requirements are replaced.

        Requires a running loop. Each invocation returns a cleanup callable or
        None, optionally asynchronously. Current startup failures roll back the
        registration; a superseded startup is cleaned up before its replacement.
        ready() waits for a usable activation, not just a settled initializer.
        """
        self.fiber.active(raise_=True)
        if self.initialization is not None or self._execution is not None:
            raise RuntimeError("Fiber initialization has already started")
        asyncio.get_running_loop()
        self._released = asyncio.Event()
        self.status = FiberStatus.PENDING if self.fiber.requirements else FiberStatus.INITIALIZING

        async def run() -> Disposable | None:
            try:
                if not self.fiber.active() or self.status is FiberStatus.RETIRING:
                    return None
                result = Callback(execute).invoke()
                if inspect.isawaitable(result):
                    result = await result
                if result is not None and not callable(result):
                    raise TypeError("initializer must return a cleanup callable or None")
                if result is not None:
                    # The returned disposer is collected after effects created by
                    # initialize(), so it precedes them in reverse cleanup order.
                    initialization = self.initialization
                    assert initialization is not None
                    self.fiber.effects.reorder(initialization)
                if self.status is FiberStatus.INITIALIZING:
                    self.status = FiberStatus.ACTIVE
                return result
            except BaseException:
                # Retain failure outcomes before Effect rollback removes itself.
                self.fiber.effects.capture()
                # A superseded activation cannot fail the replacement.
                if self.status is not FiberStatus.RETIRING:
                    self.close()
                raise
            finally:
                if self.fiber.ctx is not None:
                    self.fiber.ctx.reflect.notify()

        if self.fiber.requirements:
            self.run(run)
        else:
            self.initialization = self.fiber.effect(run, label="plugin initialize")

    async def ready(self) -> None:
        """Wait for plugin initialization, without canceling owned startup.

        Startup failure waits for rollback and rethrows its original error.
        A closed Fiber raises RuntimeError rather than reporting readiness.
        Missing requirements may keep this wait pending indefinitely; fiber.missing()
        reports them. This does not wait for unrelated effects or background tasks.
        """
        if self._execution is not None:
            assert self.fiber.ctx is not None
            while self.status not in (FiberStatus.CLOSING, FiberStatus.CLOSED):
                updated = self.fiber.ctx.root.reflect.updated
                if self.fiber.available():
                    return
                await updated.wait()
            await self.aclose()
        if self.initialization is not None:
            try:
                await self.initialization.ready()
            except asyncio.CancelledError:
                if asyncio.current_task().cancelling():
                    raise
                await self.aclose()
                raise
            except BaseException:
                await self.aclose()
                raise
        if not self.fiber.active():
            await self.aclose()
            raise RuntimeError("plugin closed before becoming ready")

    def close(self, *, terminal: bool = True) -> None:
        """Request cleanup; terminal=False retires only the current activation.

        Permanent closure always wins over a later retirement request. A
        dependency-driven registration restarts once its providers are usable.
        """
        if self.status not in (FiberStatus.CLOSING, FiberStatus.CLOSED):
            if self.status is not FiberStatus.RETIRING:
                self._released = asyncio.Event()
            self.status = FiberStatus.CLOSING if terminal else FiberStatus.RETIRING
            # Retirement must include resources still being created by startup.
            if terminal:
                self.fiber.effects.capture()
            if self.fiber.ctx is not None:
                self.fiber.ctx.reflect.notify()
        terminal = self.status in (FiberStatus.CLOSING, FiberStatus.CLOSED)
        if self._execution is None and self.fiber.services.pending():
            self._execution = Effect(self.fiber, "fiber shutdown")
            self._execution._remove = lambda: False
            self._execution._initialize(self._close)
            self._execution.close()
        if self._execution is not None:
            if terminal:
                self._execution.close()
        elif self.initialization is None or self.initialization.initialized():
            self.fiber.effects.close()
        if terminal and self.fiber.link is not None:
            self.fiber.link.close()
        if terminal and not self.fiber.pending():
            self.status = FiberStatus.CLOSED

    async def aclose(self, *, terminal: bool = True) -> None:
        """Join the requested cleanup without canceling owned execution."""
        self.close(terminal=terminal)
        released = self._released
        if self._execution is not None:
            if self.status in (FiberStatus.CLOSING, FiberStatus.CLOSED):
                await self._execution.closed()
            else:
                await released.wait()
        else:
            await self._close()

    async def _close(self) -> None:
        """Settle startup, release consumers, then close resources and providers."""
        if self.initialization is not None:
            try:
                await self.initialization.ready()
            except asyncio.CancelledError:
                if asyncio.current_task().cancelling():
                    raise
            except BaseException:
                pass  # Effects reports the retained initialization error.
        await self.fiber.services.released()
        await self.fiber.effects.aclose()
        self.fiber.dependencies.deregister()
        self._released.set()
        if self.status is FiberStatus.CLOSING:
            self.status = FiberStatus.CLOSED
        elif self.status is FiberStatus.RETIRING:
            self.fiber.effects.reset()
            self.status = FiberStatus.PENDING
            if not self.fiber.requirements:
                self.initialization = None
                self._execution = None
            if self.fiber.ctx is not None:
                self.fiber.ctx.reflect.notify()
