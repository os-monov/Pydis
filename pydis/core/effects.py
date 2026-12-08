"""Explicit effect lifetimes owned by a Fiber, without global task tracking."""
from __future__ import annotations

import asyncio
from collections.abc import AsyncIterable, Awaitable, Callable, Iterable
from dataclasses import dataclass, field
import inspect
import logging
from typing import TYPE_CHECKING, TypeAlias

from pydis.core.utils import DisposableList

if TYPE_CHECKING:
    from .fiber import Fiber

Disposable: TypeAlias = Callable[[], Awaitable[None] | None]
SyncEffect: TypeAlias = Disposable | Iterable[Disposable | None] | None
EffectResult: TypeAlias = SyncEffect | Awaitable[Disposable | None]
_logger = logging.getLogger("pydis.core.fiber")


class Callback:
    """Invoke setup or cleanup immediately, validating async execution."""

    def __init__(self, execute: Callable[[], object]) -> None:
        self.execute = execute

    def invoke(self) -> object:
        if inspect.iscoroutinefunction(self.execute) or inspect.iscoroutinefunction(
            getattr(self.execute, "__call__", None)
        ):
            asyncio.get_running_loop()
        result = self.execute()
        if inspect.isawaitable(result):
            try:
                asyncio.get_running_loop()
            except RuntimeError:
                # An ordinary factory can unexpectedly return a coroutine.
                if inspect.iscoroutine(result):
                    result.close()
                raise
        return result


@dataclass
class EffectMetadata:
    label: str
    children: list[EffectMetadata] = field(default_factory=list)


class Effect:
    """A registration with explicit readiness, closure, and owned execution.

    Obtain effects from Fiber.effect(). Futures/events expose outcomes; tasks
    remain private, strongly retained by this effect and its structural owner.
    """

    def __init__(self, owner: Fiber, label: str) -> None:
        self._owner = owner
        self.metadata = EffectMetadata(label)
        self._remove: Callable[[], bool]
        self._cleanups: list[Disposable] = []
        self._ready = asyncio.Event()
        self._closed = asyncio.Event()
        self._closing = False
        self.error: BaseException | None = None
        self._cleanup_error: BaseException | None = None
        self._setup_task: asyncio.Task[None] | None = None
        self._cleanup_task: asyncio.Task[None] | None = None

    def _initialize(self, execute: Callable[[], EffectResult]) -> None:
        async def resolve(pending: Awaitable[object]) -> None:
            try:
                self._collect(await pending)
            except BaseException as error:
                self.error = error
                self._closing = True
            finally:
                self._ready.set()
            if self._closing:
                try:
                    self._dispose()
                except BaseException:
                    pass  # Disposal retains the error for closed() waiters.

        try:
            result = Callback(execute).invoke()
            if inspect.isawaitable(result):
                self._setup_task = asyncio.create_task(resolve(result))
                return
            self._collect(result, allow_iterable=True)
        except BaseException as error:
            self.error = error
            self._ready.set()
            self.close()  # Rollback uses the same disposal path.
            raise
        self._ready.set()
        if self._closing:
            self._dispose()

    def _collect(self, value: object, *, allow_iterable: bool = False) -> None:
        if value is None:
            return
        if callable(value):
            self._cleanups.append(value)
            if isinstance(value, Effect):
                self._owner.effects.remove(value)
                self.metadata.children.append(value.metadata)
            return
        if isinstance(value, AsyncIterable):
            raise NotImplementedError("Async generator effects are not implemented yet")
        if allow_iterable and isinstance(value, Iterable) and not isinstance(value, (str, bytes)):
            iterator = iter(value)
            while True:
                try:
                    item = next(iterator)
                except StopIteration as done:
                    self._collect(done.value)
                    return
                self._collect(item)
        raise TypeError("Invalid effect")

    def initialized(self) -> bool:
        """Return whether setup finished, successfully or with a retained error."""
        return self._ready.is_set()

    async def ready(self) -> None:
        """Observe setup without being able to cancel the owned setup task."""
        await self._ready.wait()
        if self.error is not None:
            raise self.error

    def close(self) -> None:
        """Request cleanup immediately; repeated requests are no-ops."""
        if self._closing:
            return
        self._closing = True
        if self._ready.is_set():
            self._dispose()

    __call__ = close  # A synchronous disposer remains usable as a callback.

    def pending(self) -> bool:
        """Return whether cleanup is unfinished, including before close()."""
        return not self._closed.is_set()

    def failed(self) -> bool:
        """Return whether setup or cleanup failed, even after being observed."""
        return self.error is not None or self._cleanup_error is not None

    async def closed(self) -> None:
        """Observe the same retained closure outcome on every wait."""
        await self._closed.wait()
        if self._cleanup_error is not None:
            raise self._cleanup_error
        if self.error is not None:
            raise self.error

    def _dispose(self) -> None:
        callbacks, self._cleanups = self._cleanups, []

        def invoke() -> Iterable[object]:
            for callback in reversed(callbacks):
                result = Callback(callback).invoke()
                if isinstance(callback, Effect) and callback.pending():
                    # A child close() requests disposal; also join its completion.
                    result = callback.closed()
                yield result

        remaining = iter(invoke())

        async def resolve(pending: Awaitable[object]) -> None:
            try:
                await pending
                for result in remaining:
                    if inspect.isawaitable(result):
                        await result
            except BaseException as error:
                self._cleanup_error = error
                if self.error is not None:
                    _logger.error("Effect rollback failed", exc_info=(type(error), error, error.__traceback__))
            finally:
                self._remove()
                self._closed.set()

        try:
            for result in remaining:
                if inspect.isawaitable(result):
                    self._cleanup_task = asyncio.create_task(resolve(result))
                    return
        except BaseException as error:
            self._cleanup_error = error
            raise
        finally:
            if self._cleanup_task is None:
                self._remove()
                self._closed.set()


class Effects(DisposableList[Effect]):
    """Live resource registrations plus the same Effects retained during cleanup.

    close() starts cleanup synchronously; aclose() joins it and reports failures
    once. Errors on one Effect do not prevent sibling cleanup. The collection
    retains outcomes even when a failed Effect removes its live registration.
    """

    def __init__(self) -> None:
        super().__init__()
        self.cleanup: tuple[Effect, ...] | None = None
        self._lock = asyncio.Lock()

    def lock(self) -> asyncio.Lock:
        """Serialize operations owned by this collection with async with."""
        return self._lock

    def capture(self) -> None:
        """Retain the reverse cleanup order before setup/cleanup removes entries."""
        if self.cleanup is None:
            self.cleanup = tuple(reversed(list(self)))

    def reorder(self, effect: Effect) -> None:
        """Collect a returned startup disposer after resources created by startup."""
        effect._remove()
        effect._remove = self.add(effect)
        if self.cleanup is not None:
            self.cleanup = (effect,) + tuple(item for item in self.cleanup if item is not effect)

    def pending(self) -> bool:
        effects = self if self.cleanup is None else self.cleanup
        return any(effect.pending() for effect in effects)

    def failed(self) -> bool:
        effects = self if self.cleanup is None else self.cleanup
        return any(effect.failed() for effect in effects)

    def close(self) -> None:
        """Request cleanup in reverse order, retaining errors for aclose()."""
        self.capture()
        for effect in self.cleanup:
            try:
                effect.close()
            except BaseException:
                pass  # Effect.closed() retains the failure for reporting.

    async def aclose(self) -> None:
        """Join cleanup; canceling this waiter cannot cancel Effect execution."""
        self.close()
        cleanup = self.cleanup
        results = await asyncio.gather(
            *(effect.closed() for effect in cleanup), return_exceptions=True,
        )
        if self.cleanup is not cleanup:
            return  # Another waiter has already reported these outcomes.
        for error in results:
            if isinstance(error, BaseException):
                _logger.error("Effect cleanup failed", exc_info=(type(error), error, error.__traceback__))
        self.cleanup = ()

    def reset(self) -> None:
        """Accept registrations for another activation after cleanup was joined."""
        if self.cleanup is not None and self.cleanup != ():
            raise RuntimeError("effect cleanup must be joined before resetting")
        self.cleanup = None
