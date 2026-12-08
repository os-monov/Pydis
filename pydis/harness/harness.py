"""Application assembly around an owned root Context."""
from __future__ import annotations

import asyncio
from collections.abc import Mapping
from typing import Self

from pydis.core import Context
from pydis.plugins.sessions import Sessions


class Harness:
    """Collect plugins, build once, and own their shared root lifetime.

    Services are accessible through ctx and typed application shortcuts.
    """

    def __init__(self) -> None:
        self.ctx = Context()
        # None means the configuration has been consumed or the harness closed.
        self._plugins: list[tuple[object, Mapping[str, object] | None]] | None = []

    @property
    def sessions(self) -> Sessions:
        """Return the installed session service, or explain its missing dependency."""
        service = self.ctx.get('sessions')
        if not isinstance(service, Sessions):
            raise RuntimeError('install Sessions to use harness.sessions')
        return service

    def plugin(self, plugin: object, values: Mapping[str, object] | None = None) -> Self:
        """Queue a plugin and a shallow copy of its settings; do not start it yet."""
        if self._plugins is None or not self.ctx.fiber.active():
            raise RuntimeError("cannot configure a started or closed harness")
        if values is not None and not isinstance(values, Mapping):
            raise TypeError("plugin settings values must be a mapping")
        self._plugins.append((plugin, None if values is None else dict(values)))
        return self

    async def build(self) -> Self:
        """Register all queued plugins before waiting for their readiness.

        This allows a consumer to precede its required provider. Missing services
        keep readiness pending, as in the core; callers may use asyncio.timeout.
        Failure or cancellation closes the root and joins owned cleanup before
        propagating the original outcome. Build is single-use, including failure.
        Readiness covers queued plugins, not arbitrary background work or nested
        plugins their initializers did not explicitly await.
        """
        if self._plugins is None or not self.ctx.fiber.active():
            raise RuntimeError("harness has already started or closed")
        plugins, self._plugins = self._plugins, None
        waiters: list[asyncio.Task[None]] = []
        try:
            fibers = [self.ctx.plugin(plugin, values) for plugin, values in plugins]
            waiters = [asyncio.create_task(fiber.ready()) for fiber in fibers]
            await asyncio.gather(*waiters)
            self.ctx.fiber.active(raise_=True)
            return self
        except BaseException:
            # Cancel readiness observers, never plugin-owned initialization tasks.
            for waiter in waiters:
                waiter.cancel()
            await self.aclose()
            raise
        finally:
            await asyncio.gather(*waiters, return_exceptions=True)

    async def aclose(self) -> None:
        """Permanently close the root and join plugin cleanup; safe to repeat.

        Canceling this waiter does not cancel core-owned cleanup. A subsequent
        aclose() can join that work. Shutdown waits for initializers to settle.
        """
        self._plugins = None
        await self.ctx.fiber.aclose()
