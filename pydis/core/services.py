"""Provided service records and their downstream cleanup barriers."""
from __future__ import annotations

from collections.abc import Awaitable
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from .fiber import Fiber
    from .reflect import Implementation


class Services:
    """Track provided implementations, not resource cleanup callbacks."""

    def __init__(self, fiber: Fiber) -> None:
        self.fiber = fiber
        self._implementations: set[Implementation] = set()

    def register(self, implementation: Implementation) -> None:
        self._implementations.add(implementation)

    def notify(self) -> None:
        """Refresh consumers and scoped observers when provider readiness changes."""
        for implementation in tuple(self._implementations):
            implementation.ctx.isolate(implementation.name, implementation.isolate).reflect.notify(implementation.name)

    def pending(self, implementation: Implementation | None = None) -> bool:
        implementations = self._implementations if implementation is None else (implementation,)
        return any(item.dependents for item in implementations)

    async def released(self, implementation: Implementation | None = None) -> None:
        """Wait for consumers of one provision, or all provisions, to unload."""
        while self.pending(implementation):
            assert self.fiber.ctx is not None
            updated = self.fiber.ctx.root.reflect.updated
            await updated.wait()

    def deregister(self, implementation: Implementation) -> Awaitable[None] | None:
        """Forget a provision once consumers release it; does not close its resource."""
        async def release() -> None:
            await self.released(implementation)
            self._implementations.discard(implementation)

        if self.pending(implementation):
            return release()
        self._implementations.discard(implementation)
        return None
