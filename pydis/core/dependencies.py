"""The provider relationships retained by one plugin activation."""
from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from .fiber import Fiber
    from .reflect import Implementation


class Dependencies:
    """Bind required service names to implementations until consumer cleanup ends."""

    def __init__(self, fiber: Fiber) -> None:
        self.fiber = fiber
        self._bindings: dict[str, Implementation] = {}

    def get(self, name: str) -> Implementation | None:
        return self._bindings.get(name)

    def missing(self) -> tuple[str, ...]:
        ctx = self.fiber.ctx
        if ctx is None:
            return self.fiber.requirements
        return tuple(name for name in self.fiber.requirements if not ctx.reflect.has(name))

    def register(self) -> None:
        """Select available providers and record this Fiber as their consumer."""
        if self._bindings:
            raise RuntimeError("dependencies are already registered")
        if self.missing():
            raise RuntimeError("required services are not available")
        ctx = self.fiber.ctx
        if not self.fiber.requirements:
            return
        assert ctx is not None
        for name in self.fiber.requirements:
            implementation = ctx.reflect._get_implementation(name)
            assert implementation is not None
            self._bindings[name] = implementation
            implementation.dependents.add(self.fiber)

    def stale(self) -> bool:
        """Check provider identity and readiness without changing lifecycle state."""
        ctx = self.fiber.ctx
        if not self._bindings or ctx is None:
            return False
        return any(
            ctx.reflect._get_implementation(name) is not implementation
            or not implementation.ctx.fiber.available()
            for name, implementation in self._bindings.items()
        )

    def deregister(self) -> None:
        """Release providers only after this activation's cleanup has finished."""
        if not self._bindings:
            return
        for implementation in self._bindings.values():
            implementation.dependents.discard(self.fiber)
        self._bindings.clear()
        assert self.fiber.ctx is not None
        self.fiber.ctx.reflect.notify()
