"""Named services with shared state and caller-bound Context views."""
from __future__ import annotations

from typing import ClassVar, Self, TYPE_CHECKING

if TYPE_CHECKING:
    from .context import Context


class Service:
    """Register a service whose methods use the consuming Context.

    Views share the exact instance dictionary, including scalar assignments.
    Only the Context lives in a per-view slot. Normal methods, properties,
    inheritance, and async methods therefore work without descriptor proxies.
    Subclasses must keep their state in ordinary attributes, not extra slots.
    """

    __slots__ = ("_context", "__dict__", "__weakref__")
    provide: ClassVar[str | None] = None

    def __init_subclass__(cls, **kwargs: object) -> None:
        super().__init_subclass__(**kwargs)
        if cls.__dict__.get("__slots__"):
            raise TypeError("Service subclasses must use ordinary attributes, not additional slots")

    def __init__(self, ctx: Context, name: str | None = None) -> None:
        name = name if name is not None else type(self).provide
        if not isinstance(name, str) or not name:
            raise TypeError("a service needs a nonempty name or class-level provide")
        self._context = ctx
        self.name = name
        ctx.provide(name, self)

    @property
    def ctx(self) -> Context:
        """The caller's Context on a bound view; the provider's on the original."""
        return self._context

    def bind(self, ctx: Context) -> Self:
        """Share service state while keeping this view's caller Context independent."""
        bound = object.__new__(type(self))
        bound.__dict__ = self.__dict__
        bound._context = ctx
        return bound
