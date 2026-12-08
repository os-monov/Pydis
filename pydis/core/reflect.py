"""Scoped service storage and ownership checks."""
from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Iterable, Mapping
from dataclasses import dataclass, field
from typing import TYPE_CHECKING

from .events import EventsService
from .registry import RegistryService
from .service import Service
from .fiber import Effect, Fiber

if TYPE_CHECKING:
    from .context import Context


@dataclass(eq=False)
class Implementation:
    """A provided value, definition context, and original isolation label."""

    ctx: Context
    value: object
    isolate: object
    name: str
    dependents: set[Fiber] = field(default_factory=set)


@dataclass
class Accessor:
    """A computed property evaluated against the calling Context."""

    get: Callable[[Context], object]
    set: Callable[[Context, object], bool] | None = None


class ReflectService:
    """Resolve services for one Context against a shared root store."""

    def __init__(self, ctx: Context, parent: ReflectService | None = None) -> None:
        self.ctx = ctx
        if parent is None:
            # Root notification signal; reacquire it after each notification.
            self.updated = asyncio.Event()
        self.store: dict[object, Implementation] = {} if parent is None else parent.store
        # None marks a declared service; accessors carry their own hooks.
        self.props: dict[str, Accessor | None] = {} if parent is None else parent.props

    def _get_implementation(self, name: str, *, bound: bool = False) -> Implementation | None:
        label = self.ctx._isolate.get(name)
        if bound:
            context = self.ctx
            while context is not None:
                fiber = context.fiber
                if name in fiber.requirements:
                    if label is fiber.ctx._isolate.get(name):
                        return fiber.dependencies.get(name)
                    break  # An isolated view must not inherit another scope's commitment.
                context = context._parent
        return self.store.get(label) if label is not None else None

    def has(self, name: str) -> bool:
        """Check scoped registration and provider readiness, not value truthiness."""
        implementation = self._get_implementation(name)
        return implementation is not None and implementation.ctx.fiber.available()

    def notify(self, name: str | None = None) -> None:
        """Invalidate changed activations and wake dependency/lifecycle waiters.

        Propagate unavailability through chains before waking any coroutine.
        Replace the root's signal before waking waiters. Capturing the signal
        before checking requirements avoids missing a change between waits.
        """
        root = self.ctx.root.reflect
        registry = root._get_implementation("registry")
        if registry is not None and isinstance(registry.value, RegistryService):
            registry.value._refresh()
        updated, root.updated = root.updated, asyncio.Event()
        updated.set()
        events = root._get_implementation("events")
        if name is not None and events is not None:
            implementation = self._get_implementation(name)
            label = self.ctx._isolate.get(name)
            events.value.bind(self.ctx).observe(
                "internal/service", name,
                implementation.value if implementation is not None else None,
                filter=lambda ctx: ctx._isolate.get(name) is label,
            )

    def get(self, name: str, *, bound: bool = False) -> object:
        implementation = self._get_implementation(name, bound=bound)
        value = implementation.value if implementation is not None else None
        return value.bind(self.ctx) if isinstance(value, (Service, EventsService, RegistryService)) else value

    def set(self, name: str, value: object) -> bool:
        implementation = self._get_implementation(name)
        if implementation is None:
            raise ValueError(f"cannot set service {name!r} without provide")
        if implementation.ctx.fiber is not self.ctx.fiber:
            raise PermissionError(f"cannot set service {name!r} from another Fiber")
        implementation.value = value
        return True

    def _validate_name(self, name: str) -> None:
        if name.startswith("_") or hasattr(type(self.ctx), name) or name in self.ctx.__dict__:
            raise ValueError(f"property name {name!r} conflicts with a context attribute")

    def provide(self, name: str, value: object = None) -> Effect:
        self._validate_name(name)

        def register() -> Callable[[], Awaitable[None] | None]:
            if isinstance(self.props.get(name), Accessor):
                raise ValueError(f"property {name!r} is already declared as an accessor")
            self.props[name] = None
            self.ctx.root._isolate.setdefault(name, object())
            label = self.ctx._isolate[name]
            if label in self.store:
                raise ValueError(f"service {name!r} is already registered")
            implementation = Implementation(self.ctx, value, label, name)
            self.store[label] = implementation
            owner = self.ctx.fiber
            owner.services.register(implementation)

            def unregister() -> Awaitable[None] | None:
                if self.store.get(implementation.isolate) is implementation:
                    del self.store[implementation.isolate]
                    self.notify(name)
                return owner.services.deregister(implementation)

            return unregister

        # Owns the service registration and waits for its consumers on removal.
        # The plugin registers separate Effects to close the underlying resource.
        effect = self.ctx.effect(register, label=f"ctx.provide({name!r})")
        if self.ctx.fiber.available():
            self.notify(name)
        return effect

    def accessor(
        self, name: str, *, get: Callable[[Context], object],
        set: Callable[[Context, object], bool] | None = None,
    ) -> Effect:
        """Register a computed property until its owning effect closes."""
        self._validate_name(name)

        def register() -> Callable[[], None]:
            if name in self.props:
                raise ValueError(f"property {name!r} is already declared")
            self.props[name] = Accessor(get, set)

            def unregister() -> None:
                del self.props[name]

            return unregister

        return self.ctx.effect(register, label=f"ctx.accessor({name!r})")

    def mixin(self, source: str, members: Iterable[str] | Mapping[str, str]) -> Effect:
        """Forward service members; mappings use source member -> Context alias."""
        if isinstance(members, str):
            raise TypeError("mixin members must be a collection, not a string")

        def register() -> Iterable[Effect]:
            entries = tuple(members.items()) if isinstance(members, Mapping) else tuple(
                (name, name) for name in members
            )
            for member, alias in entries:
                def get(caller: Context, member: str = member) -> object:
                    target = getattr(caller, source, None)
                    return None if target is None else getattr(target, member)

                def set(caller: Context, value: object, member: str = member) -> bool:
                    target = getattr(caller, source, None)
                    if target is None:
                        return False
                    setattr(target, member, value)
                    return True

                yield self.accessor(alias, get=get, set=set)

        return self.ctx.effect(register, label=f"ctx.mixin({source!r})")
