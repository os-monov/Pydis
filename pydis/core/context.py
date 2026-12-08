"""Context entry points and inherited effect ownership."""
from __future__ import annotations

from collections import ChainMap
from collections.abc import Callable, Iterable, Mapping
from copy import copy
from typing import Self, cast

from .events import EventsService
from .fiber import Effect, EffectResult, Fiber
from .reflect import Accessor, ReflectService
from .registry import RegistryService


class Context:
    """Access effects through an owner, shared by default with derived contexts.

    Contexts select service scopes independently of Fiber ownership.
    Class plugins have owned Fibers and scoped required dependencies.
    """

    def __init__(self) -> None:
        self._root = self
        self._parent: Context | None = None
        self._fiber: Fiber | None = Fiber()
        self._fiber.ctx = self
        self._isolate: ChainMap[str, object] = ChainMap()
        self.reflect = ReflectService(self)
        self.provide("registry", RegistryService(self))
        self.provide("events", EventsService(self))
        self.mixin("events", ["on", "once", "emit", "parallel", "serial", "bail", "waterfall"])
        # Built-ins persist through resource draining, as in the source bootstrap.
        self.fiber.effects.clear()

    @property
    def root(self) -> Context:
        return self._root

    @property
    def fiber(self) -> Fiber:
        if self._fiber is not None:
            return self._fiber
        assert self._parent is not None
        return self._parent.fiber

    @fiber.setter
    def fiber(self, value: Fiber) -> None:
        self._fiber = value

    def extend(self, *, fiber: Fiber | None = None) -> Self:
        """Derive a context, inheriting its owner's identity unless overridden.

        Fiber and service scopes are inherited, not arbitrary metadata.
        Selecting another Fiber does not attach it to the parent's lifetime.
        """
        child = copy(self)
        child._parent = self
        child._fiber = fiber
        child.reflect = ReflectService(child, self.reflect)
        return child

    def plugin(
        self, plugin: object, values: Mapping[str, object] | None = None,
    ) -> Fiber:
        """Load a plugin under this Context and return its owned Fiber."""
        return cast(RegistryService, self.get("registry")).plugin(plugin, values)

    def effect(
        self, execute: Callable[[], EffectResult], label: str = "anonymous",
    ) -> Effect:
        return self.fiber.effect(execute, label)

    def isolate(self, name: str, label: object | None = None) -> Self:
        """Select a separate service slot, sharing the same Fiber.

        Labels are opaque object() tokens. Reusing a token joins scopes within
        one root; omitting it creates a fresh slot with no parent fallback.
        """
        if label is not None and type(label) is not object:
            raise TypeError("isolation labels must be object() tokens")
        child = self.extend()
        child._isolate = self._isolate.new_child({name: object() if label is None else label})
        return child

    def provide(self, name: str, value: object = None) -> Effect:
        """Publish a service in this scope until its owning registration closes."""
        return self.reflect.provide(name, value)

    def get(self, name: str) -> object:
        """Look up a service in this scope; return None when not provided."""
        return self.reflect.get(name)

    def set(self, name: str, value: object) -> bool:
        """Replace a scoped service value only from its provider's Fiber."""
        return self.reflect.set(name, value)

    def accessor(
        self, name: str, *, get: Callable[[Context], object],
        set: Callable[[Context, object], bool] | None = None,
    ) -> Effect:
        """Expose a computed property using the calling Context."""
        return self.reflect.accessor(name, get=get, set=set)

    def mixin(self, source: str, members: Iterable[str] | Mapping[str, str]) -> Effect:
        """Expose service members through this Context's accessor registry."""
        return self.reflect.mixin(source, members)

    def __getattr__(self, name: str) -> object:
        # copy.copy probes special attributes before the copy is initialized.
        reflect = self.__dict__.get("reflect")
        if not name.startswith("_") and reflect is not None:
            accessor = reflect.props.get(name)
            if isinstance(accessor, Accessor):
                return accessor.get(self)
            implementation = reflect._get_implementation(name, bound=True)
            if implementation is not None:
                return reflect.get(name, bound=True)
        raise AttributeError(f"{type(self).__name__!s} has no attribute {name!r}")

    def __setattr__(self, name: str, value: object) -> None:
        reflect = self.__dict__.get("reflect")
        if reflect is not None and name in reflect.props:
            accessor = reflect.props[name]
            if isinstance(accessor, Accessor):
                if accessor.set is None:
                    raise AttributeError(f"property {name!r} is read-only")
                if not accessor.set(self, value):
                    raise AttributeError(f"property {name!r} rejected the assignment")
            else:
                self.set(name, value)
            return
        super().__setattr__(name, value)
