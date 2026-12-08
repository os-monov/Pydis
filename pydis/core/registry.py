"""Plugin normalization, shared runtime identity, and Fiber ownership."""
from __future__ import annotations

from collections.abc import Awaitable, Callable, Iterator, Mapping, Sequence
from copy import copy
from dataclasses import dataclass, field
import inspect
from itertools import count
from typing import TYPE_CHECKING

from pydis.core.utils import DisposableList
from .fiber import Fiber, FiberStatus
from .config import Config, Settings

if TYPE_CHECKING:
    from .context import Context


@dataclass
class Runtime:
    callback: Callable[..., object]
    settings: type[Settings] | None = None
    fibers: DisposableList[Fiber] = field(default_factory=DisposableList)

    @property
    def name(self) -> str:
        return getattr(self.callback, "__name__", type(self.callback).__name__)


class RegistryService:
    """Share runtime records while binding registration to the caller."""

    def __init__(self, ctx: Context) -> None:
        self.ctx = ctx
        self._counter = count(1)
        self._entries: DisposableList[Runtime] = DisposableList()
        self._runtimes: dict[int | tuple[int, int], Runtime] = {}

    def bind(self, ctx: Context) -> RegistryService:
        bound = copy(self)
        bound.ctx = ctx
        return bound

    def resolve(self, plugin: object) -> Callable[..., object] | None:
        """Normalize classes, callables, or objects exposing apply()."""
        if callable(plugin):
            return plugin
        try:
            callback = getattr(plugin, "apply", None)
        except Exception:
            return None
        return callback if callable(callback) else None

    @staticmethod
    def _key(callback: Callable[..., object]) -> int | tuple[int, int]:
        # Accessing a Python method creates a fresh wrapper each time. Retain
        # receiver + function identity, not the transient wrapper's identity.
        if inspect.ismethod(callback):
            return id(callback.__self__), id(callback.__func__)
        return id(callback)

    def get(self, plugin: object) -> Runtime | None:
        callback = self.resolve(plugin)
        return None if callback is None else self._runtimes.get(self._key(callback))

    def has(self, plugin: object) -> bool:
        return self.get(plugin) is not None

    def delete(self, plugin: object) -> Runtime | None:
        """Remove a runtime and request every registration's permanent close.

        Cleanup stays parent-owned. Retain Fibers and await their aclose() when
        removal must be joined. Reentrant registration creates a new runtime.
        """
        callback = self.resolve(plugin)
        if callback is None:
            return None
        runtime = self._runtimes.pop(self._key(callback), None)
        if runtime is not None:
            self._entries.remove(runtime)
            for fiber in runtime.fibers:
                fiber.close()
        return runtime

    def keys(self) -> Iterator[Callable[..., object]]:
        """Iterate live callbacks, including appends before iterator exhaustion."""
        return (runtime.callback for runtime in self._entries)

    def values(self) -> Iterator[Runtime]:
        return iter(self._entries)

    def items(self) -> Iterator[tuple[Callable[..., object], Runtime]]:
        return ((runtime.callback, runtime) for runtime in self._entries)

    def __len__(self) -> int:
        return self.size

    def __iter__(self) -> Iterator[Callable[..., object]]:
        return self.keys()

    def __contains__(self, plugin: object) -> bool:
        return self.has(plugin)

    @property
    def counter(self) -> int:
        """Allocate a root-wide Fiber uid; bound registry views share the counter."""
        return next(self._counter)

    @property
    def size(self) -> int:
        return len(self._runtimes)

    def _refresh(self) -> None:
        """Propagate provider invalidation through every registered dependency chain."""
        while True:
            changed = False
            for runtime in tuple(self._runtimes.values()):
                for fiber in runtime.fibers:
                    changed = fiber.controller.invalidate(notify=False) or changed
            if not changed:
                return

    def plugin(
        self, plugin: object, values: Mapping[str, object] | None = None,
    ) -> Fiber:
        """Load a class, callable, or apply() object with an owned Context/Fiber.

        Classes declaring required dependency names wait for scoped providers before
        construction. Other constructors run synchronously. Optional initialize()
        uses Fiber.initialize(); observe activation with await fiber.ready().
        Constructor failures propagate after requesting
        rollback; asynchronous cleanup remains owned by the parent's Effect.
        A class-level Settings type validates values before registration.
        Without Settings, values must be omitted and only Context is passed.
        Dependency loss unloads activation effects while retaining registration.
        Restored providers construct a fresh instance. No implicit close hook is called.
        """
        callback = self.resolve(plugin)
        if callback is None:
            raise TypeError("plugin must be a class, callable, or object with apply()")
        key = self._key(callback)
        self.ctx.fiber.active(raise_=True)
        requirements = getattr(plugin, "requirements", ())
        if isinstance(requirements, (str, bytes)) or not isinstance(requirements, Sequence):
            raise TypeError("plugin requirements must be a sequence of service names")
        if any(not isinstance(name, str) or not name for name in requirements):
            raise TypeError("plugin requirements must contain nonempty service names")
        requirements = tuple(dict.fromkeys(requirements))
        runtime = self.get(plugin)
        schema = runtime.settings if runtime is not None else getattr(plugin, "Settings", None)
        if values is not None and not isinstance(values, Mapping):
            raise TypeError("plugin settings values must be a mapping")
        if schema is None:
            if values is not None:
                raise TypeError("plugin does not declare Settings")
            settings = None
        else:
            if not isinstance(schema, type) or not callable(getattr(schema, "from_mapping", None)):
                raise TypeError("plugin Settings must be a class with from_mapping()")
            settings = Config(settings=schema, values={} if values is None else values).validate()
        # Validation is user code and may have closed the parent.
        self.ctx.fiber.active(raise_=True)
        if runtime is None:
            runtime = Runtime(callback, schema)
            self._runtimes[key] = runtime
            self._entries.add(runtime)
        fiber = Fiber()
        fiber.uid = self.counter
        fiber.controller.status = FiberStatus.PENDING
        fiber.ctx = self.ctx.extend(fiber=fiber)
        fiber.runtime = runtime
        fiber.requirements = requirements
        fiber.values = None if values is None else dict(values)
        fiber.settings = settings
        remove = runtime.fibers.add(fiber)

        def unregister() -> None:
            remove()
            if not len(runtime.fibers) and self._runtimes.get(key) is runtime:
                self._runtimes.pop(key, None)
                self._entries.remove(runtime)

        def dispose() -> Awaitable[None] | None:
            registered = fiber.link is not None
            fiber.uid = None
            unregister()
            fiber.close()
            if registered:
                self.ctx.events.observe("internal/plugin", fiber)
            if fiber.pending() or fiber.failed():
                return fiber.aclose()
            return None

        def construct() -> Callable[[], object] | None:
            instance = runtime.callback(fiber.ctx) if schema is None else runtime.callback(fiber.ctx, fiber.settings)
            initializer = getattr(instance, "initialize", None)
            if initializer is not None and not callable(initializer):
                raise TypeError("plugin initialize must be callable")
            return initializer

        def activate() -> object:
            if not inspect.isclass(runtime.callback):
                return runtime.callback(fiber.ctx) if schema is None else runtime.callback(fiber.ctx, fiber.settings)
            initializer = construct()
            return initializer() if initializer is not None and fiber.active() else None

        fiber.controller.execute = activate
        # Publish parent ownership before observers or constructors can reenter.
        fiber.link = self.ctx.effect(lambda: dispose, label=f"ctx.plugin({runtime.name})")
        try:
            self.ctx.emit("internal/plugin", fiber)
            if fiber.active() and self.ctx.fiber.active():
                if requirements or not inspect.isclass(runtime.callback):
                    fiber.initialize(activate)
                else:
                    initializer = construct()
                    if initializer is not None and fiber.active():
                        fiber.initialize(initializer)
                    elif fiber.active():
                        fiber.controller.status = FiberStatus.ACTIVE
        except BaseException as error:
            # Retain publication/construction failure on the parent-owned link.
            fiber.link.error = error
            fiber.close()
            raise
        if not fiber.active():
            fiber.link.close()
        fiber.ctx.reflect.notify()
        return fiber
