"""A runtime owner with explicit lifecycle and resource collections."""
from __future__ import annotations

import inspect
from collections.abc import Callable, Mapping
from typing import TYPE_CHECKING

from .controller import FiberController, FiberStatus
from .config import Config, Settings
from .dependencies import Dependencies
from .effects import Effect, EffectMetadata, EffectResult, Effects
from .services import Services

if TYPE_CHECKING:
    from .context import Context
    from .registry import Runtime


class Fiber:
    """Own plugin resources; the controller sequences their activation and cleanup."""

    def __init__(self) -> None:
        self.ctx: Context | None = None
        self.uid: int | None = 0
        self.runtime: Runtime | None = None
        self.requirements: tuple[str, ...] = ()
        self.values: Mapping[str, object] | None = None
        self.settings: Settings | None = None
        # Update execution survives canceled waiters and activation retirement.
        self.updates = Effects()
        self.effects = Effects()
        self.dependencies = Dependencies(self)
        self.services = Services(self)
        self.controller = FiberController(self)
        # Lives on the parent: permanently closes this child and joins its cleanup.
        self.link: Effect | None = None

    @property
    def status(self) -> FiberStatus:
        return self.controller.status

    def active(self, *, raise_: bool = False) -> bool:
        """Return whether this Fiber accepts new effects.

        False during activation cleanup or permanent shutdown. A superseded
        initializer may still register effects until it finishes; those effects
        are included in its cleanup. This reports registration availability,
        not plugin readiness.
        Set raise_=True to raise RuntimeError when inactive instead of
        returning False. Active Fibers return True in either mode.
        """
        active = self.effects.cleanup is None and (
            self.status in (FiberStatus.PENDING, FiberStatus.INITIALIZING, FiberStatus.ACTIVE)
            or (
                self.status is FiberStatus.RETIRING
                and self.controller.initialization is not None
                and not self.controller.initialization.initialized()
            )
        )
        if not active and raise_:
            raise RuntimeError("cannot create effect on inactive context")
        return active

    def available(self) -> bool:
        """Return whether this owner can satisfy service requirements."""
        return self.status is FiberStatus.ACTIVE

    def missing(self) -> tuple[str, ...]:
        """Return required services unavailable in this Fiber's context."""
        return self.dependencies.missing()

    def pending(self) -> bool:
        """Inspect outstanding resource cleanup and controller execution."""
        return self.effects.pending() or self.updates.pending() or self.controller.pending()

    def failed(self) -> bool:
        """Inspect retained resource errors without reporting or raising them."""
        return self.effects.failed() or self.updates.failed()

    def effect(
        self, execute: Callable[[], EffectResult], label: str = "anonymous",
    ) -> Effect:
        self.active(raise_=True)
        effect = Effect(self, label)
        effect._remove = self.effects.add(effect)
        effect._initialize(execute)
        return effect

    def get_effects(self) -> list[EffectMetadata]:
        return [effect.metadata for effect in self.effects]

    def initialize(self, execute: Callable[[], object]) -> None:
        """Start plugin initialization; required providers permit reactivation."""
        self.controller.initialize(execute)

    async def ready(self) -> None:
        """Wait for a usable activation, propagating startup failure after rollback."""
        await self.controller.ready()

    def close(self, *, terminal: bool = True) -> None:
        """Request permanent shutdown, or retire this activation with terminal=False."""
        self.controller.close(terminal=terminal)

    async def aclose(self, *, terminal: bool = True) -> None:
        """Join cleanup; a retired dependency-driven plugin may reactivate."""
        await self.controller.aclose(terminal=terminal)
        if terminal:
            await self.updates.aclose()

    async def update(self, values: Mapping[str, object], *, save: bool = True) -> None:
        """Validate a complete candidate, then apply local hooks or restart.

        Updates serialize per Fiber. Invalid candidates leave running settings
        and raw input untouched. Pending plugins retain the candidate for their
        next activation. Canceling a restart waiter cannot cancel owned cleanup.
        """
        async def apply() -> None:
            async with self.updates.lock():
                if self.runtime is None or self.runtime.settings is None:
                    raise TypeError("plugin does not declare Settings")
                if self.status in (FiberStatus.CLOSING, FiberStatus.CLOSED):
                    raise RuntimeError("cannot update a closed plugin")
                if not isinstance(values, Mapping):
                    raise TypeError("plugin settings values must be a mapping")
                assert self.ctx is not None
                raw = dict(values)
                candidate = self.ctx.waterfall(
                    "internal/config", self,
                    lambda: Config(settings=self.runtime.settings, values=raw).validate(),
                )
                if inspect.isawaitable(candidate):
                    if inspect.iscoroutine(candidate):
                        candidate.close()
                    raise TypeError("settings resolution must be synchronous")
                if self.status in (FiberStatus.CLOSING, FiberStatus.CLOSED):
                    raise RuntimeError("plugin closed during validation")
                if save:
                    self.ctx.emit("internal/commit", self, raw)
                if self.status in (FiberStatus.CLOSING, FiberStatus.CLOSED):
                    raise RuntimeError("plugin closed during commit")
                self.values = raw
                previous = self.settings
                restarted = False

                async def restart() -> None:
                    nonlocal restarted
                    restarted = True
                    self.settings = candidate
                    await self.controller.restart()

                if self.available():
                    result = self.ctx.waterfall("internal/update", self, candidate, restart)
                else:
                    result = restart()
                try:
                    if inspect.isawaitable(result):
                        await result
                except BaseException:
                    if not restarted:
                        self.settings = previous
                    raise
                if not restarted and self.available():
                    self.settings = candidate

        effect = Effect(self, "plugin update")
        effect._remove = self.updates.add(effect)
        effect._initialize(apply)
        effect.close()  # Release execution ownership after apply() settles.
        await effect.ready()
