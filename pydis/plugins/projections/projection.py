"""Caller-owned projection registrations driven by session notifications."""
from collections.abc import Callable, Iterator, Mapping
from typing import cast

from pydis.plugins.events import Event
from pydis.plugins.events.event import JsonValue
from pydis.core import Context, Effect, Service
from pydis.plugins.sessions import Session
from .conversation import ConversationView
from .projector import Projector
from .sessions import ProjectionCursor, SessionProjector, View
from .view import ProjectionView


class Projection(Service):
    """Named synchronous folds with a built-in conversation projection."""

    provide = 'projection'
    requirements = ('sessions',)

    def __init__(self, ctx: Context) -> None:
        self._projectors: dict[str, SessionProjector[ProjectionView[Event]]] = {}
        super().__init__(ctx)
        ctx.effect(lambda: self.close, label='projection.close()')
        self.register('conversation', lambda source: ConversationView())

    def register(self, key: str, factory: Callable[[str], View], *, snapshot: Callable[[View], object] | None = None) -> Projector[View]:
        """Register under the caller's Fiber; factory receives each session's ID.

        Removing a registration stops eager updates, but retained projectors can
        still read. A new registration of the same key starts with fresh state.
        """
        self.ctx.fiber.active(raise_=True)
        if not isinstance(key, str) or not key:
            raise ValueError('projection key must be a nonempty string')
        if key in self._projectors:
            raise ValueError(f'projection {key!r} is already registered')
        if not callable(factory):
            raise TypeError('projection factory must be callable')
        if snapshot is not None and not callable(snapshot):
            raise TypeError('projection snapshot exporter must be callable')
        projector = SessionProjector(key, factory, snapshot=snapshot)
        hook: Effect | None = None

        def remove() -> None:
            if self._projectors.get(key) is projector:
                del self._projectors[key]
            if hook is not None:
                hook.close()

        def update(session: Session, event: Event) -> None:
            # Event dispatch snapshots listeners. Skip registrations closed since selection.
            if self._projectors.get(key) is projector:
                projector.view(session)

        def register() -> Iterator[Callable[[], None]]:
            nonlocal hook
            self._projectors[key] = cast(SessionProjector[ProjectionView[Event]], projector)
            yield remove  # Own rollback before replay or listener interception can fail.
            hook = self.ctx.on('session/event', update)
            for session in self.ctx.sessions.list():
                projector.view(session)

        projector._cleanup = self.ctx.effect(register, label=f'projection.register({key!r})')
        return projector

    def view(self, session: Session, key: str = 'conversation') -> ProjectionView[Event]:
        """Read a registered projection; missing or released keys raise KeyError."""
        return self._projectors[key].view(session)

    def snapshot(self, session: Session) -> Mapping[str, JsonValue]:
        """Freeze explicitly exported views at one event boundary.

        Exporters are synchronous and must not append to the session. Views with
        no exporter still advance but are only accessible through view().
        """
        seq = session.seq
        values = {}
        for key, projector in tuple(self._projectors.items()):
            view = projector.view(session)
            if projector.snapshot is not None:
                value = projector.snapshot(view)
                # Reject and close accidental async exporters before serialization.
                ProjectionCursor._sync(value)
                values[key] = value
        frozen = Event.snapshot(values)
        if session.seq != seq:
            raise RuntimeError('session changed during projection snapshot')
        assert isinstance(frozen, Mapping)
        return frozen

    def close(self) -> None:
        """Release all registrations when the provider closes, including caller-owned ones."""
        for projector in tuple(self._projectors.values()):
            projector.unregister()
