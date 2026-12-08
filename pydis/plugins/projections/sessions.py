"""Session-backed projectors and per-session cursors."""
from collections.abc import Callable
from dataclasses import dataclass
import inspect
from typing import Generic, TypeVar
from weakref import WeakKeyDictionary

from pydis.plugins.events import Event
from pydis.core import Effect
from pydis.plugins.sessions import Session
from .view import ProjectionView

View = TypeVar('View', bound=ProjectionView[Event])


@dataclass
class ProjectionCursor(Generic[View]):
    """Own one session's view, position, and guarded synchronous updates.

    Cache the cursor before calling advance so factory recursion is guarded too.
    Failed construction leaves view unset; failed apply leaves offset unchanged.
    """

    factory: Callable[[str], View]
    id: str
    view: View | None = None
    offset: int = 0
    reading: bool = False

    @staticmethod
    def _sync(value: object) -> None:
        if inspect.isawaitable(value):
            if inspect.iscoroutine(value):
                value.close()
            raise TypeError('projection factory and apply must be synchronous')

    def advance(self, events: tuple[Event, ...], *, start: int = 0) -> View:
        if self.reading:
            raise RuntimeError('projection cannot reenter a read of the same session')
        self.reading = True
        try:
            if self.view is None:
                view = self.factory(self.id)
                self._sync(view)
                if not callable(getattr(view, 'apply', None)):
                    raise TypeError('projection factory must return a view with apply(event)')
                self.view = view
            for event in events[self.offset - start:]:
                result = self.view.apply(event)
                self._sync(result)
                if result is not None:
                    raise TypeError('projection apply must return None')
                self.offset += 1
            return self.view
        finally:
            self.reading = False


class SessionProjector(Generic[View]):
    """Implement Projector with weak per-session caches and an owned registration.

    Factories must create a fresh view per call. Views must not retain Sessions.
    A failed apply leaves the cursor unchanged; atomic mutation is the view's
    responsibility. Retained views are live objects, not historical snapshots.
    """

    def __init__(self, key: str, factory: Callable[[str], View], *, snapshot: Callable[[View], object] | None = None) -> None:
        self._key = key
        self._factory = factory
        self.snapshot = snapshot
        self._cursors: WeakKeyDictionary[Session, ProjectionCursor[View]] = WeakKeyDictionary()
        self._cleanup: Effect | None = None

    @property
    def key(self) -> str:
        return self._key

    def view(self, session: Session) -> View:
        cursor = self._cursors.get(session)
        if cursor is None:
            cursor = ProjectionCursor(self._factory, session.id)
            self._cursors[session] = cursor
        return cursor.advance(session.events.since(cursor.offset), start=cursor.offset)

    def unregister(self) -> None:
        if self._cleanup is not None:
            self._cleanup.close()
