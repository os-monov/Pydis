"""Public interface for a registered projection reader."""
from typing import Protocol, TypeVar

from pydis.plugins.events import Event
from pydis.plugins.sessions import Session
from .view import ProjectionView

View = TypeVar('View', bound=ProjectionView[Event], covariant=True)


class Projector(Protocol[View]):
    @property
    def key(self) -> str: ...

    def view(self, session: Session) -> View:
        """Advance and return this session's view; callers treat it as read-only."""
        ...

    def unregister(self) -> None:
        """Stop automatic updates; explicit reads remain available."""
        ...
