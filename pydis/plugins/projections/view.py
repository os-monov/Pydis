"""The event-consuming interface for a derived view."""
from typing import Protocol, TypeVar

Event = TypeVar('Event', contravariant=True)


class ProjectionView(Protocol[Event]):
    """A per-session view; callers read it, only the projector updates it.

    Implementations must validate before mutation: a failed apply must leave
    the view unchanged so the event can be retried. Do not append events,
    mutate registrations, or perform async work from apply.
    """

    def apply(self, event: Event) -> None: ...
