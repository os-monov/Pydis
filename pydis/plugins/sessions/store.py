"""Sessions service: creation, lookup, and caller-owned registrations."""
from __future__ import annotations

from collections.abc import Awaitable, Callable, Iterable, Iterator
from itertools import count
from typing import TYPE_CHECKING

from pydis.plugins.events import Event
from pydis.core import Context, Service
from .session import Session

if TYPE_CHECKING:
    from pydis.plugins.session_snapshots import SessionSnapshots


class Sessions(Service):
    """Shared lookup with each created session owned by the calling Fiber."""

    provide = 'sessions'

    def __init__(self, ctx: Context) -> None:
        self._sessions: dict[str, Session] = {}
        self._counter = count(1)
        super().__init__(ctx)

    def _matches(self, ctx: Context) -> bool:
        return ctx._isolate.get('sessions') is self.ctx._isolate.get('sessions')

    @property
    def snapshots(self) -> SessionSnapshots:
        """Read fixed session snapshots through the optional snapshot plugin."""
        from pydis.plugins.session_snapshots import SessionSnapshots
        service = self.ctx.get('session_snapshots')
        if not isinstance(service, SessionSnapshots):
            raise RuntimeError('install SessionSnapshots to use sessions.snapshots')
        service.active()
        return service

    def create(
        self, id: str | None = None, *, provider: str | None = None, model: str | None = None, events: Iterable[Event] = (),
        metadata: dict[str, object] | None = None,
    ) -> Session:
        """Create and announce a session; failed announcement rolls it back.

        Seed events are validated and detached before publication. Their original
        sequence/time/source survive; no session/event notifications are emitted for them.
        IDs are unique among live sessions. Omitted IDs use session-N, skipping
        occupied names. Created/event/disposed callbacks are synchronous in this
        Python slice. Creation observers may read the entry but cannot append yet.
        Provider/model together record an initial selection before announcing creation.
        Omit both for log-only sessions or replay; LlmRuntime is then optional.
        """
        self.ctx.fiber.active(raise_=True)
        if (provider is None) != (model is None):
            raise ValueError('provider and model must be supplied together')
        llm = self.ctx.get('llm') if provider is not None else None
        if provider is not None and llm is None:
            raise RuntimeError('install LlmRuntime to select a session model')
        if id is None:
            while (id := f'session-{next(self._counter)}') in self._sessions:
                pass
        if not isinstance(id, str) or not id:
            raise ValueError('session id must be a nonempty string')
        if id in self._sessions:
            raise ValueError(f'session {id!r} already exists')
        session = Session(id, self, events=events, metadata=metadata)

        return self.publish(session, provider=provider, model=model)

    def publish(self, session: Session, *, provider: str | None = None, model: str | None = None) -> Session:
        """Publish an already validated, unpublished session without replaying it again."""
        self.ctx.fiber.active(raise_=True)
        if session._store is not self or session._state != 'creating':
            raise ValueError('session is not an unpublished session of this store')
        id = session.id
        if not isinstance(id, str) or not id or id in self._sessions:
            raise ValueError('session id is invalid or already registered')
        llm = self.ctx.get('llm') if provider is not None else None
        def close() -> Awaitable[None] | None:
            session.remove()
            if session._loop_cleanup is not None and session._loop_cleanup.pending():
                return session.aclose()
            return None

        def register() -> Iterator[Callable[[], Awaitable[None] | None]]:
            self._sessions[id] = session
            yield close  # Own rollback before invoking creation observers.
            try:
                if llm is not None:
                    session._state = 'active'
                    llm.select(session, provider=provider, model=model)
                    if not session.active():
                        raise RuntimeError('session closed during model selection')
                    session._state = 'creating'
                self.ctx.emit('session/created', session, filter=self._matches)
            finally:
                if session._state != 'closed':
                    session._state = 'active'
                if session._closing:
                    session.remove()

        self.ctx.effect(register, label='sessions.create()')
        return session

    def get(self, id: str) -> Session | None:
        return self._sessions.get(id)

    def list(self) -> tuple[Session, ...]:
        """Snapshot live sessions in insertion order."""
        return tuple(self._sessions.values())
