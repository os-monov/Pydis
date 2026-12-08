"""Session log append, publication, and lifetime behavior."""
from __future__ import annotations

import asyncio
from collections.abc import Iterable, Mapping
import logging
from time import time_ns
from typing import Literal, TYPE_CHECKING, TypeVar, overload

from pydis.plugins.events import Event
from pydis.plugins.events.event import JsonValue
from pydis.core.utils import Log

from .model import ModelSelection
from .history import SessionEvents
from .turns import Turn
from .events.model import ModelSelectedEvent
from .events.title import SessionTitleEvent
from .events import (SessionEvent, SessionEventType, MessageEvent, AssistantMessageEvent,
                     AssistantAttemptEvent, ToolCallEvent, ToolResultEvent)

if TYPE_CHECKING:
    from .store import Sessions
    from pydis.core import Effect
    from pydis.plugins.loops import Loop, TurnResult
    from pydis.plugins.message_queue import SessionQueue

_logger = logging.getLogger(__name__)
EventT = TypeVar('EventT', bound=SessionEvent)


class Session:
    """One store-owned event log; obtain instances through Sessions.create()."""

    def __init__(self, id: str, store: Sessions, *, events: Iterable[Event] = (), metadata: dict[str, object] | None = None) -> None:
        self._id = id
        metadata = {} if metadata is None else metadata
        if type(metadata) is not dict or 'id' in metadata:
            raise ValueError('session metadata must be an object without an id override')
        frozen = Event.snapshot(metadata)
        assert isinstance(frozen, Mapping)
        self._metadata = frozen
        self._model: ModelSelection | None = None
        self._turn: Turn | None = None
        self._store = store
        self._log: Log[SessionEvent] = Log()
        self._messages: set[str] = set()
        self._generations: set[str] = set()
        self._assistants: dict[int, AssistantMessageEvent] = {}
        self._calls: dict[int, ToolCallEvent] = {}
        self._results: set[int] = set()
        self._requests: set[tuple[int, str]] = set()
        self._queue_pending: dict[str, SessionEvent] = {}
        self._queue_ids: set[str] = set()
        self._state: Literal['creating', 'active', 'appending', 'closed'] = 'creating'
        # Owner closure during publication is deferred until that dispatch ends.
        self._closing = False
        self._disposed = asyncio.Event()
        self._loop: Loop | None = None
        self._queue: SessionQueue | None = None
        self._loop_cleanup: Effect | None = None
        # Validate the entire seed before the store publishes this session.
        for event in events:
            if not isinstance(event, Event):
                raise TypeError('session seed must contain Event objects')
            restored = event if self.trusted(event) else SessionEvent.from_dict(event.to_dict())
            self.validate(restored)
            self._log.append(restored)
            self.index(restored)

    @property
    def loop(self) -> Loop:
        """Get this session's execution capability; requires the optional Loops plugin."""
        provider = self._store.ctx.get('loops')
        if provider is None:
            raise RuntimeError('install Loops to use session.loop')
        return provider.get(self)

    async def run(
        self, message: str, *, max_steps: int = 10,
    ) -> TurnResult:
        """Run a turn through this session's loop; requires the Loops plugin."""
        return await self.loop.run(message, max_steps=max_steps)

    @property
    def model(self) -> ModelSelection | None:
        """Latest committed model selection; restored by replaying the log."""
        return self._model

    @property
    def queue(self) -> SessionQueue:
        """Access the optional MessageQueue plugin; Sessions does not require it."""
        provider = self._store.ctx.get('message_queue')
        if provider is None:
            raise RuntimeError('install MessageQueue to use session.queue')
        return provider.get(self)

    async def idle(self) -> None:
        """Wait for queued inputs and the active turn, including their cleanup."""
        provider = self._store.ctx.get('message_queue')
        if provider is not None:
            await provider.get(self).idle()
        elif self._loop is not None:
            await self._loop.idle()

    @property
    def title(self) -> str | None:
        """Latest recorded title, independent of the optional title generator."""
        event = self.events.latest(type='session/title')
        return event.title if event is not None else None

    @property
    def metadata(self) -> Mapping[str, JsonValue]:
        """Immutable creation metadata, preserved in the persisted session header."""
        return self._metadata

    @property
    def id(self) -> str:
        return self._id

    @property
    def seq(self) -> int:
        """The next event's sequence number; committed events begin at zero."""
        return self._log.seq

    @property
    def events(self) -> SessionEvents:
        return SessionEvents(self._log)

    @property
    def turn(self) -> Turn | None:
        """Latest recorded turn, or None before the first turn starts."""
        return self._turn

    def active(self) -> bool:
        """Whether this session currently accepts appends outside publication."""
        return self._state == 'active' and not self._closing

    @overload
    def append(self, type: EventT, data: None = None) -> EventT: ...

    @overload
    def append(self, type: SessionEventType, data: object) -> SessionEvent: ...

    def append(self, type: SessionEventType | SessionEvent, data: object = None) -> SessionEvent:
        """Commit a detached immutable payload, then notify synchronous observers.

        Validate message identities, stream records and tool links before commit.
        Pass a typed event, or an event name and serialized payload. The session
        assigns sequence/time and fills a missing source with its ID. Existing
        sources survive copying; loading preserves the original envelope instead.
        Dispatch validation rejects before commit; observer failures after commit
        are logged without skipping later observers. Reentrant append is rejected.
        """
        if self._state != 'active':
            raise RuntimeError('session must be active and outside publication to append')
        if isinstance(type, SessionEvent):
            if data is not None:
                raise TypeError('typed events already contain their payload')
            source = type.source if type.source is not None else self.id
            if self.trusted(type):
                event = type.update(seq=self.seq, time=time_ns() // 1_000_000, source=source)
            else:
                event = SessionEvent.create(type.type, self.seq, type.to_dict()['data'],
                                            source=source)
        else:
            event = SessionEvent.create(type, self.seq, data, source=self.id)
        self.validate(event)
        self._state = 'appending'
        try:
            args = [self, event]
            hooks = self._store.ctx.events._select('emit', 'session/event', args, self._store._matches)
            self._log.append(event)
            self.index(event)
            for hook in hooks:
                try:
                    hook.invoke(*args, sync=True)
                except Exception:
                    _logger.exception('Session event observer failed')
            return event
        finally:
            self._state = 'active'
            if self._closing:
                self.remove()

    @staticmethod
    def trusted(event: Event) -> bool:
        """Only exact validating constructors can cross the in-process fast path."""
        from pydis.plugins.llm.events import RequestConfigEvent
        from pydis.plugins.message_queue.events import QueueAppendEvent, QueuePopEvent
        return type(event) in (RequestConfigEvent, QueueAppendEvent, QueuePopEvent, MessageEvent,
                               AssistantMessageEvent, AssistantAttemptEvent, ToolCallEvent,
                               ToolResultEvent, ModelSelectedEvent, SessionTitleEvent) or (
            type(event) is SessionEvent and event.type in ('turn/start', 'turn/end', 'step/start', 'step/end'))

    def validate(self, event: SessionEvent) -> None:
        """Check identities and references against this session before committing."""
        if isinstance(event, SessionTitleEvent):
            for seq in event.message_seqs:
                if seq >= self.seq or self._log[seq].type != 'user/message':
                    raise ValueError('title requires an existing user message')
        if event.type == 'queue/append' and (event.data['id'] in self._queue_ids or event.data['id'] in self._messages):
            raise ValueError('queue id is already recorded')
        if event.type == 'queue/pop':
            if any(id not in self._queue_pending for id in event.data['ids']):
                raise ValueError('queue pop requires pending entries')
            if event.data['reason'] == 'admitted' and (
                    self.turn is None or not self.turn.open or event.data['turn'] != self.turn.number
                    or event.data['ids'][0] != next(iter(self._queue_pending))):
                raise ValueError('queue admission must consume the first entry in the active turn')
        if isinstance(event, ModelSelectedEvent) and self._loop is not None and self._loop.active():
            raise RuntimeError('cannot change model during an active turn')
        if isinstance(event, (AssistantMessageEvent, AssistantAttemptEvent)):
            if event.generation_id in self._generations:
                raise ValueError('generation is already settled')
        if isinstance(event, MessageEvent) and event.id in self._messages:
            raise ValueError('message id is already recorded')
        if isinstance(event, ToolCallEvent) and event.assistant_seq is not None:
            assistant = self._assistants.get(event.assistant_seq)
            if (assistant is None or event.call not in assistant.items
                    or (event.turn, event.step) != (assistant.turn, assistant.step)):
                raise ValueError('tool call must reference its exact assistant request')
            if (event.assistant_seq, event.call.call_id) in self._requests:
                raise ValueError('tool request is already recorded')
        elif isinstance(event, ToolResultEvent):
            call = self._calls.get(event.call_seq)
            if call is None or event.call_seq in self._results:
                raise ValueError('tool result requires an unanswered call event')
            if (event.attribution['call_id'] != call.call.call_id
                    or (event.turn, event.step) != (call.turn, call.step)):
                raise ValueError('tool result does not match its call')

    def index(self, event: SessionEvent) -> None:
        """Index only committed events; validation failures cannot reserve identities."""
        if event.type == 'queue/append':
            self._queue_pending[event.data['id']] = event
            self._queue_ids.add(event.data['id'])
        elif event.type == 'queue/pop':
            for id in event.data['ids']:
                del self._queue_pending[id]
        if event.type == 'turn/start':
            self._turn = Turn(self.turn.number + 1 if self.turn else 1, open=True)
        elif event.type == 'turn/end' and self.turn is not None:
            self._turn = Turn(self.turn.number, open=False)
        if isinstance(event, ModelSelectedEvent):
            self._model = event.selection
        if isinstance(event, MessageEvent):
            self._messages.add(event.id)
        if isinstance(event, (AssistantMessageEvent, AssistantAttemptEvent)):
            self._generations.add(event.generation_id)
        if isinstance(event, AssistantMessageEvent):
            self._assistants[event.seq] = event
        elif isinstance(event, ToolCallEvent):
            self._calls[event.seq] = event
            if event.assistant_seq is not None:
                self._requests.add((event.assistant_seq, event.call.call_id))
        elif isinstance(event, ToolResultEvent):
            self._results.add(event.call_seq)

    def remove(self) -> None:
        """Close and remove this session, deferring until publication finishes."""
        if self._state in ('creating', 'appending'):
            self._closing = True
            return
        if self._state == 'closed':
            return
        self._state = 'closed'
        if self._loop_cleanup is not None:
            self._loop_cleanup.close()
        if self._store._sessions.get(self.id) is self:
            del self._store._sessions[self.id]
        try:
            self._store.ctx.events.observe('session/disposed', self, filter=self._store._matches)
        except Exception:
            _logger.exception('Session disposal dispatch failed')
        finally:
            self._disposed.set()

    async def aclose(self) -> None:
        """Remove the session and join its loop's cleanup, if installed."""
        self.remove()
        await self._disposed.wait()
        cleanup = self._loop_cleanup
        if cleanup is not None:
            await cleanup.closed()
