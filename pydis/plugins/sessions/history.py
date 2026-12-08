"""Read-only snapshots of session history with typed event queries."""
from __future__ import annotations

from collections.abc import Iterator, Sequence
from typing import TYPE_CHECKING, Literal, overload

from pydis.core.utils import Log
from .events import (SessionEvent, MessageEvent, AssistantMessageEvent,
                     AssistantAttemptEvent, ToolCallEvent, ToolResultEvent)
from .events.model import ModelSelectedEvent
from .events.title import SessionTitleEvent

if TYPE_CHECKING:
    from pydis.plugins.llm.events import RequestConfigEvent
    from pydis.plugins.message_queue.events import QueueAppendEvent, QueuePopEvent


class SessionEvents(Sequence[SessionEvent]):
    """A stable prefix of an append-only log; writes go through Session.append()."""

    __slots__ = ('_log', '_length')

    def __init__(self, log: Log[SessionEvent]) -> None:
        self._log = log
        self._length = log.seq

    def __len__(self) -> int:
        return self._length

    @overload
    def __getitem__(self, index: int) -> SessionEvent: ...

    @overload
    def __getitem__(self, index: slice) -> tuple[SessionEvent, ...]: ...

    def __getitem__(self, index: int | slice) -> SessionEvent | tuple[SessionEvent, ...]:
        if isinstance(index, slice):
            return tuple(self._log[i] for i in range(*index.indices(self._length)))
        if index < 0:
            index += self._length
        if not 0 <= index < self._length:
            raise IndexError('session event index out of range')
        return self._log[index]

    def __iter__(self) -> Iterator[SessionEvent]:
        return (self._log[i] for i in range(self._length))

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, (SessionEvents, tuple)):
            return NotImplemented
        return len(self) == len(other) and all(a == b for a, b in zip(self, other))

    def since(self, offset: int) -> tuple[SessionEvent, ...]:
        """Return records from a zero-based sequence offset in this snapshot."""
        if type(offset) is not int or not 0 <= offset <= self._length:
            raise ValueError('event offset must be between zero and the history length')
        return self._log[offset:self._length]

    @overload
    def latest(self, *, type: Literal['system/message', 'user/message']) -> MessageEvent | None: ...

    @overload
    def latest(self, *, type: Literal['assistant/message']) -> AssistantMessageEvent | None: ...

    @overload
    def latest(self, *, type: Literal['assistant/attempt']) -> AssistantAttemptEvent | None: ...

    @overload
    def latest(self, *, type: Literal['tool/call']) -> ToolCallEvent | None: ...

    @overload
    def latest(self, *, type: Literal['tool/result']) -> ToolResultEvent | None: ...

    @overload
    def latest(self, *, type: Literal['model/selected']) -> ModelSelectedEvent | None: ...

    @overload
    def latest(self, *, type: Literal['request/config']) -> RequestConfigEvent | None: ...

    @overload
    def latest(self, *, type: Literal['queue/append']) -> QueueAppendEvent | None: ...

    @overload
    def latest(self, *, type: Literal['queue/pop']) -> QueuePopEvent | None: ...

    @overload
    def latest(self, *, type: Literal['session/title']) -> SessionTitleEvent | None: ...

    @overload
    def latest(self, *, type: str) -> SessionEvent | None: ...

    def latest(self, *, type: str) -> SessionEvent | None:
        """Find the latest matching event in O(n), or None when absent."""
        # TODO: O(1) lookup using an index, at the cost of additional memory.
        # Any index must respect this snapshot's upper sequence boundary.
        return next((event for event in reversed(self) if event.type == type), None)
