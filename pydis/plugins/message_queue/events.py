"""Replayable queue mutations; execution and caller ownership stay in SessionQueue."""
from collections.abc import Iterable, Mapping
from uuid import uuid4
from typing import Self, cast

from pydis.plugins.events.event import JsonValue

from pydis.plugins.sessions.events.base import SessionEvent


class QueueAppendEvent(SessionEvent):
    __slots__ = ()
    data: Mapping[str, JsonValue]

    def __init__(self, message: str, *, id: str | None = None, max_steps: int = 10,
                 seq: int = 0, time: int | None = None) -> None:
        id = uuid4().hex if id is None else id
        if not isinstance(id, str) or not id:
            raise ValueError('queue id must be nonempty')
        if not isinstance(message, str):
            raise TypeError('queued message must be a string')
        if type(max_steps) is not int or max_steps <= 0:
            raise ValueError('max_steps must be positive')
        super().__init__('queue/append', {'id': id, 'message': message, 'max_steps': max_steps}, seq=seq, time=time)

    @property
    def id(self) -> str:
        return cast(str, self.data['id'])

    @property
    def message(self) -> str:
        return cast(str, self.data['message'])

    @property
    def max_steps(self) -> int:
        return cast(int, self.data['max_steps'])

    @classmethod
    def parse(cls, data: dict[str, object], *, seq: int = 0, time: int | None = None) -> Self:
        if set(data) != {'id', 'message', 'max_steps'} or data['id'] is None:
            raise ValueError('saved queue entry requires id, message, and max_steps')
        return cls(cast(str, data['message']), id=cast(str, data['id']),
                   max_steps=cast(int, data['max_steps']), seq=seq, time=time)


class QueuePopEvent(SessionEvent):
    __slots__ = ()
    data: Mapping[str, JsonValue]

    def __init__(self, ids: Iterable[str], *, reason: str, turn: int | None = None,
                 seq: int = 0, time: int | None = None) -> None:
        if isinstance(ids, (str, bytes)):
            raise TypeError('queue ids must be an array')
        ids = list(ids)
        if not ids or any(not isinstance(id, str) or not id for id in ids) or len(ids) != len(set(ids)):
            raise ValueError('queue pop requires unique nonempty ids')
        if reason not in ('admitted', 'cleared'):
            raise ValueError('queue pop reason must be admitted or cleared')
        if reason == 'admitted':
            if len(ids) != 1 or type(turn) is not int or turn <= 0:
                raise ValueError('admission requires one queue id and a positive turn')
        elif turn is not None:
            raise ValueError('cleared entries cannot belong to a turn')
        data: dict[str, object] = {'ids': ids, 'reason': reason}
        if turn is not None:
            data['turn'] = turn
        super().__init__('queue/pop', data, seq=seq, time=time)

    @property
    def ids(self) -> tuple[str, ...]:
        return cast(tuple[str, ...], self.data['ids'])

    @classmethod
    def parse(cls, data: dict[str, object], *, seq: int = 0, time: int | None = None) -> Self:
        if not isinstance(data.get('ids'), (list, tuple)):
            raise TypeError('saved queue ids must be an array')
        if not {'ids', 'reason'} <= data.keys() or data.keys() - {'ids', 'reason', 'turn'}:
            raise ValueError('invalid queue pop fields')
        return cls(cast(Iterable[str], data['ids']), reason=cast(str, data['reason']),
                   turn=cast(int | None, data.get('turn')), seq=seq, time=time)
