"""Typed fallback title records with source-message references."""
from collections.abc import Mapping
from typing import Self, cast

from pydis.plugins.events.event import JsonValue

from .base import SessionEvent


class SessionTitleEvent(SessionEvent):
    __slots__ = ()
    data: Mapping[str, JsonValue]

    def __init__(self, title: str, message_seqs: tuple[int, ...], *, seq: int = 0, time: int | None = None) -> None:
        if (not isinstance(title, str) or not isinstance(message_seqs, tuple) or not message_seqs
                or any(type(value) is not int or value < 0 for value in message_seqs)):
            raise ValueError('invalid session title')
        super().__init__('session/title', {'title': title, 'messageSeqs': list(message_seqs),
                         'source': {'kind': 'fallback'}}, seq=seq, time=time)

    @classmethod
    def parse(cls, data: dict[str, object], *, seq: int = 0, time: int | None = None) -> Self:
        if (set(data) != {'title', 'messageSeqs', 'source'} or data['source'] != {'kind': 'fallback'}
                or not isinstance(data['messageSeqs'], (list, tuple))):
            raise ValueError('invalid session title')
        return cls(cast(str, data['title']), tuple(data['messageSeqs']), seq=seq, time=time)

    @property
    def title(self) -> str:
        return cast(str, self.data['title'])

    @property
    def message_seqs(self) -> tuple[int, ...]:
        return cast(tuple[int, ...], self.data['messageSeqs'])
