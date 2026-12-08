"""Generic recorded events, detached JSON snapshots, and envelope serialization."""
from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from pydis.codec import Payload
from time import time_ns
from types import MappingProxyType
from typing import Self, TypeAlias, cast

JsonValue: TypeAlias = None | bool | int | float | str | tuple['JsonValue', ...] | Mapping[str, 'JsonValue']


@dataclass(frozen=True, slots=True)
class Event:
    type: str
    seq: int
    time: int
    data: JsonValue
    source: str | None = field(default=None, kw_only=True)

    def update(self, *, seq: int, time: int, source: str | None = None) -> Self:
        """Return the same concrete event type with new envelope metadata.

        The original is unchanged. Immutable payloads and parsed values are
        shared; no event is committed or published by this operation. A missing
        source preserves the existing source; a supplied string replaces it.
        """
        if time is None:
            raise TypeError('event time must be an integer')
        envelope = Event.create(self.type, seq, None, time=time,
                                source=self.source if source is None else source)
        result = object.__new__(type(self))
        # Copy the concrete object's storage, including subclass-owned caches.
        for cls in type(self).__mro__:
            slots = cls.__dict__.get('__slots__', ())
            for name in (slots,) if isinstance(slots, str) else slots:
                if name not in ('__dict__', '__weakref__') and hasattr(self, name):
                    object.__setattr__(result, name, getattr(self, name))
        if hasattr(self, '__dict__'):
            result.__dict__.update(self.__dict__)
        object.__setattr__(result, 'seq', envelope.seq)
        object.__setattr__(result, 'time', envelope.time)
        object.__setattr__(result, 'source', envelope.source)
        return result

    @staticmethod
    def snapshot(value: object) -> JsonValue:
        """Freeze plain JSON values using the required Rust event codec."""
        return Payload.freeze(value)

    @classmethod
    def create(
        cls, type: str, seq: int, data: object, *, time: int | None = None, source: str | None = None,
    ) -> Self:
        """Validate envelope metadata and freeze JSON data; event names are unrestricted."""
        timestamp = time_ns() // 1_000_000 if time is None else time
        for name, value in (('seq', seq), ('time', timestamp)):
            if not isinstance(value, int) or isinstance(value, bool):
                raise TypeError(f'event {name} must be an integer')
            if abs(value) > 2**53 - 1 or (name == 'seq' and value < 0):
                raise ValueError(f'event {name} is out of range')
        if not isinstance(type, str):
            raise TypeError('event type must be a string')
        if source is not None and (not isinstance(source, str) or not source):
            raise ValueError('event source must be a nonempty string or None')
        return cls(type, seq, timestamp, cls.snapshot(data), source=source)

    def to_dict(self) -> dict[str, object]:
        """Return a detached JSON-compatible envelope, preserving seq and time."""
        def plain(value: JsonValue) -> object:
            kind = type(value)
            if kind in (str, int, float, bool) or value is None:
                return value
            if kind is tuple or kind is list:
                return [plain(item) for item in cast(tuple[JsonValue, ...], value)]
            if kind is MappingProxyType or isinstance(value, Mapping):
                return {key: plain(item) for key, item in cast(Mapping[str, JsonValue], value).items()}
            return value

        return {'type': self.type, 'seq': self.seq, 'time': self.time, 'data': plain(self.data),
                **({'source': self.source} if self.source is not None else {})}

    @classmethod
    def from_dict(cls, record: Mapping[str, object]) -> Self:
        """Validate a complete saved envelope; never invent missing metadata."""
        if not isinstance(record, Mapping):
            raise TypeError('saved event must be a mapping')
        if not {'type', 'seq', 'time', 'data'} <= set(record) or set(record) - {'type', 'seq', 'time', 'data', 'source'}:
            raise ValueError('saved event requires type, seq, time, data, and optional source')
        if record['time'] is None:
            raise TypeError('saved event time must be an integer')
        return cls.create(
            cast(str, record['type']), cast(int, record['seq']), record['data'],
            time=cast(int, record['time']), source=cast(str | None, record.get('source')),
        )
