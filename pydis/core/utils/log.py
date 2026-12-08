"""Append-only ordered storage for records with contiguous sequence numbers."""
from typing import Generic, Protocol, TypeVar, overload


class Sequenced(Protocol):
    @property
    def seq(self) -> int: ...


Record = TypeVar('Record', bound=Sequenced)


class Log(Generic[Record]):
    """Store immutable records by identity, with zero-based sequence numbers.

    Callers create and validate records before appending and must not mutate
    them afterward. This container protects ordering, not payload mutability;
    it does not copy records, publish notifications, or manage their lifetime.
    """

    def __init__(self) -> None:
        self._events: list[Record] = []

    @overload
    def __getitem__(self, index: int) -> Record: ...

    @overload
    def __getitem__(self, index: slice) -> tuple[Record, ...]: ...

    def __getitem__(self, index: int | slice) -> Record | tuple[Record, ...]:
        return tuple(self._events[index]) if isinstance(index, slice) else self._events[index]

    @property
    def seq(self) -> int:
        """The next sequence number, equal to the number of stored records."""
        return len(self._events)

    @property
    def events(self) -> tuple[Record, ...]:
        """Return a stable tuple snapshot retaining the original record objects."""
        return tuple(self._events)

    def append(self, event: Record) -> None:
        """Append at the next sequence; reject gaps/duplicates without changing state."""
        if type(event.seq) is not int:
            raise TypeError('record sequence must be an integer')
        if event.seq != self.seq:
            raise ValueError(f'expected sequence {self.seq}, got {event.seq}')
        self._events.append(event)
