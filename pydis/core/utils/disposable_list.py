"""Identity-based registrations with live iteration and explicit removal.

DisposableList preserves object identity, independent duplicate registrations,
reverse clear order and live JavaScript Map iterator behavior. Python dicts
cannot themselves provide that mutation-during-iteration contract.
"""

from __future__ import annotations

from collections.abc import Callable, Iterator
from typing import Generic, TypeVar, cast

T = TypeVar("T")
_EMPTY = object()


class _Entry(Generic[T]):
    __slots__ = ("value", "previous", "next")

    def __init__(self) -> None:
        self.value: T | object = _EMPTY
        self.previous: _Entry[T] | None = None
        self.next: _Entry[T] | None = None


class _Values(Iterator[T]):
    def __init__(self, entry: _Entry[T]) -> None:
        self._next: _Entry[T] | None = entry

    def __next__(self) -> T:
        while self._next is not None:
            entry = self._next
            self._next = entry.next
            if entry.value is not _EMPTY:
                return cast(T, entry.value)
        # An observed end stays exhausted, even if a later push fills the tail.
        raise StopIteration


class DisposableList(Generic[T]):
    """Ordered object registrations with explicit, constant-time removal.

    ``remove(value)`` removes only the most recent registration of that exact
    object. It does not fall back to an older duplicate. ``add`` returns an
    independent disposer for its specific registration; dropping that callable
    does not dispose. ``clear`` returns values in reverse registration order.
    """

    def __init__(self) -> None:
        self._sn = 0
        self._map: dict[int, _Entry[T]] = {}
        self._latest: dict[int, int] = {}
        self._head: _Entry[T] = _Entry()
        self._tail = self._head

    def __len__(self) -> int:
        return len(self._map)

    def add(self, value: T) -> Callable[[], bool]:
        self._sn += 1
        sn = self._sn
        entry = self._tail
        entry.value = value
        tail: _Entry[T] = _Entry()
        tail.previous = entry
        entry.next = tail
        self._tail = tail
        self._map[sn] = entry
        # Source inserts in Map before WeakMap.set rejects a primitive key.
        # Preserve the partial mutation even though WeakKey typing excludes it.
        if isinstance(value, (str, bytes, int, float, complex, type(None))):
            raise TypeError("DisposableList values must have object identity")
        self._latest[id(value)] = sn

        def dispose() -> bool:
            return self._remove(sn)

        return dispose

    def _remove(self, sn: int) -> bool:
        entry = self._map.pop(sn, None)
        if entry is None:
            return False
        identity = id(entry.value)
        if self._latest.get(identity) == sn:
            del self._latest[identity]
        previous, following = entry.previous, entry.next
        assert following is not None  # Every live entry precedes the end marker.
        if previous is None:
            self._head = following
        else:
            previous.next = following
        following.previous = previous
        entry.previous = None
        entry.value = _EMPTY
        # Keep the forward link for iterators that were parked at this entry.
        # The shared end marker is filled by push, so even deleted-tail cursors
        # see later appends until they have observed StopIteration.
        return True

    def remove(self, value: T) -> bool:
        sn = self._latest.get(id(value))
        return False if sn is None else self._remove(sn)

    def clear(self) -> list[T]:
        values = [cast(T, entry.value) for entry in self._map.values()]
        for entry in self._map.values():
            entry.value = _EMPTY
            entry.previous = None
        self._map.clear()
        self._latest.clear()
        self._head = self._tail
        self._tail.previous = None
        values.reverse()
        return values

    def __iter__(self) -> Iterator[T]:
        return _Values(self._head)

    def __repr__(self) -> str:
        return f"DisposableList({list(self)!r})"
