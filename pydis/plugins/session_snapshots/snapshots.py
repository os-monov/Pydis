"""Passive session reads with a bounded, revision-checked reconstruction cache."""
from __future__ import annotations

import asyncio
from collections import OrderedDict
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from types import MappingProxyType
from typing import Literal

from pydis.core import Context, Service
from pydis.plugins.events import Event
from pydis.plugins.events.event import JsonValue
from pydis.plugins.sessions import Session, SessionEvents


@dataclass(frozen=True, slots=True)
class SessionSnapshot:
    """An immutable cut; cache eviction and later appends never invalidate it."""
    id: str
    metadata: Mapping[str, JsonValue]
    cursor: int
    events: SessionEvents
    views: Mapping[str, JsonValue]
    source: Literal['live', 'stored']


@dataclass(frozen=True, slots=True)
class CachedSession:
    session: Session
    persistence: object
    revision: tuple[int, ...]


class ListMetadata:
    def __init__(self) -> None:
        self.blank = True
        self.last_prompt: int | None = None

    def apply(self, event: Event) -> None:
        if event.type == 'turn/start':
            self.blank = False
        if event.type == 'user/message' and event.data['message']['source']['kind'] == 'user':
            self.last_prompt = event.time

    def snapshot(self) -> dict[str, object]:
        return {'blank': self.blank, 'lastPromptAt': self.last_prompt}


class SessionSnapshots(Service):
    """Prefer live history; otherwise read without execution, writers or repair.

    Keep at most five reconstructed sessions. Returned snapshots own their
    history references independently, so no retain()/close() protocol is needed.
    """
    provide = 'session_snapshots'
    requirements = ('sessions', 'projection', 'persistence')

    def __init__(self, ctx: Context) -> None:
        self._cache: OrderedDict[str, CachedSession] = OrderedDict()
        self._lock = asyncio.Lock()
        self._closed = False
        self._scope = ctx._isolate.get('sessions')
        super().__init__(ctx)
        ctx.projection.register('session_list_metadata', lambda source: ListMetadata(), snapshot=lambda view: view.snapshot())
        ctx.effect(lambda: self.close, label='session_snapshots.close()')

    def active(self) -> None:
        self.ctx.fiber.active(raise_=True)
        if self._closed or self.ctx._isolate.get('sessions') is not self._scope:
            raise RuntimeError('snapshots is closed or requires installation in this sessions scope')

    @staticmethod
    def revision(path: Path) -> tuple[int, ...]:
        stat = path.stat()
        return (stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns, stat.st_ctime_ns)

    async def get(self, id: str, *, projections: bool = True) -> SessionSnapshot:
        self.active()
        if not isinstance(id, str) or not id:
            raise ValueError('session id must be a nonempty string')
        async with self._lock:
            while True:
                self.active()
                session = self.ctx.sessions.get(id)
                entry = None
                if session is None:
                    persistence = self.ctx.persistence
                    persistence.active()
                    path = persistence.path(id)
                    stamp = await persistence.io(self.revision, path)
                    self.active()
                    if self.ctx.sessions.get(id) is not None:
                        continue
                    entry = self._cache.get(id)
                    if entry is None or entry.persistence is not persistence.identity or entry.revision != stamp:
                        session = await persistence.load(id, publish=False)
                        self.active()
                        after = await persistence.io(self.revision, path)
                        self.active()
                        if self.ctx.sessions.get(id) is not None or after != stamp:
                            continue
                        if session.turn is not None and session.turn.open:
                            raise ValueError('unfinished session requires turn recovery before snapshot')
                        entry = CachedSession(session, persistence.identity, stamp)
                    session = entry.session
                events = session.events
                views = self.ctx.projection.snapshot(session) if projections else MappingProxyType({})
                snapshot = SessionSnapshot(session.id, session.metadata, len(events) - 1,
                                           events, views, 'live' if entry is None else 'stored')
                if entry is not None:
                    self._cache[id] = entry
                    self._cache.move_to_end(id)
                    while len(self._cache) > 5:
                        self._cache.popitem(last=False)
                return snapshot

    def close(self) -> None:
        self._closed = True
        self._cache.clear()
