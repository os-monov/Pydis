"""Asynchronous local session logs with owned writes and tail recovery."""
import asyncio
from collections.abc import Callable
from hashlib import sha256
from pathlib import Path
from typing import TypeVar

from pydis.plugins.events import Event
from pydis.core import Context, Service
from pydis.plugins.sessions import Session
from .codec import JsonlCodec
from .file import SessionFile
from .settings import PersistenceSettings
from .tasks import complete
from .writer import SessionWriter

Result = TypeVar('Result')


class JsonlPersistence(Service):
    """Single-writer local storage; disk work runs outside the event-loop thread."""

    provide = 'persistence'
    requirements = ('sessions',)
    Settings = PersistenceSettings

    def __init__(self, ctx: Context, settings: PersistenceSettings) -> None:
        self.directory = settings.directory
        self.codec = JsonlCodec(settings.compression)
        self.identity = object()
        self._scope = ctx._isolate.get('sessions')
        self._writers: dict[str, SessionWriter] = {}
        self._loading: set[str] = set()
        self._reads: set[asyncio.Task] = set()
        self._closing = False
        self._closed = False
        self._shutdown: asyncio.Task[None] | None = None
        super().__init__(ctx)
        ctx.effect(lambda: self.close, label='persistence.close()')
        ctx.on('session/event', self.append)
        ctx.on('session/disposed', self.remove)

    def active(self) -> None:
        self.ctx.fiber.active(raise_=True)
        if self._closing:
            raise RuntimeError('persistence is closed')
        if self.ctx._isolate.get('sessions') is not self._scope:
            raise RuntimeError('install persistence in the isolated Sessions scope')

    def path(self, id: str) -> Path:
        if not isinstance(id, str) or not id:
            raise ValueError('session id must be a nonempty string')
        suffix = '.jsonl.zst' if self.codec.compression == 'zstd' else '.jsonl'
        return self.directory / f'{sha256(id.encode("utf-8")).hexdigest()}{suffix}'

    async def save(self, session: Session) -> Path:
        """Attach before awaiting I/O so concurrent live events cannot be lost."""
        self.active()
        if self.ctx.sessions.get(session.id) is not session:
            raise ValueError('save requires a session registered in this scope')
        if session.id in self._loading:
            raise ValueError('session is being loaded')
        writer = self._writers.get(session.id)
        if writer is not None and writer.closing:
            await writer.flush()
            self.active()
            if self.ctx.sessions.get(session.id) is not session:
                raise ValueError('session was removed while its previous writer closed')
            writer = self._writers.get(session.id)
        fresh = writer is None
        if fresh:
            writer = SessionWriter(session, self.path(session.id), self.codec)
            self._writers[session.id] = writer
        elif writer.session is not session:
            raise ValueError('another session owns this persistence writer')
        try:
            return await writer.flush()
        except Exception:
            if fresh and writer.file.size is None and self._writers.get(session.id) is writer:
                del self._writers[session.id]
            raise

    def append(self, session: Session, event: Event) -> None:
        writer = self._writers.get(session.id)
        if writer is not None and writer.session is session:
            writer.append(event)

    async def flush(self, session: Session | None = None) -> None:
        """Wait for durable writes; cancellation joins in-flight I/O before propagating."""
        self.active()
        if session is not None:
            writer = self._writers.get(session.id)
            if writer is None or writer.session is not session:
                raise ValueError('save or load the session before flushing')
            await writer.flush()
            return
        await self.drain(tuple(self._writers.values()))

    async def drain(self, writers: tuple[SessionWriter, ...]) -> None:
        results = await asyncio.gather(*(writer.flush() for writer in writers), return_exceptions=True)
        errors = [error for error in results if isinstance(error, Exception)]
        if errors:
            raise ExceptionGroup('persistence flush failed', errors)

    def remove(self, session: Session) -> None:
        """Start an owned final drain; load/close join it before reusing its identity."""
        writer = self._writers.get(session.id)
        if writer is None or writer.session is not session:
            return
        writer.closing = True
        task = writer.start(retry=True)

        def release(task: asyncio.Task[Path]) -> None:
            if not task.cancelled() and task.exception() is None and self._writers.get(session.id) is writer:
                del self._writers[session.id]

        task.add_done_callback(release)

    async def close(self) -> None:
        """Reject new work and join all disk work, even if this waiter is cancelled."""
        if self._closed:
            return
        self._closing = True

        async def shutdown() -> None:
            if self._reads:
                await asyncio.gather(*(complete(task) for task in tuple(self._reads)), return_exceptions=True)
            writers = tuple(self._writers.values())
            for writer in writers:
                writer.closing = True
            await self.drain(writers)
            self._writers.clear()
            self._closed = True

        if self._shutdown is None or self._shutdown.done():
            self._shutdown = asyncio.create_task(shutdown())
        await complete(self._shutdown)

    async def io(self, execute: Callable[..., Result], *args: object) -> Result:
        """Keep read/repair threads joined by both the caller and service shutdown."""
        task = asyncio.create_task(asyncio.to_thread(execute, *args))
        self._reads.add(task)
        try:
            return await complete(task)
        finally:
            self._reads.discard(task)

    async def load(self, id: str, *, publish: bool = True) -> Session:
        """Restore a validated prefix; passive reads neither repair nor publish."""
        self.active()
        if publish and (id in self._loading or self.ctx.sessions.get(id) is not None):
            raise ValueError('session already has a live owner')
        if publish:
            self._loading.add(id)
        try:
            if publish and (writer := self._writers.get(id)) is not None:
                if not writer.closing:
                    raise ValueError('session already has a writer')
                await writer.flush()
                if self._writers.get(id) is writer:
                    del self._writers[id]
            self.active()
            file = SessionFile(id, self.path(id), self.codec)
            data, decoded = await self.io(file.read)
            self.active()
            if decoded.header.id != id:
                raise ValueError('session log header does not match the requested id')
            # Validate sequence and cross-event references before any repair.
            store = self.ctx.sessions
            session = Session(id, store, events=decoded.events, metadata=decoded.header.to_dict().get('metadata'))
            if not publish:
                return session
            size = await self.io(file.repair, data, decoded) if decoded.truncate is not None else len(data)
            self.active()
            session = store.publish(session)
            if self.ctx.sessions.get(id) is not session:
                raise RuntimeError('session closed during restoration')
            self._writers[id] = SessionWriter(session, self.path(id), self.codec, size=size)
            return session
        finally:
            if publish:
                self._loading.discard(id)
