"""Event-loop-owned queue with one background disk writer per session."""
import asyncio
import logging
from pathlib import Path

from pydis.plugins.events import Event
from pydis.plugins.sessions import Session
from .codec import JsonlCodec
from .file import SessionFile
from .tasks import complete


class SessionWriter:
    # Background appends coalesce briefly. Explicit flushes and shutdown wake
    # immediately; every acknowledged batch still completes its fsync.
    delay = 0.01

    def __init__(self, session: Session, path: Path, codec: JsonlCodec, *, size: int | None = None) -> None:
        self.session = session
        self.file = SessionFile(session.id, path, codec, size=size, metadata=session.metadata)
        self.seq = session.seq if size is not None else 0
        self.pending: list[Event] = [] if size is not None else list(session.events)
        self.task: asyncio.Task[Path] | None = None
        self.closing = False
        self.wake = asyncio.Event()
        self.flushing = 0

    @property
    def path(self) -> Path:
        return self.file.path

    def append(self, event: Event) -> None:
        if self.closing:
            raise RuntimeError('persistence writer is closing')
        if event.seq != self.seq + len(self.pending):
            raise ValueError('persistence event sequence is not contiguous')
        self.pending.append(event)
        self.start()

    def start(self, *, retry: bool = False) -> asyncio.Task[Path]:
        """Retain the running task; only an explicit flush retries failed writes."""
        if self.closing:
            self.wake.set()
        if self.task is None or (self.task.done() and (retry or self.task.exception() is None)):
            loop = asyncio.get_running_loop()
            self.task = loop.create_task(self.drain())
            self.task.add_done_callback(self.finished)
        return self.task

    @staticmethod
    def finished(task: asyncio.Task[Path]) -> None:
        if not task.cancelled() and (error := task.exception()) is not None:
            logging.getLogger(__name__).error('Session persistence failed; pending events retained',
                                             exc_info=error)

    async def drain(self) -> Path:
        # Only this coroutine changes the durable cursor; disk code receives a
        # fixed batch and never touches the live queue or Session.
        while self.pending or self.file.size is None:
            if not self.flushing and not self.closing:
                self.wake.clear()
                timer = asyncio.get_running_loop().call_later(self.delay, self.wake.set)
                try:
                    await self.wake.wait()
                finally:
                    timer.cancel()
            batch = tuple(self.pending)
            await asyncio.to_thread(self.file.persist, batch)
            self.seq += len(batch)
            del self.pending[:len(batch)]
        return self.path

    async def flush(self) -> Path:
        self.flushing += 1
        self.wake.set()
        try:
            return await complete(self.start(retry=True))
        finally:
            self.flushing -= 1

    async def close(self) -> None:
        self.closing = True
        await self.flush()
