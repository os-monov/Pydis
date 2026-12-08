"""Session-owned FIFO input with one consumer and explicit failure recovery."""
from __future__ import annotations

import asyncio
from collections.abc import Awaitable
from typing import TYPE_CHECKING

from pydis.plugins.loops import Loop
from .events import QueueAppendEvent, QueuePopEvent

if TYPE_CHECKING:
    from .service import MessageQueue


class SessionQueue:
    """One session's pending inputs; bound views share the same consumer.

    push() admits work synchronously on the owning event-loop thread. Only the
    consumer starts queued turns. Failures stop consumption, preserve remaining
    inputs, and propagate through idle(); clear() explicitly discards pending
    inputs and acknowledges the failure before accepting new work.
    """

    __slots__ = ('loop', '__dict__')

    def __init__(self, loop: Loop, provider: MessageQueue) -> None:
        self.loop = loop
        self.provider = provider
        # Runtime caller references are not persisted; replay binds to the resumed caller.
        self._callers: dict[str, Loop] = {}
        self._pending: dict[str, QueueAppendEvent] = {}
        self._offset = 0
        self._task: asyncio.Task[None] | None = None
        self._closed = False
        self.error: Exception | None = None

    def bind(self, loop: Loop) -> SessionQueue:
        bound = object.__new__(type(self))
        bound.__dict__ = self.__dict__
        bound.loop = loop
        return bound

    def push(self, message: str, *, max_steps: int = 10) -> None:
        """Queue a follow-up and start consumption; no model call runs inline.

        Message/settings validation is immediate. Runtime failures surface from
        idle(). Appends are durable once the session persistence writer flushes.
        """
        if self._closed or not self.loop.session.active():
            raise RuntimeError('session queue is closed')
        if self.error is not None:
            raise RuntimeError('session queue failed; clear pending work before retrying') from self.error
        self.loop.validate(message, max_steps=max_steps)
        asyncio.get_running_loop()
        event = self.loop.session.append(QueueAppendEvent(message, max_steps=max_steps))
        if not self._closed:
            self._callers[event.id] = self.loop
            self.resume()

    def resume(self) -> None:
        """Start pending/replayed entries after dependencies are ready; loading is passive."""
        if self._closed or not self.loop.session.active():
            raise RuntimeError('session queue is closed')
        if self.error is not None:
            raise RuntimeError('session queue failed; clear pending work before retrying') from self.error
        if self._task is None and self.pending():
            asyncio.get_running_loop()
            self._task = asyncio.create_task(self.run())

    def pending(self) -> tuple[QueueAppendEvent, ...]:
        """Snapshot waiting inputs in FIFO order without starting execution.

        Each immutable entry exposes id, message and max_steps. Admission and
        clearing are projected from the log; previously returned tuples stay stable.
        """
        events = self.loop.session.events
        for event in events.since(self._offset):
            if isinstance(event, QueueAppendEvent):
                self._pending[event.id] = event
            elif isinstance(event, QueuePopEvent):
                for id in event.ids:
                    self._pending.pop(id, None)
        self._offset = len(events)
        return tuple(self._pending.values())

    def empty(self) -> bool:
        """Whether no inputs are waiting; an admitted turn may still be running."""
        return self._closed or not self.pending()

    def clear(self) -> None:
        """Discard waiting inputs and acknowledge failure; do not cancel a turn."""
        if self._closed or not self.loop.session.active():
            raise RuntimeError('session queue is closed')
        ids = tuple(entry.id for entry in self.pending())
        if ids:
            self.loop.session.append(QueuePopEvent(ids, reason='cleared'))
        self._callers.clear()
        self.error = None

    async def run(self) -> None:
        """Drain FIFO inputs, respecting a turn started directly through run()."""
        try:
            while not self._closed:
                pending = self.pending()
                if not pending:
                    break
                entry = pending[0]
                loop = self._callers.get(entry.id, self.loop)
                await loop.idle()
                # Re-read after waiting: clear() may have removed/replaced the head.
                pending = self.pending()
                if not pending or pending[0].id != entry.id:
                    continue
                try:
                    await loop.run(entry.message, max_steps=entry.max_steps, queued=entry.id)
                finally:
                    if all(item.id != entry.id for item in self.pending()):
                        self._callers.pop(entry.id, None)
        except asyncio.CancelledError:
            if not self._closed:
                self.error = RuntimeError('queued turn was cancelled; pending work is paused')
        except Exception as error:
            self.error = error
        finally:
            self._task = None

    async def idle(self) -> None:
        """Wait for queued and active work; raise the retained consumer failure.

        Canceling a waiter never cancels execution. Idle is a momentary state,
        not a promise that another caller cannot subsequently submit work.
        """
        if not self._closed and self.error is None:
            self.resume()
        while True:
            task = self._task
            if task is not None:
                await asyncio.shield(asyncio.gather(task, return_exceptions=True))
            await self.loop.idle()
            if self._task is not None:
                continue
            if self.error is not None:
                raise self.error
            return

    def close(self) -> Awaitable[None]:
        """Cancel execution and release runtime callers; durable pending inputs survive."""
        self._closed = True
        self._callers.clear()
        task = self._task
        if task is not None and not task.done() and not task.cancelling():
            task.cancel()

        async def join() -> None:
            if task is not None:
                await asyncio.gather(task, return_exceptions=True)
            if self._task is task:
                self._task = None

        return join()
