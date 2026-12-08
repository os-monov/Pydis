"""Optional queue capability built on Sessions and Loops."""
from collections.abc import Awaitable

from pydis.core import Context, Service
from pydis.core.effects import Effects
from pydis.plugins.sessions import Session
from .queue import SessionQueue


class MessageQueue(Service):
    """Attach a shared FIFO queue to each session, lazily, with scoped callers."""

    provide = 'message_queue'
    requirements = ('sessions', 'loops')

    def __init__(self, ctx: Context) -> None:
        self._effects = Effects()
        self._closed = False
        super().__init__(ctx)
        ctx.effect(lambda: self.close, label='message_queue.close()')

    def get(self, session: Session) -> SessionQueue:
        self.ctx.fiber.active(raise_=True)
        if self._closed:
            raise RuntimeError('message queue service is closed')
        loop = self.ctx.loops.get(session)
        queue = session._queue
        if queue is None:
            queue = SessionQueue(loop, self)
            session._queue = queue

            def close() -> Awaitable[None]:
                pending = queue.close()

                async def join() -> None:
                    try:
                        await pending
                    finally:
                        if session._queue is queue:
                            session._queue = None
                        discard_provider()
                        discard_loop()

                return join()

            cleanup = session._store.ctx.effect(lambda: close, label=f'message_queue.get({session.id!r})')
            discard_provider = self._effects.add(cleanup)
            discard_loop = loop._effects.add(cleanup)
        if queue.provider._effects is not self._effects:
            raise RuntimeError('session already has a queue from another provider')
        return queue if queue.loop.ctx is self.ctx else queue.bind(loop)

    def close(self) -> Awaitable[None]:
        """Unload queues without permanently closing their sessions or loops."""
        self._closed = True
        self._effects.close()
        return self._effects.aclose()
