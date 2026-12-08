"""Install and own session loops without centralizing their active tasks."""
from collections.abc import Awaitable

from pydis.core import Context, Service
from pydis.core.effects import Effects
from pydis.plugins.sessions import Session
from .loop import Loop


class Loops(Service):
    """Supply one Loop per session, lazily, including for restored histories."""

    provide = 'loops'
    requirements = ('sessions', 'projection', 'llm', 'tools', 'system_prompt')

    def __init__(self, ctx: Context) -> None:
        self._effects = Effects()
        self._closed = False
        super().__init__(ctx)
        ctx.effect(lambda: self.close, label='loops.close()')

    def get(self, session: Session) -> Loop:
        """Return a caller-bound view of the session's single execution object."""
        self.ctx.fiber.active(raise_=True)
        if self._closed:
            raise RuntimeError('loops service is closed')
        if not isinstance(session, Session) or self.ctx.sessions.get(session.id) is not session:
            raise ValueError('loop requires a live session in the caller context')
        if session._closing:
            raise RuntimeError('session is closing')
        if session._loop is None:
            loop = Loop(self.ctx, session, self)
            session._loop = loop

            def remove() -> Awaitable[None]:
                pending = loop.close()

                async def join() -> None:
                    try:
                        await pending
                    finally:
                        discard()
                        if session._loop is loop:
                            session._loop = None
                            session._loop_cleanup = None

                return join()

            # The session creator owns the attachment, not whichever caller
            # first asks for the loop. Each run also belongs to its own caller.
            cleanup = session._store.ctx.effect(lambda: remove, label=f'loops.get({session.id!r})')
            session._loop_cleanup = cleanup
            discard = self._effects.add(cleanup)
        loop = session._loop
        if loop.provider._effects is not self._effects:
            raise RuntimeError('session already has a loop from another provider')
        return loop if loop.ctx is self.ctx else loop.bind(self.ctx)

    def close(self) -> Awaitable[None]:
        """Close every attached loop and join its active turn."""
        self._closed = True
        self._effects.close()
        return self._effects.aclose()
