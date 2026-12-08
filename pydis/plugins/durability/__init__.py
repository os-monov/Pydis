"""Await durable session history before model and tool dispatch."""
from pydis.core import Context
from pydis.plugins.sessions import Session


class Durability:
    """Flush execution boundaries; does not snapshot or compact history.

    Sessions must already be attached to persistence through save() or load().
    Flush failures prevent dispatch; later results drain at the next boundary,
    an explicit flush, or shutdown.
    """
    requirements = ('sessions', 'persistence', 'loops', 'tools', 'llm')

    def __init__(self, ctx: Context) -> None:
        self.ctx = ctx
        ctx.on('loop/pre-step', self.flush)
        ctx.on('llm/request', self.flush)
        ctx.on('tools/execute', lambda call, session: self.flush(session))

    async def flush(self, session: Session) -> None:
        if self.ctx.sessions.get(session.id) is session:
            await self.ctx.persistence.flush(session)
