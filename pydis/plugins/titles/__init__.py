"""Generate a deterministic fallback title from the first human message."""
from pydis.core import Context
from pydis.plugins.sessions import MessageEvent, Session
from pydis.plugins.sessions.events.title import SessionTitleEvent


class SessionTitle:
    requirements = ('sessions', 'loops')

    def __init__(self, ctx: Context) -> None:
        self.ctx = ctx
        # Context preparation precedes the request durability barrier regardless
        # of plugin registration order.
        ctx.on('loop/context', self.update)

    def update(self, session: Session) -> None:
        if self.ctx.sessions.get(session.id) is not session or session.title is not None:
            return
        message = next((event for event in session.events if isinstance(event, MessageEvent)
                        and event.attribution['kind'] == 'user'), None)
        if message is None:
            return
        title = ' '.join(message.items[0].content.split()[:5])
        title = title.encode('utf-8')[:40].decode('utf-8', errors='ignore')
        session.append(SessionTitleEvent(title, (message.seq,)))
