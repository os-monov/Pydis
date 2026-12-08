"""Record a session's fixed working directory as model-visible context."""
import json

from pydis.core import Context
from pydis.plugins.sessions import Message, MessageEvent, Session


class WorkingDirectory:
    """Read immutable cwd metadata; do not change process or tool directories."""
    requirements = ('sessions', 'loops')

    def __init__(self, ctx: Context) -> None:
        self.ctx = ctx
        ctx.on('loop/context', self.update)

    def update(self, session: Session) -> None:
        if self.ctx.sessions.get(session.id) is not session or 'cwd' not in session.metadata:
            return
        cwd = session.metadata['cwd']
        if not isinstance(cwd, str) or not cwd or '\x00' in cwd:
            raise ValueError('working directory must be a nonempty string without null bytes')
        text = 'Current working directory: ' + json.dumps(cwd, ensure_ascii=False) + '.'
        # Look only for our section: another context contributor must not cause duplicates.
        for event in reversed(session.events):
            if isinstance(event, MessageEvent) and event.attribution['kind'] == 'runtime-context':
                section = next((section for section in event.attribution['sections']
                                if section['name'] == 'working-directory:current'), None)
                if section is not None:
                    if section['text'] == text:
                        return
                    break
        source = {'kind': 'runtime-context', 'form': 'snapshot',
                  'sections': [{'name': 'working-directory:current', 'text': text}]}
        content = '<system-reminder>\nThe following information describes your current session:\n\n' + text + '\n</system-reminder>'
        session.append(MessageEvent(role='user', items=(Message('user', content),), attribution=source))
