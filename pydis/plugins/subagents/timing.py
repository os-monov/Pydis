"""Recorded turn intervals, exposed as subagents.timing."""
from collections.abc import Mapping
from typing import cast

from pydis.plugins.events import Event
from pydis.plugins.events.event import JsonValue


class TimingView:
    def __init__(self) -> None:
        self.settled = 0
        self.active: dict[str, int] | None = None
        self.pending: int | None = None
        self.seen = False
        self.completed: bool | None = None

    def apply(self, event: Event) -> None:
        if event.type == 'turn/start':
            self.completed = None
            if self.seen:
                self.active = {'since': event.time, 'through': event.time}
            else:
                self.pending = event.time
        elif event.type == 'subagent/descriptor':
            since = self.active['since'] if self.active is not None else self.pending
            self.seen, self.settled, self.pending, self.completed = True, 0, None, None
            self.active = None if since is None else {'since': since, 'through': event.time}
        elif event.type == 'turn/end':
            if not self.seen:
                self.pending = None
            elif self.active is not None:
                self.settled += max(0, event.time - self.active['since'])
                self.active = None
                data = cast(Mapping[str, JsonValue], event.data)
                reason = data.get('reason', data.get('status'))
                self.completed = reason == 'completed' or (isinstance(reason, Mapping) and reason.get('kind') == 'completed')
        elif self.active is not None:
            self.active = {**self.active, 'through': event.time}

    def snapshot(self) -> dict[str, object]:
        return {'settledMs': self.settled, **({'active': self.active} if self.active is not None else {}),
                **({'lastTurnCompleted': self.completed} if self.completed is not None else {})}
