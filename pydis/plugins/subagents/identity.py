"""Latest descriptor identity, exposed as subagents.identity."""
from collections.abc import Mapping
from typing import cast

from pydis.plugins.events import Event
from pydis.plugins.events.event import JsonValue
from .events import validate


class IdentityView:
    def __init__(self) -> None:
        self.identity: dict[str, JsonValue] | None = None

    def apply(self, event: Event) -> None:
        if event.type != 'subagent/descriptor':
            return
        try:
            validate(event.type, event.data)
            data = cast(Mapping[str, JsonValue], event.data)
            if data.get('version') != 3:
                raise ValueError('unknown descriptor')
            self.identity = {'mode': data['mode'], 'seq': event.seq,
                **({'label': data['label']} if 'label' in data else {})}
        except (ValueError, TypeError):
            self.identity = None
