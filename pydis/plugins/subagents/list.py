"""Child entries originating in this session, exposed as subagents.list."""
from collections.abc import Mapping
from typing import cast

from pydis.plugins.events import Event
from pydis.plugins.events.event import JsonValue
from .events import validate


class ListView:
    def __init__(self, id: str) -> None:
        self.id = id
        self.entries: list[dict[str, JsonValue]] = []

    def apply(self, event: Event) -> None:
        if event.type != 'subagent/catalog' or event.source != self.id:
            return
        validate(event.type, event.data)
        data = cast(Mapping[str, JsonValue], event.data)
        self.entries.append({'id': data['childId'], 'createdAt': data['childCreatedAt'],
            **{key: data[key] for key in ('mode', 'label', 'name') if key in data}})
