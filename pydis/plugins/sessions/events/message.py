"""Identified messages: source attribution and immutable conversation items."""
from collections.abc import Mapping
from typing import Literal
from uuid import uuid4
from pydis.plugins.events import Event

from .base import SessionEvent
from ..messages import ConversationItem, Message, Reasoning, FunctionCall, FunctionCallOutput


class MessageEvent(SessionEvent):
    """A user/system message; assistant and tool results specialize this event."""

    __slots__ = ('_items_cache',)

    def __init__(
        self, *, role: Literal['user', 'system'], items: tuple[ConversationItem, ...],
        id: str | None = None, attribution: Mapping[str, object] | None = None,
        turn: int | None = None, step: int | None = None, seq: int = 0, time: int | None = None,
    ) -> None:
        if role not in ('user', 'system'):
            raise ValueError('use AssistantMessageEvent or ToolResultEvent for generated output')
        source = {'kind': 'user' if role == 'user' else 'system-prompt'} if attribution is None else attribution
        items = tuple(ConversationItem.parse(item) for item in items)
        message = self.message(role, items, source, uuid4().hex if id is None else id)
        super().__init__(f'{role}/message', {**self.position(turn, step), 'message': message}, seq=seq, time=time)
        object.__setattr__(self, '_items_cache', items)

    @staticmethod
    def message(role: str, items: tuple[ConversationItem, ...], source: Mapping[str, object], id: str) -> dict[str, object]:
        """Validate the shared message payload before freezing the event envelope."""
        if not isinstance(id, str) or not id:
            raise ValueError('message id must be nonempty')
        kinds = {'system': 'system-prompt', 'user': 'user', 'assistant': 'model', 'tool': 'tool'}
        runtime = role == 'user' and isinstance(source, Mapping) and source.get('kind') == 'runtime-context'
        if role not in kinds or not isinstance(source, Mapping) or (not runtime and source.get('kind') != kinds[role]):
            raise ValueError('message source must match its role')
        allowed = {'kind', 'model', 'provider'} if role == 'assistant' else {'kind', 'call_id'} if role == 'tool' else {'kind'}
        if runtime:
            if (set(source) != {'kind','form','sections'} or source['form'] != 'snapshot'
                    or not isinstance(source['sections'], (list, tuple))
                    or any(not isinstance(section, Mapping) or set(section) != {'name','text'}
                           or any(not isinstance(value, str) for value in section.values()) for section in source['sections'])):
                raise ValueError('invalid runtime-context source')
        elif set(source) - allowed or any(not isinstance(x, str) or not x for x in source.values()):
            raise ValueError('invalid message source fields')
        if role == 'assistant' and 'model' not in source:
            raise ValueError('model messages require their configured model alias')
        items = tuple(ConversationItem.parse(item) for item in items)
        for item in items:
            if role == 'assistant':
                valid = isinstance(item, (Reasoning, FunctionCall)) or isinstance(item, Message) and item.role == 'assistant'
            elif role == 'tool':
                valid = isinstance(item, FunctionCallOutput) and item.call_id == source.get('call_id')
            else:
                valid = isinstance(item, Message) and item.role == role
            if not valid:
                raise ValueError('message items must match their role/source')
        if role in ('user', 'tool') and len(items) != 1:
            raise ValueError('user/tool events require exactly one item')
        calls = [item.call_id for item in items if isinstance(item, FunctionCall)]
        if len(calls) != len(set(calls)):
            raise ValueError('duplicate function-call ids in message')
        return {'id': id, 'role': role, 'source': Event('source',0,0,source).to_dict()['data'] if runtime else dict(source), 'items': [item.to_dict() for item in items]}

    @classmethod
    def parse(cls, data: dict[str, object], **envelope: object) -> 'MessageEvent':
        message = data.pop('message')
        if not isinstance(message, Mapping) or set(message) != {'id', 'role', 'source', 'items'}:
            raise TypeError('saved message requires exactly id, role, source, and items')
        # Saved IDs and sources are required; constructor defaults are only for new events.
        if message['id'] is None or message['source'] is None:
            raise ValueError('saved message id/source cannot be None')
        return cls(id=message['id'], role=message['role'], items=message['items'],
                   attribution=message['source'], **data, **envelope)

    @property
    def id(self) -> str:
        return self.data['message']['id']

    @property
    def role(self) -> str:
        return self.data['message']['role']

    @property
    def attribution(self) -> Mapping[str, object]:
        return self.data['message']['source']

    @property
    def items(self) -> tuple[ConversationItem, ...]:
        try:
            return self._items_cache
        except AttributeError:
            items = tuple(ConversationItem.parse(item) for item in self.data['message']['items'])
            object.__setattr__(self, '_items_cache', items)
            return items
