"""Immutable text and function items using the Responses input format.

This is a deliberate subset, not a parser for arbitrary model responses.
Multimodal content and arbitrary provider metadata are not supported.
"""
from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, fields
from functools import cache
from typing import ClassVar, Literal


@cache
def _fields(cls: type) -> tuple[str, ...]:
    return tuple(field.name for field in fields(cls))


@dataclass(frozen=True, slots=True)
class ConversationItem:
    """A validated item that can be serialized into a Responses input array."""

    type: ClassVar[str]

    def __post_init__(self) -> None:
        for name in _fields(type(self)):
            value = getattr(self, name)
            if not isinstance(value, str):
                raise TypeError(f'{name} must be a string')
            if name in ('call_id', 'name') and not value:
                raise ValueError(f'{name} must not be empty')

    def to_dict(self) -> dict[str, object]:
        """Return a fresh JSON-compatible item, detached from this object."""
        return {'type': self.type, **{name: getattr(self, name) for name in _fields(type(self))}}

    @staticmethod
    def parse(value: object) -> ConversationItem:
        """Validate a supported item or mapping; reject unknown fields and kinds."""
        if type(value) in (Message, FunctionCall, FunctionCallOutput, Reasoning):
            return value
        kinds = {'message': Message, 'function_call': FunctionCall, 'function_call_output': FunctionCallOutput, 'reasoning': Reasoning}
        if not isinstance(value, Mapping):
            raise TypeError('conversation item must be a supported item or mapping')
        kind = value.get('type')
        if not isinstance(kind, str) or kind not in kinds:
            raise ValueError(f'unsupported conversation item type: {kind!r}')
        if kind == 'reasoning':
            return Reasoning.parse(value)
        return kinds[kind](**{key: item for key, item in value.items() if key != 'type'})


@dataclass(frozen=True, slots=True)
class Message(ConversationItem):
    """A text-only message, serialized using the Responses easy-input form."""

    role: Literal['system', 'developer', 'user', 'assistant']
    content: str
    type: ClassVar[Literal['message']] = 'message'

    def __post_init__(self) -> None:
        ConversationItem.__post_init__(self)
        if self.role not in ('system', 'developer', 'user', 'assistant'):
            raise ValueError(f'unsupported message role: {self.role!r}')


@dataclass(frozen=True, slots=True)
class FunctionCall(ConversationItem):
    """A requested tool call. Preserve raw arguments, including invalid JSON.

    Argument parsing and tool-schema validation belong to the tool executor.
    """

    call_id: str
    name: str
    arguments: str
    type: ClassVar[Literal['function_call']] = 'function_call'


@dataclass(frozen=True, slots=True)
class FunctionCallOutput(ConversationItem):
    """A text tool result linked to its request by call_id."""

    call_id: str
    output: str
    type: ClassVar[Literal['function_call_output']] = 'function_call_output'


@dataclass(frozen=True, slots=True)
class Reasoning(ConversationItem):
    """Responses reasoning text/summary, with optional opaque replay data.

    Summary is distinct from raw reasoning: providers may expose either or both.
    Opaque encrypted content is preserved, never decoded or shown in the UI.
    """

    content: str = ''
    summary: str = ''
    id: str | None = None
    encrypted_content: str | None = None
    type: ClassVar[Literal['reasoning']] = 'reasoning'

    def __post_init__(self) -> None:
        for name in ('content', 'summary'):
            if not isinstance(getattr(self, name), str):
                raise TypeError(f'{name} must be a string')
        for name in ('id', 'encrypted_content'):
            value = getattr(self, name)
            if value is not None and not isinstance(value, str):
                raise TypeError(f'{name} must be a string or None')

    def to_dict(self) -> dict[str, object]:
        result: dict[str, object] = {
            'type': 'reasoning',
            'summary': [{'type': 'summary_text', 'text': self.summary}] if self.summary else [],
        }
        if self.content:
            result['content'] = [{'type': 'reasoning_text', 'text': self.content}]
        for name in ('id', 'encrypted_content'):
            if getattr(self, name) is not None:
                result[name] = getattr(self, name)
        return result

    @staticmethod
    def parse(value: Mapping[str, object]) -> 'Reasoning':
        if value.get('type') != 'reasoning' or 'summary' not in value:
            raise ValueError('reasoning requires type and summary')
        if set(value) - {'type', 'content', 'summary', 'id', 'encrypted_content'}:
            raise ValueError('unsupported reasoning fields')
        def text(name: str, kind: str) -> str:
            parts = value.get(name, ())
            if not isinstance(parts, (list, tuple)):
                raise TypeError(f'reasoning {name} must be an array')
            if any(not isinstance(part, Mapping) or set(part) != {'type', 'text'}
                   or part['type'] != kind or not isinstance(part['text'], str) for part in parts):
                raise ValueError(f'unsupported reasoning {name}')
            return ''.join(part['text'] for part in parts)
        return Reasoning(text('content', 'reasoning_text'), text('summary', 'summary_text'),
                         value.get('id'), value.get('encrypted_content'))


class ConversationItems(tuple):
    """Immutable, validated item batch; internal projections can share it with requests."""
    __slots__ = ()

    def __new__(cls, values=()):
        return tuple.__new__(cls, (ConversationItem.parse(value) for value in values))
