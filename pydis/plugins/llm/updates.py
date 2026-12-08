"""Typed model updates, shared by live observers and response accumulation."""
from collections.abc import Callable
from dataclasses import dataclass, fields
from typing import Literal, TypeAlias

from pydis.plugins.sessions import ConversationItem, FunctionCall, Message, Reasoning


class ResponseUpdate:
    """Base class for typed provider updates during one response."""

    __slots__ = ()


FinishReason: TypeAlias = Literal['stop', 'tool-calls', 'max-tokens', 'aborted', 'error']


@dataclass(frozen=True, slots=True)
class OutputPosition(ResponseUpdate):
    item_id: str
    output_index: int

    def __post_init__(self) -> None:
        if not isinstance(self.item_id, str) or not self.item_id:
            raise ValueError('item_id must be a nonempty string')
        if type(self.output_index) is not int or not 0 <= self.output_index <= 2**53 - 1:
            raise ValueError('output_index must be a nonnegative safe integer')


@dataclass(frozen=True, slots=True)
class OutputDelta(OutputPosition):
    text: str

    def __post_init__(self) -> None:
        OutputPosition.__post_init__(self)
        if not isinstance(self.text, str):
            raise TypeError('delta text must be a string')


@dataclass(frozen=True, slots=True)
class TextDelta(OutputDelta):
    content_index: int = 0

    def __post_init__(self) -> None:
        OutputDelta.__post_init__(self)
        if type(self.content_index) is not int or not 0 <= self.content_index <= 2**53 - 1:
            raise ValueError('content_index must be a nonnegative safe integer')


@dataclass(frozen=True, slots=True)
class ReasoningDelta(TextDelta):
    summary: bool = False

    def __post_init__(self) -> None:
        TextDelta.__post_init__(self)
        if type(self.summary) is not bool:
            raise TypeError('summary must be a boolean')


@dataclass(frozen=True, slots=True)
class ToolArgumentsDelta(OutputDelta):
    call_id: str | None = None
    name: str | None = None

    def __post_init__(self) -> None:
        OutputDelta.__post_init__(self)
        for name in ('call_id', 'name'):
            value = getattr(self, name)
            if value is not None and (not isinstance(value, str) or not value):
                raise ValueError(f'{name} must be a nonempty string or None')


@dataclass(frozen=True, slots=True)
class ItemStarted(OutputPosition):
    kind: Literal['message', 'reasoning', 'function_call']
    call_id: str | None = None
    name: str | None = None

    def __post_init__(self) -> None:
        OutputPosition.__post_init__(self)
        if self.kind not in ('message', 'reasoning', 'function_call'):
            raise ValueError('unsupported item kind')
        for name in ('call_id', 'name'):
            value = getattr(self, name)
            if value is not None and (not isinstance(value, str) or not value):
                raise ValueError(f'{name} must be a nonempty string or None')


@dataclass(frozen=True, slots=True)
class ItemFinished(OutputPosition):
    item: Message | Reasoning | FunctionCall

    def __post_init__(self) -> None:
        OutputPosition.__post_init__(self)
        item = ConversationItem.parse(self.item)
        if not (isinstance(item, (Reasoning, FunctionCall)) or isinstance(item, Message) and item.role == 'assistant'):
            raise ValueError('item must contain model output')
        object.__setattr__(self, 'item', item)


UpdateCallback: TypeAlias = Callable[[ResponseUpdate], None]


@dataclass(frozen=True, slots=True)
class TokenUsage(ResponseUpdate):
    """Disjoint input counters: uncached input excludes cache reads and writes."""

    input_tokens: int
    output_tokens: int
    total_tokens: int | None = None
    cache_read_tokens: int | None = None
    cache_write_tokens: int | None = None
    reasoning_tokens: int | None = None

    def __post_init__(self) -> None:
        for field in fields(self):
            value = getattr(self, field.name)
            if value is None and field.name not in ('input_tokens', 'output_tokens'):
                continue
            if type(value) is not int or not 0 <= value <= 2**53 - 1:
                raise ValueError(f'{field.name} must be a nonnegative safe integer')


@dataclass(frozen=True, slots=True)
class ResponseFinished(ResponseUpdate):
    """Why the provider response ended; error detail is explicit and safe for logging."""

    reason: FinishReason = 'stop'
    detail: str | None = None

    def __post_init__(self) -> None:
        if self.reason not in ('stop', 'tool-calls', 'max-tokens', 'aborted', 'error'):
            raise ValueError('unsupported finish reason')
        if self.detail is not None and not isinstance(self.detail, str):
            raise TypeError('finish detail must be a string or None')
