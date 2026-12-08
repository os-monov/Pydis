"""Immutable contracts for the model boundary and optional synchronous progress callback."""
from dataclasses import dataclass, field
from typing import Protocol

from .schema import ToolSchema
from pydis.plugins.sessions.messages import ConversationItems
from .updates import ResponseFinished, TokenUsage
from .updates import UpdateCallback

from pydis.plugins.sessions import ConversationItem, FunctionCall, Message, Reasoning


@dataclass(frozen=True, slots=True)
class LlmRequest:
    model: str
    input: tuple[ConversationItem, ...]
    instructions: str = ''
    tools: tuple[ToolSchema, ...] = ()
    on_update: UpdateCallback | None = field(default=None, repr=False, compare=False)

    def __post_init__(self) -> None:
        if self.on_update is not None and not callable(self.on_update):
            raise TypeError('on_update must be callable')
        if not isinstance(self.model, str) or not self.model:
            raise ValueError('model must be a nonempty string')
        if type(self.input) is not ConversationItems:
            object.__setattr__(self, 'input', ConversationItems(self.input))
        if not isinstance(self.instructions, str):
            raise TypeError('instructions must be a string')
        tools = tuple(self.tools)
        if any(type(tool) is not ToolSchema for tool in tools):
            raise TypeError('tools must contain ToolSchema declarations')
        if len({tool.name for tool in tools}) != len(tools):
            raise ValueError('tool names must be unique within a request')
        object.__setattr__(self, 'tools', tools)


@dataclass(frozen=True, slots=True)
class LlmResponse:
    output: tuple[Message | Reasoning | FunctionCall, ...]
    usage: TokenUsage | None = None
    finish: ResponseFinished = ResponseFinished()

    def __post_init__(self) -> None:
        items = tuple(ConversationItem.parse(item) for item in self.output)
        for item in items:
            if not (isinstance(item, (FunctionCall, Reasoning)) or isinstance(item, Message) and item.role == 'assistant'):
                raise ValueError('model output must contain assistant messages, reasoning or function calls')
        object.__setattr__(self, 'output', items)
        if self.usage is not None and not isinstance(self.usage, TokenUsage):
            raise TypeError('usage must be TokenUsage or None')
        if not isinstance(self.finish, ResponseFinished):
            raise TypeError('finish must be ResponseFinished')
        if self.finish.reason == 'max-tokens':
            object.__setattr__(self, 'output', tuple(item for item in items if not isinstance(item, FunctionCall)))


class LlmProvider(Protocol):
    async def generate(self, request: LlmRequest) -> LlmResponse: ...
