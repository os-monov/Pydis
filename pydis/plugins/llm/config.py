"""Typed effective request configuration."""
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Self

from pydis.plugins.sessions.model import ModelSelection
from .schema import ToolSchema


@dataclass(frozen=True, slots=True)
class RequestConfig:
    provider: str
    model: str
    tools: tuple[ToolSchema, ...] = ()

    def __post_init__(self) -> None:
        ModelSelection(self.provider, self.model)
        tools = tuple(self.tools)
        if any(type(tool) is not ToolSchema for tool in tools):
            raise TypeError('tools must contain ToolSchema declarations')
        if len({tool.name for tool in tools}) != len(tools):
            raise ValueError('duplicate request tool name')
        object.__setattr__(self, 'tools', tools)

    def to_dict(self) -> dict[str, object]:
        data: dict[str, object] = {'provider': self.provider, 'model': self.model,
                'tools': [{k: v for k, v in tool.to_dict().items() if k != 'type'} for tool in self.tools]}
        return data

    @classmethod
    def from_dict(cls, data: object) -> Self:
        if not isinstance(data, Mapping) or set(data) != {'provider', 'model', 'tools'}:
            raise ValueError('invalid request config fields')
        tools = data['tools']
        if not isinstance(tools, (list, tuple)):
            raise TypeError('request tools must be an array')
        if any(not isinstance(tool, Mapping) or set(tool) != {'name', 'description', 'parameters'} for tool in tools):
            raise ValueError('invalid request tool declaration')
        return cls(provider=data['provider'], model=data['model'],
                   tools=tuple(ToolSchema(**tool) for tool in tools))
