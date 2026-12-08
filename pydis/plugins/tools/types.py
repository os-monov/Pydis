"""Tool definitions and the replaceable execution contract."""
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import InitVar, dataclass, field
import json
from typing import Protocol

from jsonschema import Draft202012Validator
from referencing import Registry

from pydis.plugins.llm.schema import ToolSchema
from pydis.plugins.sessions import FunctionCall, FunctionCallOutput
from pydis.plugins.events import Event, JsonValue

ToolCallback = Callable[[Mapping[str, JsonValue]], str | Awaitable[str]]


@dataclass(frozen=True)
class ToolDefinition:
    """A named callback with a detached JSON Schema for its object arguments.

    Callbacks receive immutable JSON arguments and return model-facing text.
    Sync callbacks run inline: blocking I/O belongs in an async implementation.
    """

    name: str
    description: str
    parameters: InitVar[dict[str, object]]
    execute: ToolCallback
    concurrent: bool = field(default=False, kw_only=True)
    _schema: ToolSchema = field(init=False, repr=False)
    _validator: Draft202012Validator = field(init=False, repr=False, compare=False)

    def __post_init__(self, parameters: dict[str, object]) -> None:
        if type(self.concurrent) is not bool:
            raise TypeError('concurrent must be a boolean')
        if not callable(self.execute):
            raise TypeError('tool requires a callable execute')
        schema = ToolSchema(self.name, self.description, parameters)
        object.__setattr__(self, '_schema', schema)
        # An explicit empty registry prevents implicit network/file retrieval.
        object.__setattr__(self, '_validator', Draft202012Validator(
            schema.to_dict()['parameters'], registry=Registry(),
        ))

    def schema(self) -> ToolSchema:
        """Return the immutable model declaration, without the callback."""
        return self._schema

    def arguments(self, raw: str) -> Mapping[str, JsonValue]:
        """Parse unambiguous JSON, validate it, then freeze it for the callback."""
        def pairs(items: list[tuple[str, object]]) -> dict[str, object]:
            result = {}
            for key, value in items:
                if key in result:
                    raise ValueError(f'duplicate argument key: {key}')
                result[key] = value
            return result

        value = json.loads(raw, object_pairs_hook=pairs)
        snapshot = Event.snapshot(value)
        self._validator.validate(value)
        if not isinstance(snapshot, Mapping):
            raise ValueError('tool arguments must be an object')
        return snapshot


@dataclass(frozen=True)
class ToolResult:
    call_id: str
    output: str
    error: bool = False

    def __post_init__(self) -> None:
        FunctionCallOutput(self.call_id, self.output)
        if type(self.error) is not bool:
            raise TypeError('error must be a boolean')

    def item(self) -> FunctionCallOutput:
        """Convert to a conversation item; recording remains the loop's job."""
        return FunctionCallOutput(self.call_id, self.output)


class ToolExecutor(Protocol):
    def describe(self, definitions: tuple[ToolDefinition, ...]) -> tuple[ToolSchema, ...]: ...

    async def execute(self, definition: ToolDefinition, call: FunctionCall) -> ToolResult: ...
