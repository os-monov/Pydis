"""Immutable model-facing function schemas, without execution callbacks."""
from dataclasses import InitVar, dataclass, field
import json

from jsonschema import Draft202012Validator

from pydis.plugins.events import Event



@dataclass(frozen=True)
class ToolSchema:
    name: str
    description: str
    parameters: InitVar[dict[str, object]]
    _parameters: str = field(init=False, repr=False)

    def __post_init__(self, parameters: dict[str, object]) -> None:
        if not isinstance(self.name, str) or not self.name:
            raise ValueError('tool name must be a nonempty string')
        if not isinstance(self.description, str):
            raise TypeError('tool description must be a string')
        Event.snapshot(parameters)
        schema = json.loads(json.dumps(parameters, allow_nan=False))
        if not isinstance(schema, dict) or schema.get('type') != 'object':
            raise ValueError('tool parameters must declare type object')
        Draft202012Validator.check_schema(schema)
        object.__setattr__(self, '_parameters', json.dumps(schema))

    def to_dict(self) -> dict[str, object]:
        """Export a detached function declaration for a provider's request."""
        return {'type': 'function', 'name': self.name, 'description': self.description,
                'parameters': json.loads(self._parameters)}
