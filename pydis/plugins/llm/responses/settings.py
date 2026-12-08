"""Explicit provider settings; credentials never appear in repr."""
from collections.abc import Mapping
from dataclasses import dataclass, field
from math import isfinite
from typing import ClassVar, Self

from pydis.core import ValidationError


@dataclass(frozen=True)
class ResponsesSettings:
    provider: ClassVar[str]
    api_key: str = field(repr=False)
    model: str
    timeout: float = 120.0

    def __post_init__(self) -> None:
        for name in ('api_key', 'model'):
            value = getattr(self, name)
            if not isinstance(value, str) or not value.strip() or any(c.isspace() for c in value):
                raise ValidationError(f'{name} must be nonempty and contain no whitespace')
        if type(self.timeout) not in (int, float) or not isfinite(self.timeout) or self.timeout <= 0:
            raise ValidationError('timeout must be a finite positive number')

    @classmethod
    def from_mapping(cls, values: Mapping[str, object]) -> Self:
        if not {'api_key', 'model'} <= values.keys() or values.keys() - {'api_key', 'model', 'timeout'}:
            raise ValidationError('provider requires api_key and model; timeout is optional')
        return cls(**values)
