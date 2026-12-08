"""Opt-in, per-batch tool scheduling."""
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Self

from pydis.core.config import ValidationError


@dataclass(frozen=True)
class ToolsSettings:
    scheduling: bool = False
    concurrent: int = 10

    def __post_init__(self) -> None:
        if type(self.scheduling) is not bool:
            raise ValidationError('scheduling must be a boolean')
        if type(self.concurrent) is not int or self.concurrent < 1:
            raise ValidationError('concurrent must be a positive integer')

    @classmethod
    def from_mapping(cls, values: Mapping[str, object]) -> Self:
        if values.keys() - {'scheduling', 'concurrent'}:
            raise ValidationError('unknown tools setting')
        return cls(**values)
