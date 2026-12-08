"""Replayable model routing without provider connections or credentials."""
from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class ModelSelection:
    provider: str
    model: str

    def __post_init__(self) -> None:
        for name in ('provider', 'model'):
            value = getattr(self, name)
            if not isinstance(value, str) or not value.strip():
                raise ValueError(f'{name} must be a nonempty string')
