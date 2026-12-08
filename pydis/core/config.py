"""Python-native, synchronous plugin configuration."""
from __future__ import annotations

from collections.abc import Mapping
import inspect
from typing import Generic, Protocol, Self, TypeVar


class ValidationError(ValueError):
    """Raw configuration cannot be converted into valid settings."""


class Settings(Protocol):
    """Contract for a plugin's validated settings type.

    Implementations parse fields, apply defaults, and enforce constraints.
    Inheriting from this protocol is optional.
    """

    @classmethod
    def from_mapping(cls, values: Mapping[str, object]) -> Self:
        """Return settings or raise ValidationError, without mutating values."""
        ...


S = TypeVar("S", bound=Settings)


class Config(Generic[S]):
    """Pair a settings type with raw input; validate only when requested."""

    def __init__(self, *, settings: type[S], values: Mapping[str, object]) -> None:
        self.settings = settings
        self.values = values

    def validate(self) -> S:
        """Parse current values into settings or raise ValidationError.

        Validation is synchronous. Results are not cached and do not replace
        raw values. Unexpected exceptions propagate unchanged so programming
        errors are not disguised as invalid configuration.
        """
        result = self.settings.from_mapping(self.values)
        if inspect.isawaitable(result):
            if inspect.iscoroutine(result):
                result.close()
            raise TypeError("settings validation must be synchronous")
        return result
