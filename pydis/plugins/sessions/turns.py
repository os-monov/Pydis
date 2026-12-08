"""Turn lifecycle event names; execution belongs to the agent loop."""
from typing import Literal, TypeAlias
from dataclasses import dataclass

TurnEventType: TypeAlias = Literal['turn/start', 'turn/end']


@dataclass(frozen=True, slots=True)
class Turn:
    """A snapshot of the latest recorded turn, independent of a live loop."""

    number: int
    open: bool
