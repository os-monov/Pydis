"""Transient generation boundaries, emitted separately from durable session events."""
from dataclasses import dataclass
from typing import Literal, TypeAlias

from pydis.plugins.llm import ResponseUpdate, FinishReason


@dataclass(frozen=True, slots=True)
class GenerationStarted:
    pass


@dataclass(frozen=True, slots=True)
class GenerationFinished:
    status: Literal['completed', 'cancelled', 'failed']
    reason: FinishReason | None = None
    event_seq: int | None = None  # Committed message/attempt; None if the session closed.


GenerationUpdate: TypeAlias = GenerationStarted | ResponseUpdate | GenerationFinished
