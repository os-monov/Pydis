"""Step lifecycle event names; execution belongs to the agent loop."""
from typing import Literal, TypeAlias

StepEventType: TypeAlias = Literal['step/start', 'step/end']
