"""Deterministic provider for local examples and tests; no network access."""
import asyncio
from collections import deque
from dataclasses import replace
from collections.abc import Iterable

from .types import LlmRequest, LlmResponse
from .updates import TextDelta, ReasoningDelta, ToolArgumentsDelta, ItemStarted, ItemFinished
from pydis.plugins.sessions import Message, Reasoning, FunctionCall


class MockProvider:
    """Consume one scripted response/error per request in arrival order.

    The queue is shared across callers of this instance. Use separate provider
    instances when independent scripts are required. Exhaustion raises explicitly.
    """

    def __init__(self, responses: Iterable[LlmResponse | Exception], *, chunk_size: int = 16) -> None:
        if type(chunk_size) is not int or chunk_size <= 0:
            raise ValueError("chunk_size must be a positive integer")
        self.chunk_size = chunk_size
        self._responses = deque(responses)
        if any(not isinstance(item, (LlmResponse, Exception)) for item in self._responses):
            raise TypeError('mock script must contain LlmResponse or Exception objects')
        self._requests: list[LlmRequest] = []

    @property
    def requests(self) -> tuple[LlmRequest, ...]:
        return tuple(self._requests)

    async def generate(self, request: LlmRequest) -> LlmResponse:
        self._requests.append(replace(request, on_update=None))
        if not self._responses:
            raise RuntimeError('mock response script exhausted')
        result = self._responses.popleft()
        if isinstance(result, Exception):
            raise result
        if request.on_update is not None:
            for index, item in enumerate(result.output):
                identity = f'mock-{index}'
                request.on_update(ItemStarted(identity, index, item.type,
                                             item.call_id if isinstance(item, FunctionCall) else None,
                                             item.name if isinstance(item, FunctionCall) else None))
                if isinstance(item, Reasoning):
                    parts = [(ReasoningDelta, item.content, {}), (ReasoningDelta, item.summary, {'summary': True})]
                elif isinstance(item, Message):
                    parts = [(TextDelta, item.content, {})]
                else:
                    parts = [(ToolArgumentsDelta, item.arguments, {'call_id': item.call_id, 'name': item.name})]
                for kind, text, options in parts:
                    for offset in range(0, len(text), self.chunk_size):
                        await asyncio.sleep(0)
                        request.on_update(kind(identity, index, text[offset:offset + self.chunk_size], **options))
                request.on_update(ItemFinished(identity, index, item))
            if result.usage is not None:
                request.on_update(result.usage)
            request.on_update(result.finish)
        return result
