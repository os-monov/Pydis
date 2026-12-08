"""Responses SSE framing and per-item accumulation, independent of session state."""
from collections.abc import AsyncIterator
import json

import httpx

from pydis.plugins.llm import ResponseUpdate, TextDelta, ReasoningDelta, ToolArgumentsDelta, ItemStarted


async def events(response: httpx.Response) -> AsyncIterator[dict]:
    """Decode complete SSE frames; HTTPX handles split UTF-8 and CRLF boundaries."""
    data: list[str] = []
    async for line in response.aiter_lines():
        if not line:
            if not data:
                continue
            payload = '\n'.join(data)
            data.clear()
            if payload == '[DONE]':
                return
            value = json.loads(payload)
            if not isinstance(value, dict):
                raise ValueError('stream event must be an object')
            yield value
        elif line.startswith('data:'):
            data.append(line[5:].removeprefix(' '))
    # An unterminated frame is not a completed SSE event.


class ResponseStream:
    """Accumulate deltas by output/content index and verify the terminal snapshot."""

    def __init__(self) -> None:
        self.items: dict[int, tuple[str, type]] = {}
        self.parts: dict[tuple[int, int, bool], list[str]] = {}

    def apply(self, event: dict) -> ResponseUpdate | None:
        kind = event.get('type')
        if kind == 'response.output_item.added':
            item = event['item']
            start = ItemStarted(item['id'], event['output_index'], item['type'], item.get('call_id') or None, item.get('name') or None)
            self.register(start.output_index, start.item_id, {'message': TextDelta, 'reasoning': ReasoningDelta, 'function_call': ToolArgumentsDelta}[start.kind])
            return start
        if kind not in ('response.output_text.delta', 'response.function_call_arguments.delta',
                        'response.reasoning_text.delta', 'response.reasoning_summary_text.delta'):
            return None
        if kind == 'response.output_text.delta':
            update = TextDelta(event['item_id'], event['output_index'], event['delta'], event['content_index'])
            part = update.content_index
        elif kind in ('response.reasoning_text.delta', 'response.reasoning_summary_text.delta'):
            summary = kind == 'response.reasoning_summary_text.delta'
            part = event['summary_index' if summary else 'content_index']
            update = ReasoningDelta(event['item_id'], event['output_index'], event['delta'], part, summary)
        else:
            update = ToolArgumentsDelta(event['item_id'], event['output_index'], event['delta'])
            part = 0
        self.register(update.output_index, update.item_id, type(update))
        key = (update.output_index, part, isinstance(update, ReasoningDelta) and update.summary)
        self.parts.setdefault(key, []).append(update.text)
        return update

    def register(self, index: int, item_id: str, kind: type) -> None:
        identity = (item_id, kind)
        existing = self.items.get(index)
        if (existing is not None and existing != identity) or any(
            other != index and value[0] == item_id for other, value in self.items.items()
        ):
            raise ValueError('stream item identity changed')
        self.items[index] = identity

    def finish(self, response: dict) -> None:
        """No partial or conflicting output may be accepted as a completed response."""
        output = response['output']
        for index, (identity, kind) in self.items.items():
            expected = {TextDelta: 'message', ReasoningDelta: 'reasoning', ToolArgumentsDelta: 'function_call'}[kind]
            if output[index].get('id') != identity or output[index].get('type') != expected:
                raise ValueError('final item identity or kind differs from streamed output')
        for (index, part, summary), chunks in self.parts.items():
            item = output[index]
            identity, kind = self.items[index]
            if item.get('id') != identity:
                raise ValueError('final item identity differs from streamed output')
            if kind is TextDelta:
                if item.get('type') != 'message':
                    raise ValueError('final item kind differs from streamed output')
                final = item['content'][part]['text']
            elif kind is ReasoningDelta:
                if item.get('type') != 'reasoning':
                    raise ValueError('final item kind differs from streamed output')
                final = item['summary' if summary else 'content'][part]['text']
            else:
                if item.get('type') != 'function_call':
                    raise ValueError('final item kind differs from streamed output')
                final = item['arguments']
            if final != ''.join(chunks):
                raise ValueError('final output differs from accumulated deltas')
