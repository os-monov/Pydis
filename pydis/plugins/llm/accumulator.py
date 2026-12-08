"""Response assembly and lossless timed-update compaction for one generation."""
from collections.abc import Iterable, Mapping
from copy import deepcopy
from dataclasses import dataclass, field, fields
from time import time_ns
from pydis.codec import Stream

from pydis.plugins.sessions import ConversationItem, FunctionCall, Message, Reasoning
from .types import LlmResponse
from .updates import (
    ItemFinished, ItemStarted, ResponseUpdate, OutputDelta, OutputPosition, ResponseFinished, TokenUsage,
    ReasoningDelta, TextDelta, ToolArgumentsDelta,
)


# Only the wire codec needs concrete type names; runtime validation uses ResponseUpdate.
_RECORD_TYPES = {kind.__name__: kind for kind in (
    TextDelta, ReasoningDelta, ToolArgumentsDelta, ItemStarted, ItemFinished, TokenUsage, ResponseFinished,
)}


@dataclass
class PartialItem:
    item_id: str
    kind: str
    parts: dict[tuple[bool, int], list[str]] = field(default_factory=dict)
    call_id: str | None = None
    name: str | None = None
    item: Message | Reasoning | FunctionCall | None = None

    def text(self, *, summary: bool = False) -> str:
        return ''.join(''.join(chunks) for (is_summary, _), chunks in sorted(self.parts.items())
                       if is_summary == summary)

    def assemble(self) -> Message | Reasoning | FunctionCall:
        if self.item is not None:
            return self.item
        if self.kind == 'message':
            return Message('assistant', self.text())
        if self.kind == 'reasoning':
            return Reasoning(self.text(), self.text(summary=True))
        if self.call_id is None or self.name is None:
            raise ValueError('tool item is missing its call identity or name')
        return FunctionCall(self.call_id, self.name, self.text())


class ResponseAccumulator:
    """Own one generation's ordered items and compact timed updates.

    First item completion wins; later deltas remain in the audit stream but
    cannot mutate completed content. Snapshots are detached JSON values. Timing
    is recorded in integer milliseconds; equal or decreasing clocks are legal.
    """

    def __init__(self) -> None:
        self._items: dict[int, PartialItem] = {}
        self._records: list[dict[str, object]] = []
        self._last_time: int | None = None
        self.usage: TokenUsage | None = None
        self.finish = ResponseFinished()

    def push(self, update: ResponseUpdate, *, time: int | None = None) -> None:
        """Validate, assemble and retain one update without retaining a raw duplicate."""
        if not isinstance(update, ResponseUpdate):
            raise TypeError('unsupported response update')
        encoded = self.encode(update)
        timestamp = time_ns() // 1_000_000 if time is None else time
        if type(timestamp) is not int or abs(timestamp) > 2**53 - 1:
            raise ValueError('stream time must be a safe integer')
        if isinstance(update, OutputPosition):
            kind = (update.kind if isinstance(update, ItemStarted) else
                    update.item.type if isinstance(update, ItemFinished) else
                    'reasoning' if isinstance(update, ReasoningDelta) else
                    'message' if isinstance(update, TextDelta) else 'function_call')
            partial = self._items.get(update.output_index)
            if partial is not None and (partial.item_id != update.item_id or partial.kind != kind):
                raise ValueError('stream item identity or kind changed')
            if any(index != update.output_index and other.item_id == update.item_id
                   for index, other in self._items.items()):
                raise ValueError('stream item moved to another index')
            if partial is None:
                partial = self._items[update.output_index] = PartialItem(update.item_id, kind)
            if partial.item is None:
                if isinstance(update, ItemFinished):
                    partial.item = update.item
                elif isinstance(update, (ItemStarted, ToolArgumentsDelta)):
                    partial.call_id = update.call_id or partial.call_id
                    partial.name = update.name or partial.name
                if isinstance(update, OutputDelta):
                    key = (isinstance(update, ReasoningDelta) and update.summary,
                           update.content_index if isinstance(update, TextDelta) else 0)
                    partial.parts.setdefault(key, []).append(update.text)
        elif isinstance(update, TokenUsage):
            self.usage = update
        elif isinstance(update, ResponseFinished):
            self.finish = update

        previous = self._records[-1] if self._records else None
        if isinstance(update, OutputDelta):
            text = encoded.pop('text')
            gap = None if self._last_time is None else timestamp - self._last_time
            if (previous is not None and previous.get('update') == encoded and 'texts' in previous
                    and gap is not None and abs(gap) <= 2**53 - 1):
                previous['dt'].append(gap)
                previous['texts'].append(text)
            else:
                self._records.append({'time0': timestamp, 'update': encoded, 'dt': [], 'texts': [text]})
        else:
            self._records.append({'time': timestamp, 'update': encoded})
        self._last_time = timestamp

    def response(self, *, interrupted: bool = False) -> LlmResponse:
        """Assemble first-seen order; cancellation and token limits omit tool calls.

        Interrupted responses contain only nonblank text/reasoning. An unfinished
        tool item requires an explicit tool-calls finish before it can assemble.
        Error finishes expose no executable output; the caller owns error handling.
        """
        output = []
        if not interrupted and self.finish.reason in ('error', 'aborted'):
            return LlmResponse((), self.usage, self.finish)
        for partial in self._items.values():
            if partial.kind == 'function_call':
                if interrupted or self.finish.reason == 'max-tokens':
                    continue
                if partial.item is None and self.finish.reason != 'tool-calls':
                    raise ValueError('tool arguments have not completed')
            item = partial.assemble()
            if interrupted:
                text = item.content if isinstance(item, Message) else item.content + item.summary
                if not text.strip():
                    continue
                if isinstance(item, Reasoning):
                    item = Reasoning(item.content, item.summary)
            output.append(item)
        return LlmResponse(tuple(output), self.usage, ResponseFinished('aborted') if interrupted else self.finish)

    def snapshot(self) -> list[dict[str, object]]:
        """Return compact JSON records preserving every update and original timestamp."""
        return deepcopy(self._records)

    @staticmethod
    def encode(update: ResponseUpdate) -> dict[str, object]:
        if _RECORD_TYPES.get(type(update).__name__) is not type(update):
            raise TypeError('response update must have a registered record type')
        data = {field.name: getattr(update, field.name) for field in fields(update)}
        if isinstance(update, ItemFinished):
            data['item'] = update.item.to_dict()
        return {'type': type(update).__name__, **data}

    @staticmethod
    def decode(data: Mapping[str, object]) -> ResponseUpdate:
        kind = _RECORD_TYPES.get(data.get('type'))
        if kind is None:
            raise ValueError('unsupported recorded model update')
        values = {key: value for key, value in data.items() if key != 'type'}
        if kind is ItemFinished:
            values['item'] = ConversationItem.parse(values['item'])
        return kind(**values)

    @classmethod
    def expand(cls, records: Iterable[Mapping[str, object]]) -> tuple[tuple[int, ResponseUpdate], ...]:
        """Validate and expand durable records without inventing times or boundaries."""
        expanded: list[tuple[int, ResponseUpdate]] = []
        for record in records:
            if not isinstance(record, Mapping) or not isinstance(record.get('update'), Mapping):
                raise TypeError('stream record and update must be objects')
            if set(record) == {'time', 'update'}:
                times = [record['time']]
                updates = [cls.decode(record['update'])]
                if isinstance(updates[0], OutputDelta):
                    raise ValueError('delta requires a compact run')
            elif set(record) == {'time0', 'update', 'dt', 'texts'}:
                texts, gaps = record['texts'], record['dt']
                if (not isinstance(texts, (list, tuple)) or not texts or
                        any(not isinstance(text, str) for text in texts) or
                        not isinstance(gaps, (list, tuple)) or len(gaps) != len(texts) - 1):
                    raise ValueError('invalid delta run')
                if 'text' in record['update']:
                    raise ValueError('run header cannot contain text')
                times = [record['time0']]
                for gap in gaps:
                    if type(gap) is not int or abs(gap) > 2**53 - 1 or type(times[-1]) is not int:
                        raise ValueError('invalid stream gap')
                    times.append(times[-1] + gap)
                updates = [cls.decode({**record['update'], 'text': text}) for text in texts]
                if any(not isinstance(update, OutputDelta) for update in updates):
                    raise ValueError('only deltas can form a run')
            else:
                raise ValueError('invalid stream record fields')
            if any(type(time) is not int or abs(time) > 2**53 - 1 for time in times):
                raise ValueError('invalid stream timestamp')
            expanded.extend(zip(times, updates))
        return tuple(expanded)

    @classmethod
    def validate(cls, records: Iterable[Mapping[str, object]]) -> None:
        """Validate compact storage directly, without expanding/re-encoding every delta."""
        Stream.validate(records)

    @classmethod
    def _validate(cls, records: Iterable[Mapping[str, object]]) -> None:
        """Domain validation for streams outside the canonical native fast path."""
        positions = {}
        identities = {}
        for record in records:
            if not isinstance(record, Mapping) or not isinstance(record.get('update'), Mapping):
                raise TypeError('stream record and update must be objects')
            if set(record) == {'time', 'update'}:
                value = cls.decode(record['update'])
                timestamp = record['time']
                if isinstance(value, OutputDelta):
                    raise ValueError('delta requires a compact run')
                if type(timestamp) is not int or abs(timestamp) > 2**53 - 1:
                    raise ValueError('invalid stream timestamp')
            elif set(record) == {'time0', 'update', 'dt', 'texts'}:
                texts, gaps = record['texts'], record['dt']
                if (not isinstance(texts, (list, tuple)) or not texts or
                        any(not isinstance(text, str) for text in texts) or
                        not isinstance(gaps, (list, tuple)) or len(gaps) != len(texts) - 1):
                    raise ValueError('invalid delta run')
                if 'text' in record['update']:
                    raise ValueError('run header cannot contain text')
                value = cls.decode({**record['update'], 'text': ''})
                if not isinstance(value, OutputDelta):
                    raise ValueError('only deltas can form a run')
                timestamp = record['time0']
                if type(timestamp) is not int or abs(timestamp) > 2**53 - 1:
                    raise ValueError('invalid stream timestamp')
                for gap in gaps:
                    if type(gap) is not int or abs(gap) > 2**53 - 1:
                        raise ValueError('invalid stream gap')
                    timestamp += gap
                    if abs(timestamp) > 2**53 - 1:
                        raise ValueError('invalid stream timestamp')
            else:
                raise ValueError('invalid stream record fields')
            if isinstance(value, OutputPosition):
                kind = (value.kind if isinstance(value, ItemStarted) else
                        value.item.type if isinstance(value, ItemFinished) else
                        'reasoning' if isinstance(value, ReasoningDelta) else
                        'message' if isinstance(value, TextDelta) else 'function_call')
                identity = (value.item_id, kind)
                if positions.get(value.output_index, identity) != identity:
                    raise ValueError('stream item identity or kind changed')
                if identities.get(value.item_id, value.output_index) != value.output_index:
                    raise ValueError('stream item moved to another index')
                positions[value.output_index] = identity
                identities[value.item_id] = value.output_index

    @classmethod
    def restore(cls, records: Iterable[Mapping[str, object]]) -> 'ResponseAccumulator':
        """Replay validated records through the same assembly rules used live."""
        result = cls()
        for time, update in cls.expand(records):
            result.push(update, time=time)
        return result
