"""Successful/interrupted assistant messages and audit-only generation attempts."""
from collections.abc import Mapping, Iterable
from dataclasses import asdict
from typing import TYPE_CHECKING
from uuid import uuid4

from .base import SessionEvent
from .message import MessageEvent
from ..messages import ConversationItem, Message, Reasoning, FunctionCall

if TYPE_CHECKING:
    from pydis.plugins.llm import ResponseFinished, TokenUsage


class AssistantAttemptEvent(SessionEvent):
    """Audit stream for a generation that produced no committed conversation items."""

    __slots__ = ()

    def __init__(self, *, generation_id: str, stream: Iterable[Mapping[str, object]] = (),
                 turn: int | None = None, step: int | None = None, seq: int = 0, time: int | None = None) -> None:
        super().__init__('assistant/attempt', {**self.position(turn, step),
            **self.attempt(generation_id, stream)}, seq=seq, time=time)

    @staticmethod
    def attempt(generation_id: str, stream: Iterable[Mapping[str, object]]) -> dict[str, object]:
        from pydis.plugins.llm import ResponseAccumulator
        if not isinstance(generation_id, str) or not generation_id:
            raise ValueError('generation id must be nonempty')
        records = list(stream)
        ResponseAccumulator.validate(records)
        return {'generation_id': generation_id, 'stream': records}

    @classmethod
    def parse(cls, data: dict[str, object], **envelope: object) -> 'AssistantAttemptEvent':
        return cls(stream=data.pop('stream'), **data, **envelope)

    @property
    def generation_id(self) -> str:
        return self.data['generation_id']

    @property
    def stream(self) -> tuple[Mapping[str, object], ...]:
        return self.data['stream']


class AssistantMessageEvent(MessageEvent):
    """Committed response items plus the stream and outcome that produced them."""

    __slots__ = ()

    def __init__(
        self, *, items: tuple[ConversationItem, ...], model: str, generation_id: str,
        stream: Iterable[Mapping[str, object]] = (), finish: 'ResponseFinished | None' = None,
        usage: 'TokenUsage | None' = None, interrupted: bool = False, provider: str | None = None,
        id: str | None = None, turn: int | None = None, step: int | None = None,
        seq: int = 0, time: int | None = None,
    ) -> None:
        from pydis.plugins.llm import ResponseFinished, TokenUsage
        finish = ResponseFinished() if finish is None else finish
        if not isinstance(finish, ResponseFinished) or usage is not None and not isinstance(usage, TokenUsage):
            raise TypeError('finish/usage must be typed response metadata')
        if type(interrupted) is not bool or (finish.reason == 'aborted') != interrupted:
            raise ValueError('aborted messages must be marked interrupted')
        source = {'kind': 'model', 'model': model}
        if provider is not None:
            source['provider'] = provider
        items = tuple(ConversationItem.parse(item) for item in items)
        message = self.message('assistant', items, source, uuid4().hex if id is None else id)
        if finish.reason == 'error':
            raise ValueError('failed generations belong in AssistantAttemptEvent')
        if finish.reason == 'max-tokens' and any(isinstance(item, FunctionCall) for item in items):
            raise ValueError('token-limited messages cannot contain tool calls')
        if interrupted:
            if not items or any(not isinstance(item, (Message, Reasoning)) for item in items):
                raise ValueError('interrupted messages require a safe visible prefix')
            for item in items:
                if not (item.content if isinstance(item, Message) else item.content + item.summary).strip():
                    raise ValueError('interrupted items must contain visible content')
                if isinstance(item, Reasoning) and (item.id is not None or item.encrypted_content is not None):
                    raise ValueError('interrupted reasoning cannot carry opaque replay data')
        data = {**self.position(turn, step), **AssistantAttemptEvent.attempt(generation_id, stream),
                'message': message, 'finish': asdict(finish)}
        if usage is not None:
            data['usage'] = asdict(usage)
        if interrupted:
            data['interrupted'] = True
        SessionEvent.__init__(self, 'assistant/message', data, seq=seq, time=time)
        object.__setattr__(self, '_items_cache', items)

    @classmethod
    def parse(cls, data: dict[str, object], **envelope: object) -> 'AssistantMessageEvent':
        from pydis.plugins.llm import ResponseFinished, TokenUsage
        message = cls.message(**data.pop('message'))
        if message['role'] != 'assistant':
            raise ValueError('expected assistant message')
        return cls(items=message['items'], id=message['id'], model=message['source']['model'],
                   provider=message['source'].get('provider'), stream=data.pop('stream'), finish=ResponseFinished(**data.pop('finish')),
                   usage=TokenUsage(**data.pop('usage')) if 'usage' in data else None, **data, **envelope)

    @property
    def generation_id(self) -> str:
        return self.data['generation_id']

    @property
    def stream(self) -> tuple[Mapping[str, object], ...]:
        return self.data['stream']

    @property
    def finish(self) -> 'ResponseFinished':
        from pydis.plugins.llm import ResponseFinished
        return ResponseFinished(**self.data['finish'])

    @property
    def usage(self) -> 'TokenUsage | None':
        from pydis.plugins.llm import TokenUsage
        return TokenUsage(**self.data['usage']) if 'usage' in self.data else None

    @property
    def interrupted(self) -> bool:
        return self.data.get('interrupted', False)
