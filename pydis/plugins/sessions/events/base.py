"""Session event envelopes and explicit deserialization of the supported vocabulary."""
from collections.abc import Mapping
from typing import Literal, TypeAlias
from pydis.plugins.events import Event
from pydis.codec import Payload

SessionEventType: TypeAlias = Literal[
    'turn/start', 'turn/end', 'step/start', 'step/end',
    'system/message', 'user/message', 'assistant/message', 'assistant/attempt',
    'tool/call', 'tool/result', 'model/selected', 'queue/append', 'queue/pop', 'request/config',
    'session/title',
    'session/end-seed', 'subagent/catalog', 'subagent/descriptor',
]


class SessionEvent(Event):
    """An immutable event; Session assigns its final sequence on append."""

    __slots__ = ()

    def __init__(self, type: str, data: object, *, seq: int = 0, time: int | None = None, source: str | None = None) -> None:
        envelope = Event.create(type, seq, data, time=time, source=source)
        Event.__init__(self, envelope.type, envelope.seq, envelope.time, envelope.data, source=envelope.source)

    @staticmethod
    def position(turn: int | None, step: int | None) -> dict[str, object]:
        if (turn is None) != (step is None):
            raise ValueError('turn and step must be supplied together')
        if turn is None:
            return {}
        if type(turn) is not int or type(step) is not int or turn <= 0 or step <= 0:
            raise ValueError('turn and step must be positive integers')
        return {'turn': turn, 'step': step}

    @property
    def turn(self) -> int | None:
        return self.data.get('turn')

    @property
    def step(self) -> int | None:
        return self.data.get('step')

    @classmethod
    def create(cls, type: str, seq: int, data: object, *, time: int | None = None, source: str | None = None) -> 'SessionEvent':
        from .message import MessageEvent
        from .model import ModelSelectedEvent
        from .assistant import AssistantMessageEvent, AssistantAttemptEvent
        from .tool import ToolCallEvent, ToolResultEvent

        if type in ('turn/start', 'turn/end', 'step/start', 'step/end'):
            return SessionEvent(type, data, seq=seq, time=time, source=source)
        if type in ('session/end-seed', 'subagent/catalog', 'subagent/descriptor'):
            from pydis.plugins.subagents.events import validate
            validate(type, data)
            return SessionEvent(type, data, seq=seq, time=time, source=source)
        kinds = {'model/selected': ModelSelectedEvent, 'system/message': MessageEvent, 'user/message': MessageEvent,
                 'assistant/message': AssistantMessageEvent, 'assistant/attempt': AssistantAttemptEvent,
                 'tool/call': ToolCallEvent, 'tool/result': ToolResultEvent}
        if type in ('queue/append', 'queue/pop'):
            from pydis.plugins.message_queue.events import QueueAppendEvent, QueuePopEvent
            kinds.update({'queue/append': QueueAppendEvent, 'queue/pop': QueuePopEvent})
        if type == 'request/config':
            from pydis.plugins.llm.events import RequestConfigEvent
            kinds['request/config'] = RequestConfigEvent
        if type == 'session/title':
            from .title import SessionTitleEvent
            kinds['session/title'] = SessionTitleEvent
        if type not in kinds:
            raise NotImplementedError(f'event type {type!r} is not implemented')
        if isinstance(data, Payload) and data.matches(type):
            # Rust checked the canonical payload; keep its lazily read fields.
            envelope = Event.create(type, seq, None, time=time, source=source)
            event = object.__new__(kinds[type])
            Event.__init__(event, envelope.type, envelope.seq, envelope.time, data, source=envelope.source)
            return event
        if Payload._accepts(type, data):
            # Only canonical shapes skip domain constructors and normalization.
            try:
                envelope = Event.create(type, seq, data, time=time, source=source)
            except (TypeError, ValueError):
                pass
            else:
                event = object.__new__(kinds[type])
                Event.__init__(event, envelope.type, envelope.seq, envelope.time, envelope.data, source=envelope.source)
                return event
        if not isinstance(data, Mapping):
            raise TypeError('event payload must be an object')
        try:
            event = kinds[type].parse(dict(data), seq=seq, time=time)
        except KeyError as error:
            raise ValueError(f'missing event field: {error.args[0]}') from error
        if event.type != type:
            raise ValueError('message role does not match its event')
        return event.update(seq=event.seq, time=event.time, source=source) if source is not None else event
