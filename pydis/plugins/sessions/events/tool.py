"""Tool requests and terminal outcomes; execution belongs to the Tools plugin."""
from collections.abc import Mapping
from uuid import uuid4

from .base import SessionEvent
from .message import MessageEvent
from ..messages import FunctionCall, FunctionCallOutput


class ToolCallEvent(SessionEvent):
    """A dispatch request, optionally linked to an assistant response."""

    __slots__ = ('_call_cache',)

    def __init__(self, *, call: FunctionCall, assistant_seq: int | None = None,
                 turn: int | None = None, step: int | None = None, seq: int = 0, time: int | None = None) -> None:
        if not isinstance(call, FunctionCall):
            raise TypeError('expected FunctionCall')
        if assistant_seq is not None and (type(assistant_seq) is not int or assistant_seq < 0):
            raise ValueError('assistant_seq must be a nonnegative integer')
        data = {**self.position(turn, step), 'call_id': call.call_id, 'name': call.name, 'arguments': call.arguments}
        if assistant_seq is not None:
            data['assistant_seq'] = assistant_seq
        super().__init__('tool/call', data, seq=seq, time=time)
        object.__setattr__(self, '_call_cache', call if type(call) is FunctionCall else
                           FunctionCall(call.call_id, call.name, call.arguments))

    @classmethod
    def parse(cls, data: dict[str, object], **envelope: object) -> 'ToolCallEvent':
        return cls(call=FunctionCall(data.pop('call_id'), data.pop('name'), data.pop('arguments')), **data, **envelope)

    @property
    def call(self) -> FunctionCall:
        try:
            return self._call_cache
        except AttributeError:
            call = FunctionCall(self.data['call_id'], self.data['name'], self.data['arguments'])
            object.__setattr__(self, '_call_cache', call)
            return call

    @property
    def assistant_seq(self) -> int | None:
        return self.data.get('assistant_seq')


class ToolResultEvent(MessageEvent):
    """One terminal result linked to its dispatch request."""

    __slots__ = ()

    def __init__(self, *, call_seq: int, call_id: str, output: str, is_error: bool = False,
                 error: Mapping[str, str] | None = None, id: str | None = None,
                 turn: int | None = None, step: int | None = None, seq: int = 0, time: int | None = None) -> None:
        if type(call_seq) is not int or call_seq < 0:
            raise ValueError('call_seq must be a nonnegative integer')
        if type(is_error) is not bool:
            raise TypeError('is_error must be boolean')
        if error is not None and (not is_error or set(error) != {'name', 'code'}
                or any(not isinstance(value, str) or not value for value in error.values())):
            raise ValueError('invalid tool error identity')
        items = (FunctionCallOutput(call_id, output),)
        message = self.message('tool', items,
            {'kind': 'tool', 'call_id': call_id}, uuid4().hex if id is None else id)
        data = {**self.position(turn, step), 'message': message, 'call_seq': call_seq, 'is_error': is_error}
        if error is not None:
            data['error'] = dict(error)
        SessionEvent.__init__(self, 'tool/result', data, seq=seq, time=time)
        object.__setattr__(self, '_items_cache', items)

    @classmethod
    def parse(cls, data: dict[str, object], **envelope: object) -> 'ToolResultEvent':
        message = cls.message(**data.pop('message'))
        if message['role'] != 'tool':
            raise ValueError('expected tool message')
        return cls(id=message['id'], call_id=message['source']['call_id'],
                   output=message['items'][0]['output'], is_error=data.pop('is_error'), **data, **envelope)

    @property
    def call_seq(self) -> int:
        return self.data['call_seq']

    @property
    def call_id(self) -> str:
        return self.attribution['call_id']

    @property
    def output(self) -> str:
        return self.data['message']['items'][0]['output']

    @property
    def is_error(self) -> bool:
        return self.data['is_error']

    @property
    def error(self) -> Mapping[str, str] | None:
        return self.data.get('error')
