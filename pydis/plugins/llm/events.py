"""Durable snapshots of effective LLM request configuration."""
from collections.abc import Mapping
from typing import Literal, Self, cast

from pydis.plugins.events.event import JsonValue

from pydis.plugins.sessions.events.base import SessionEvent
from .config import RequestConfig

RequestConfigReason = Literal['initial', 'change']


class RequestConfigEvent(SessionEvent):
    __slots__ = ('_config',)
    _config: RequestConfig
    data: Mapping[str, JsonValue]

    def __init__(self, config: RequestConfig, *, reason: RequestConfigReason,
                 seq: int = 0, time: int | None = None) -> None:
        if type(config) is not RequestConfig:
            raise TypeError('expected RequestConfig')
        if reason not in ('initial', 'change'):
            raise ValueError('invalid request config reason')
        data: dict[str, object] = {'config': config.to_dict(), 'reason': reason}
        super().__init__('request/config', data, seq=seq, time=time)
        object.__setattr__(self, '_config', config)

    @property
    def config(self) -> RequestConfig:
        return self._config

    @property
    def reason(self) -> RequestConfigReason:
        return cast(RequestConfigReason, self.data['reason'])

    @classmethod
    def parse(cls, data: dict[str, object], *, seq: int = 0, time: int | None = None) -> Self:
        if set(data) != {'config', 'reason'}:
            raise ValueError('invalid request config event fields')
        return cls(RequestConfig.from_dict(data['config']), reason=cast(RequestConfigReason, data['reason']),
                   seq=seq, time=time)
