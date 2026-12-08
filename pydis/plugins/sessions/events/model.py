"""Durable selection of a provider and model for future turns."""
from .base import SessionEvent
from ..model import ModelSelection


class ModelSelectedEvent(SessionEvent):
    __slots__ = ()

    def __init__(self, *, provider: str, model: str, seq: int = 0, time: int | None = None) -> None:
        selection = ModelSelection(provider, model)
        super().__init__('model/selected', {'provider': selection.provider, 'model': selection.model},
                         seq=seq, time=time)

    @property
    def selection(self) -> ModelSelection:
        return ModelSelection(self.data['provider'], self.data['model'])

    @classmethod
    def parse(cls, data: dict[str, object], *, seq: int, time: int | None = None) -> 'ModelSelectedEvent':
        if set(data) != {'provider', 'model'}:
            raise ValueError('model selection requires exactly provider and model')
        return cls(provider=data['provider'], model=data['model'], seq=seq, time=time)
