"""Local persistence plugins and their settings."""
from .jsonl import JsonlPersistence
from .settings import PersistenceSettings

__all__ = ['JsonlPersistence', 'PersistenceSettings']
