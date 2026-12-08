"""Optional OpenRouter provider plugin."""
from .provider import OpenRouter, OpenRouterError
from .settings import OpenRouterSettings

__all__ = ['OpenRouter', 'OpenRouterError', 'OpenRouterSettings']
