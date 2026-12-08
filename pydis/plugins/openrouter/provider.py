"""OpenRouter Responses API plugin."""
from pydis.plugins.llm.responses.provider import ResponsesError, ResponsesProvider
from .settings import OpenRouterSettings


class OpenRouterError(ResponsesError):
    """A OpenRouter transport or response error without credential details."""


class OpenRouter(ResponsesProvider):
    Settings = OpenRouterSettings
    name = 'OpenRouter'
    endpoint = 'https://openrouter.ai/api/v1/responses'
    Error = OpenRouterError
