"""OpenRouter credentials and model selection."""
from pydis.plugins.llm.responses.settings import ResponsesSettings


class OpenRouterSettings(ResponsesSettings):
    provider = 'openrouter'
