"""A headless harness definition shared by the CLI and Python applications."""
from pydis.harness import Harness
from pydis.plugins import LlmRuntime, Loops, Projection, Sessions, SystemPrompt, ToolCalls, Tools
from pydis.plugins.openrouter import OpenRouter, OpenRouterSettings


def default(settings: OpenRouterSettings) -> Harness:
    """Configure an in-memory harness; callers build it and own its lifetime."""
    return (Harness().plugin(Sessions).plugin(Projection).plugin(SystemPrompt)
            .plugin(Tools).plugin(ToolCalls).plugin(LlmRuntime)
            .plugin(OpenRouter, {'api_key': settings.api_key, 'model': settings.model,
                                 'timeout': settings.timeout}).plugin(Loops))
