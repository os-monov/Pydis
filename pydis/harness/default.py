"""A headless harness definition shared by the CLI and Python applications."""
from pydis.harness import Harness
from pydis.plugins import LlmRuntime, Loops, Projection, Sessions, SystemPrompt, ToolCalls, Tools
from pydis.plugins.openrouter import OpenRouter
from pydis.plugins.ramp_router import RampRouter
from pydis.plugins.llm.responses.settings import ResponsesSettings


def default(settings: ResponsesSettings) -> Harness:
    """Configure an in-memory harness; callers build it and own its lifetime."""
    provider = {'ramp-router': RampRouter, 'openrouter': OpenRouter}[settings.provider]
    return (Harness().plugin(Sessions).plugin(Projection).plugin(SystemPrompt)
            .plugin(Tools).plugin(ToolCalls).plugin(LlmRuntime)
            .plugin(provider, {'api_key': settings.api_key, 'model': settings.model,
                                 'timeout': settings.timeout}).plugin(Loops))
