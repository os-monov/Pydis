"""Ramp Router credentials and model selection."""
from pydis.plugins.llm.responses.settings import ResponsesSettings


class RampRouterSettings(ResponsesSettings):
    provider = 'ramp-router'
