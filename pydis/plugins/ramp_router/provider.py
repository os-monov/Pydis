"""Ramp Router Responses API plugin."""
from pydis.plugins.llm.responses.provider import ResponsesError, ResponsesProvider
from .settings import RampRouterSettings


class RampRouterError(ResponsesError):
    """A Ramp Router transport or response error without credential details."""


class RampRouter(ResponsesProvider):
    Settings = RampRouterSettings
    name = 'Ramp Router'
    endpoint = 'https://api.router.com/v1/responses'
    Error = RampRouterError
