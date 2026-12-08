"""Direct function-call execution, installed as a lifecycle-owned strategy."""
import inspect

from pydis.core import Context
from pydis.plugins.sessions import FunctionCall
from pydis.plugins.llm.schema import ToolSchema
from .types import ToolDefinition, ToolResult


class ToolCalls:
    """Install direct execution. Failures are results; cancellation propagates."""

    requirements = ('tools',)

    def __init__(self, ctx: Context) -> None:
        ctx.tools.executor.set(self)

    def describe(self, definitions: tuple[ToolDefinition, ...]) -> tuple[ToolSchema, ...]:
        return tuple(definition.schema() for definition in definitions)

    async def execute(self, definition: ToolDefinition, call: FunctionCall) -> ToolResult:
        try:
            arguments = definition.arguments(call.arguments)
            output = definition.execute(arguments)
            if inspect.isawaitable(output):
                output = await output
            if not isinstance(output, str):
                raise TypeError('tool callback must return a string')
            return ToolResult(call.call_id, output)
        except Exception as error:
            return ToolResult(call.call_id, f'{type(error).__name__}: {error}', error=True)
