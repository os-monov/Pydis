"""Caller-owned tool registrations and dispatch through an installed executor."""
from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Iterable
from dataclasses import dataclass, field
from typing import Generic, TypeVar, overload

from pydis.core import Context, Effect, Service
from pydis.core.effects import Effects
from pydis.plugins.sessions import FunctionCall, Session, AssistantMessageEvent
from pydis.plugins.llm.schema import ToolSchema
from .types import ToolDefinition, ToolExecutor, ToolResult
from .settings import ToolsSettings
from .batch import ToolBatch

T = TypeVar('T')


@dataclass
class Registration(Generic[T]):
    """A definition or executor and the calls that must settle when it unloads."""

    value: T
    calls: Effects = field(default_factory=Effects)
    closed: bool = False

    def close(self) -> Awaitable[None]:
        self.closed = True
        self.calls.close()
        return self.calls.aclose()


class Executor:
    """Shared executor selection, with a caller-bound Tools view for ownership.

    Bound holders share registration state. Their Tools reference stays local,
    so set() attaches cleanup to the calling plugin's Fiber.
    """

    __slots__ = ('_tools', '__dict__')

    def __init__(self, tools: Tools) -> None:
        self._tools = tools
        self._registration: Registration[ToolExecutor] | None = None
        self._closed = False
        self._registrations = Effects()

    def bind(self, tools: Tools) -> Executor:
        bound = object.__new__(type(self))
        bound.__dict__ = self.__dict__
        bound._tools = tools
        return bound

    def registration(self) -> Registration[ToolExecutor]:
        """Capture the selected registration, including its active-call ownership."""
        self._tools.active()
        if self._registration is None:
            raise RuntimeError('install ToolCalls to execute or describe tools')
        return self._registration

    def get(self) -> ToolExecutor:
        """Return the installed implementation, or raise when none is available."""
        return self.registration().value

    def set(self, implementation: ToolExecutor) -> Effect:
        """Install one strategy; unload it before installing a replacement."""
        self._tools.active()
        if self._closed:
            raise RuntimeError('executor is closed')
        if self._registration is not None:
            raise ValueError('a tool executor is already installed')
        if not all(callable(getattr(implementation, method, None)) for method in ('describe', 'execute')):
            raise TypeError('executor must implement describe and execute')
        entry = Registration(implementation)
        self._registration = entry

        def remove() -> Awaitable[None]:
            if self._registration is entry:
                self._registration = None
            pending = entry.close()

            async def join() -> None:
                try:
                    await pending
                finally:
                    discard()

            return join()

        cleanup = self._tools.ctx.effect(lambda: remove, label='tools.executor.set()')
        discard = self._registrations.add(cleanup)
        return cleanup

    def close(self) -> Awaitable[None]:
        """Remove the selected executor and join current and retiring calls."""
        self._closed = True
        self._registrations.close()
        return self._registrations.aclose()


class Tools(Service):
    """Shared registry; bound service views retain the calling Fiber's ownership."""

    provide = 'tools'
    Settings = ToolsSettings

    def __init__(self, ctx: Context, settings: ToolsSettings) -> None:
        self.settings = settings
        self._definitions: dict[str, Registration[ToolDefinition]] = {}
        self._executor = Executor(self)
        self._registrations = Effects()
        self._closed = False
        super().__init__(ctx)
        ctx.effect(lambda: self.close, label='tools.close()')

    @property
    def executor(self) -> Executor:
        """Return shared executor selection bound to this service view's caller."""
        return self._executor.bind(self)

    def active(self) -> None:
        self.ctx.fiber.active(raise_=True)
        if self._closed:
            raise RuntimeError('tools service is closed')

    def register(self, definition: ToolDefinition) -> Effect:
        """Register a unique name; owner cleanup cancels and joins its active calls."""
        self.active()
        if not isinstance(definition, ToolDefinition):
            raise TypeError('expected ToolDefinition')
        if definition.name in self._definitions:
            raise ValueError(f'tool {definition.name!r} is already registered')
        entry = Registration(definition)
        self._definitions[definition.name] = entry

        def remove() -> Awaitable[None]:
            if self._definitions.get(definition.name) is entry:
                del self._definitions[definition.name]
            pending = entry.close()

            async def join() -> None:
                try:
                    await pending
                finally:
                    discard()

            return join()

        cleanup = self.ctx.effect(lambda: remove, label=f'tools.register({definition.name!r})')
        discard = self._registrations.add(cleanup)
        return cleanup

    def definitions(self) -> tuple[ToolDefinition, ...]:
        self.active()
        return tuple(entry.value for entry in self._definitions.values())

    def describe(self) -> tuple[ToolSchema, ...]:
        self.active()
        return self.executor.get().describe(self.definitions())

    @overload
    async def execute(self, call: FunctionCall, *, session: Session | None = None,
                      assistant: AssistantMessageEvent | None = None) -> ToolResult: ...

    @overload
    async def execute(self, call: Iterable[FunctionCall], *, session: Session | None = None,
                      assistant: AssistantMessageEvent | None = None) -> tuple[ToolResult, ...]: ...

    async def execute(
        self, call: FunctionCall | Iterable[FunctionCall], *, session: Session | None = None,
        assistant: AssistantMessageEvent | None = None,
    ) -> ToolResult | tuple[ToolResult, ...]:
        """Execute one call or an ordered batch, joining owned work on cancellation.

        Scheduling overlaps only explicitly concurrent tools within this batch.
        Exclusive tools form barriers; durable results retain request order.
        Independent batches are not globally serialized.
        """
        self.active()
        single = isinstance(call, FunctionCall)
        calls = (call,) if single else tuple(call)
        if any(not isinstance(item, FunctionCall) for item in calls):
            raise TypeError('expected FunctionCall')
        if len({item.call_id for item in calls}) != len(calls):
            raise ValueError('duplicate call_id in tool batch')
        if session is not None:
            if not isinstance(session, Session) or self.ctx.sessions.get(session.id) is not session or not session.active():
                raise ValueError('tool execution requires a live session in the caller context')
        if assistant is not None:
            if (not isinstance(assistant, AssistantMessageEvent) or session is None
                    or assistant.seq >= session.seq or session.events[assistant.seq] is not assistant):
                raise ValueError('assistant must be a committed response in this session')
            if any(item not in assistant.items for item in calls):
                raise ValueError('tool call does not belong to the assistant response')
        batch = ToolBatch(self, calls, session, assistant)
        task = asyncio.create_task(batch.run())

        def cancel() -> Awaitable[None]:
            if not task.done() and not task.cancelling():
                task.cancel()

            async def join() -> None:
                await asyncio.gather(task, return_exceptions=True)

            return join()

        cleanup = self.ctx.effect(lambda: cancel, label='tools.execute()')
        remove = batch.executor.calls.add(cleanup)
        try:
            results = await asyncio.shield(task)
            if batch.executor.closed or not self.ctx.fiber.active():
                raise asyncio.CancelledError()
            return results[0] if single else results
        finally:
            cleanup.close()
            await cleanup.closed()
            remove()

    def close(self) -> Awaitable[None]:
        """Reject new work and close all registrations, including external owners'."""
        self._closed = True
        executor = self._executor.close()
        self._registrations.close()

        async def join() -> None:
            await asyncio.gather(executor, self._registrations.aclose())

        return join()
