"""One admitted call, its owned task, and its ordered history commit."""
from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable
from typing import TYPE_CHECKING

from pydis.core import Effect
from pydis.plugins.sessions import FunctionCall, ToolCallEvent, ToolResultEvent
from .types import ToolDefinition, ToolResult

if TYPE_CHECKING:
    from .batch import ToolBatch
    from .runtime import Registration


class ToolExecution:
    def __init__(self, batch: ToolBatch, call: FunctionCall) -> None:
        self.batch = batch
        self.call = call
        self.entry: Registration[ToolDefinition] | None = None
        self.task: asyncio.Task[None] | None = None
        self.cleanup: Effect | None = None
        self.call_event: ToolCallEvent | None = None
        self.result: ToolResult | None = None
        self.error: BaseException | None = None
        self.invoked = False
        self.committed = False
        self.remove = lambda: None

    def observe(self, name: str, *args: object) -> None:
        tools = self.batch.tools
        try:
            tools.ctx.events.observe(name, *args, filter=lambda ctx:
                ctx._isolate.get('tools') is tools.ctx._isolate.get('tools'))
        except Exception:
            logging.getLogger(__name__).exception('Tool observation failed')

    def record_call(self) -> None:
        session, assistant = self.batch.session, self.batch.assistant
        if self.call_event is None and session is not None and session.active():
            self.call_event = session.append(ToolCallEvent(call=self.call,
                assistant_seq=assistant.seq if assistant is not None else None, **self.batch.position))

    def start(self) -> None:
        """Admit in request order; resolve registrations only when starting."""
        self.entry = self.batch.tools._definitions.get(self.call.name)
        self.task = asyncio.create_task(self.dispatch())
        self.cleanup = self.batch.tools.ctx.effect(lambda: self.cancel,
            label=f'tools.execute({self.call.name!r})')
        if self.entry is not None:
            self.remove = self.entry.calls.add(self.cleanup)
        self.record_call()
        self.observe('tools/call', self.call, self.batch.session)

    async def dispatch(self) -> None:
        try:
            await asyncio.sleep(0)  # Synchronous admission observers may cancel.
            if self.entry is None:
                result = ToolResult(self.call.call_id, f'Unknown tool: {self.call.name}', error=True)
            else:
                if self.batch.session is not None:
                    await self.batch.tools.ctx.serial('tools/execute', self.call, self.batch.session)
                await self.batch.checkpoint()
                if self.entry.closed or (self.batch.session is not None and not self.batch.session.active()):
                    raise asyncio.CancelledError()
                self.invoked = True
                result = await self.batch.executor.value.execute(self.entry.value, self.call)
            if not isinstance(result, ToolResult) or result.call_id != self.call.call_id:
                raise TypeError('executor must return a ToolResult matching the call_id')
            current = asyncio.current_task()
            if (self.entry is not None and self.entry.closed) or self.batch.executor.closed or (current and current.cancelling()):
                raise asyncio.CancelledError()
            self.result = result
        except BaseException as error:
            self.error = error

    def cancel(self) -> Awaitable[None]:
        task = self.task
        if task is not None and not task.done() and not task.cancelling():
            task.cancel()

        async def join() -> None:
            if task is not None:
                await asyncio.gather(task, return_exceptions=True)

        return join()

    def failure(self) -> BaseException | None:
        if self.task is not None and self.task.cancelled():
            return asyncio.CancelledError()
        return self.error

    def commit(self) -> ToolResult:
        """Record once, after preceding calls; skipped calls receive abort results."""
        error = self.failure()
        cancelled = isinstance(error, asyncio.CancelledError) or self.task is None
        result = self.result or ToolResult(self.call.call_id,
            'Tool execution cancelled' if cancelled else f'{type(error).__name__}: {error}', error=True)
        if self.committed:
            return result
        self.committed = True  # Do not retry a failed append/observer during recovery.
        self.record_call()
        session = self.batch.session
        if session is not None and session.active():
            assert self.call_event is not None
            session.append(ToolResultEvent(call_seq=self.call_event.seq, call_id=result.call_id,
                output=result.output, is_error=result.error,
                error={'name': 'AbortError', 'code': 'ABORTED' if self.invoked else 'ABORTED_BEFORE_DISPATCH'} if cancelled else None,
                **self.batch.position))
        if self.task is not None:
            self.observe('tools/result', self.call, result, session)
        return result

    async def release(self) -> None:
        if self.cleanup is not None:
            self.cleanup.close()
            await self.cleanup.closed()
        self.remove()
