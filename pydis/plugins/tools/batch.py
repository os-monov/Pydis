"""Bounded rolling dispatch with exclusive barriers and ordered commits."""
from __future__ import annotations

import asyncio
import logging
from typing import TYPE_CHECKING

from pydis.plugins.sessions import AssistantMessageEvent, FunctionCall, Session
from .execution import ToolExecution
from .types import ToolResult

if TYPE_CHECKING:
    from .runtime import Tools


class ToolBatch:
    def __init__(self, tools: Tools, calls: tuple[FunctionCall, ...],
                 session: Session | None, assistant: AssistantMessageEvent | None) -> None:
        self.tools = tools
        self.executor = tools.executor.registration()
        self.session = session
        self.assistant = assistant
        self.position = {'turn': assistant.turn, 'step': assistant.step} if assistant is not None else {}
        self.calls = tuple(ToolExecution(self, call) for call in calls)

    async def checkpoint(self) -> None:
        """Deliver observer-requested cancellation before asynchronous recovery."""
        current = asyncio.current_task()
        if current and current.cancelling():
            await asyncio.sleep(0)
            raise asyncio.CancelledError()
        if self.executor.closed or not self.tools.ctx.fiber.active():
            raise asyncio.CancelledError()

    async def run(self) -> tuple[ToolResult, ...]:
        pending: dict[asyncio.Task[None], ToolExecution] = {}
        started = committed = 0
        exclusive = False
        limit = self.tools.settings.concurrent if self.tools.settings.scheduling else 1
        results: list[ToolResult] = []
        try:
            while committed < len(self.calls):
                await self.checkpoint()
                for task, call in tuple(pending.items()):
                    if task.done():
                        del pending[task]
                        if (error := call.failure()) is not None:
                            raise error
                while committed < started:
                    call = self.calls[committed]
                    assert call.task is not None
                    if not call.task.done():
                        break
                    results.append(call.commit())
                    committed += 1
                if not pending:
                    exclusive = False
                while started < len(self.calls) and len(pending) < limit and not exclusive:
                    await self.checkpoint()
                    call = self.calls[started]
                    entry = self.tools._definitions.get(call.call.name)
                    concurrent = self.tools.settings.scheduling and entry is not None and entry.value.concurrent
                    if not concurrent and pending:
                        break
                    call.start()
                    assert call.task is not None
                    pending[call.task] = call
                    started += 1
                    exclusive = not concurrent
                if pending:
                    await asyncio.wait(pending, return_when=asyncio.FIRST_COMPLETED)
            await self.checkpoint()
            return tuple(results)
        except BaseException:
            await asyncio.gather(*(call.cancel() for call in self.calls))
            for call in self.calls:
                try:
                    call.commit()
                except Exception:
                    logging.getLogger(__name__).exception('Failed to record tool recovery')
            raise
        finally:
            await asyncio.gather(*(call.release() for call in self.calls))
