"""Session-owned history coordinated with caller-owned model/tool execution."""
import asyncio
import logging
from uuid import uuid4
from collections.abc import Awaitable
from dataclasses import dataclass
from typing import Literal, TYPE_CHECKING

from .generation import GenerationStarted, GenerationFinished, GenerationUpdate
from pydis.plugins.llm.events import RequestConfigEvent, RequestConfigReason
from pydis.plugins.llm.config import RequestConfig
from pydis.plugins.llm import LlmResponse, FinishReason, ResponseAccumulator, ResponseUpdate, ResponseFinished
from pydis.core import Context
from pydis.core.effects import Effects
from pydis.plugins.projections import ConversationView
from pydis.plugins.sessions import FunctionCall, Message, Session, ModelSelection, MessageEvent, AssistantMessageEvent, AssistantAttemptEvent


if TYPE_CHECKING:
    from .service import Loops


@dataclass(frozen=True)
class TurnResult:
    status: Literal['completed', 'step_limit', 'max_tokens']
    steps: int
    output: tuple[Message, ...]


class Loop:
    """One session's turn execution, shared across caller-bound views."""

    __slots__ = ('ctx', '__dict__')

    def __init__(self, ctx: Context, session: Session, provider: 'Loops') -> None:
        self.ctx = ctx
        self.session = session
        self.provider = provider
        self._task: asyncio.Task[TurnResult] | None = None
        self._effects = Effects()
        self._closed = False
        self._idle = asyncio.Event()
        self._idle.set()

    def bind(self, ctx: Context) -> 'Loop':
        """Share this session's execution state while preserving caller ownership."""
        bound = object.__new__(type(self))
        bound.__dict__ = self.__dict__
        bound.ctx = ctx
        return bound

    def cancel(self) -> Awaitable[None]:
        """Cancel and join this turn; another turn may run after it finishes."""
        task = self._task
        if task is not None and not task.done() and not task.cancelling():
            task.cancel()

        async def join() -> None:
            if task is not None:
                await asyncio.gather(task, return_exceptions=True)

        return join()

    def active(self) -> bool:
        """Whether an admitted turn or its cleanup is still running."""
        return not self._idle.is_set()

    def closed(self) -> bool:
        """Whether this loop has shut down and rejects new execution."""
        return self._closed

    async def idle(self) -> None:
        """Wait for the admitted turn and its cleanup, without canceling either."""
        while not self._idle.is_set():
            await self._idle.wait()

    def validate(self, message: str, *, max_steps: int) -> None:
        """Validate input/settings before either direct or queued admission."""
        self.ctx.fiber.active(raise_=True)
        if self.closed():
            raise RuntimeError('session loop is closed')
        if not isinstance(message, str):
            raise TypeError('message must be a string')
        if self.session.model is None:
            raise ValueError('configure a model selection before running the session')
        if type(max_steps) is not int or max_steps <= 0:
            raise ValueError('max_steps must be a positive integer')

    async def run(
        self, message: str, *, max_steps: int = 10, queued: str | None = None,
    ) -> TurnResult:
        """Append user input and run bounded model/tool continuation.

        Provider/contract failures raise after recording failure boundaries.
        Tool failures are model-visible results. Cancellation raises after work
        settles. Closed sessions cannot receive terminal records; unfinished
        persisted turns are rejected rather than silently retried.
        """
        session = self.session
        self.validate(message, max_steps=max_steps)
        if not isinstance(session, Session) or self.ctx.sessions.get(session.id) is not session or not session.active():
            raise ValueError('run requires a live session in the caller context')
        if self._task is not None and not self._task.done():
            raise RuntimeError('a turn is already running for this session')
        if session.turn is not None and session.turn.open:
            raise ValueError('session has an unfinished turn; recovery is required')
        if queued is not None:
            pending = self.ctx.message_queue.get(session).pending()
            if (not pending or pending[0].id != queued
                    or pending[0].message != message or pending[0].max_steps != max_steps):
                raise ValueError('queued turn must match the first pending input')
        turn = session.turn.number + 1 if session.turn else 1
        # Fail configuration checks before admitting a turn or spending user input.
        self.ctx.tools.executor.get()
        view = self.ctx.projection.view(session)
        if not isinstance(view, ConversationView):
            raise TypeError('agent loop requires the conversation projection')
        view.tools.validate()

        input_message = MessageEvent(role='user', id=queued, items=(Message('user', message),), turn=turn, step=1)
        task = asyncio.create_task(self.execute(input_message, selection=session.model, max_steps=max_steps, turn=turn))
        self._task = task
        self._idle.clear()

        # Capture this turn: a completed turn's disposer must never cancel a newer one.
        def cancel() -> Awaitable[None]:
            if not task.done() and not task.cancelling():
                task.cancel()

            async def join() -> None:
                await asyncio.gather(task, return_exceptions=True)

            return join()

        cleanup = self.ctx.effect(lambda: cancel, label=f'loop.run({session.id!r})')
        remove = self._effects.add(cleanup)
        try:
            # Own execution before notifying observers, which may close its owners.
            session.append('turn/start', {'turn': turn})
            if self.closed() or not session.active() or not self.ctx.fiber.active():
                raise asyncio.CancelledError()
            if queued is not None:
                from pydis.plugins.message_queue.events import QueuePopEvent
                session.append(QueuePopEvent([queued], reason='admitted', turn=turn))
            return await asyncio.shield(task)
        finally:
            cleanup.close()
            await cleanup.closed()
            remove()
            if self._task is task:
                if session.active() and session.turn is not None and session.turn.open and session.turn.number == turn:
                    session.append('turn/end', {'turn': turn, 'status': 'cancelled' if task.cancelled() else 'error', 'steps': 0})
                self._task = None
                self._idle.set()

    async def execute(
        self, message: MessageEvent, *, selection: ModelSelection, max_steps: int, turn: int,
    ) -> TurnResult:
        """Run an admitted turn; run() owns validation, exclusion and lifetime."""
        session = self.session
        status = 'error'
        step = 0
        output: tuple[Message, ...] = ()
        try:
            session.append(message)
            for step in range(1, max_steps + 1):
                await asyncio.sleep(0)
                if self.closed() or not session.active() or not self.ctx.fiber.active():
                    raise asyncio.CancelledError()
                await self.ctx.serial('loop/pre-step', session)
                current = asyncio.current_task()
                if self.closed() or not session.active() or not self.ctx.fiber.active() or (current and current.cancelling()):
                    raise asyncio.CancelledError()
                session.append('step/start', {'turn': turn, 'step': step})
                step_status = 'error'
                try:
                    response, assistant = await self.generate(selection, turn=turn, step=step)
                    calls = [item for item in response.output if isinstance(item, FunctionCall)]
                    output = tuple(item for item in response.output if isinstance(item, Message))
                    if calls:
                        await self.ctx.tools.execute(calls, session=session, assistant=assistant)
                    current = asyncio.current_task()
                    if current is not None and current.cancelling():
                        raise asyncio.CancelledError()
                    step_status = 'completed'
                except asyncio.CancelledError:
                    step_status = 'cancelled'
                    raise
                finally:
                    if session.active():
                        session.append('step/end', {'turn': turn, 'step': step, 'status': step_status})
                if response.finish.reason == 'max-tokens':
                    status = 'max_tokens'
                    return TurnResult('max_tokens', step, output)
                if not calls:
                    status = 'completed'
                    return TurnResult('completed', step, output)
            status = 'step_limit'
            return TurnResult('step_limit', step, output)
        except asyncio.CancelledError:
            status = 'cancelled'
            raise
        finally:
            if session.active():
                session.append('turn/end', {'turn': turn, 'status': status, 'steps': step})

    async def generate(self, selection: ModelSelection, *, turn: int, step: int) -> tuple[LlmResponse, AssistantMessageEvent]:
        """Commit output or an audit attempt before publishing generation completion."""
        generation_id = uuid4().hex
        accumulator = ResponseAccumulator()
        event: AssistantMessageEvent | AssistantAttemptEvent | None = None
        settling = False

        def publish(update: GenerationUpdate) -> None:
            try:
                self.ctx.events.observe('session/generation', self.session, generation_id, update,
                                        filter=self.ctx.sessions._matches)
            except Exception:
                logging.getLogger(__name__).exception('Generation observer failed')

        def receive(update: ResponseUpdate) -> None:
            nonlocal reason
            accumulator.push(update)
            if isinstance(update, ResponseFinished):
                reason = update.reason
            publish(update)

        def commit(response: LlmResponse | None, *, interrupted: bool = False) -> AssistantMessageEvent | AssistantAttemptEvent | None:
            nonlocal settling
            if not self.session.active():
                return None
            if response is None or interrupted and not response.output:
                outcome = AssistantAttemptEvent(turn=turn, step=step,
                    generation_id=generation_id, stream=accumulator.snapshot())
            else:
                outcome = AssistantMessageEvent(turn=turn, step=step, generation_id=generation_id,
                    items=response.output, model=selection.model, provider=selection.provider, stream=accumulator.snapshot(),
                    finish=response.finish, usage=response.usage, interrupted=interrupted)
            settling = True
            return self.session.append(outcome)

        status = 'failed'
        reason: FinishReason | None = None
        publish(GenerationStarted())
        try:
            prompt = self.ctx.system_prompt.assemble()
            items = (Message('system', prompt),) if prompt else ()
            previous = self.session.events.latest(type="system/message")
            if previous is None or previous.items != items:
                self.session.append(MessageEvent(role='system', items=items, turn=turn, step=step))
            await self.ctx.serial('loop/context', self.session)
            tools = self.ctx.tools.describe()
            config = RequestConfig(provider=selection.provider, model=selection.model,
                                   tools=tuple(tools))
            previous_config = self.session.events.latest(type='request/config')
            if previous_config is None or previous_config.config != config:
                config_reason: RequestConfigReason = 'initial' if previous_config is None else 'change'
                self.session.append(RequestConfigEvent(config, reason=config_reason))
            await self.ctx.serial('llm/request', self.session)
            current = asyncio.current_task()
            if self.closed() or not self.session.active() or not self.ctx.fiber.active() or (current and current.cancelling()):
                raise asyncio.CancelledError()
            response = await self.ctx.llm.generate(
                provider=selection.provider, model=selection.model, input=self.ctx.projection.view(self.session).items,
                tools=tools, on_update=receive,
            )
            reason = response.finish.reason
            current = asyncio.current_task()
            if (current is not None and current.cancelling()) or reason == 'aborted':
                raise asyncio.CancelledError()
            if reason == 'error':
                raise RuntimeError(response.finish.detail or 'model generation failed')
            calls = [item.call_id for item in response.output if isinstance(item, FunctionCall)]
            if len(set(calls)) != len(calls):
                raise ValueError('model returned duplicate call IDs')
            event = commit(response)
            if event is None:
                raise asyncio.CancelledError()
            assert isinstance(event, AssistantMessageEvent)
            status = 'completed'
            return response, event
        except asyncio.CancelledError:
            status, reason = 'cancelled', 'aborted'
            if event is None and not settling:
                event = commit(accumulator.response(interrupted=True), interrupted=True)
            raise
        except Exception:
            if event is None and not settling:
                event = commit(None)
            raise
        finally:
            publish(GenerationFinished(status, reason, event.seq if event is not None else None))

    def close(self) -> Awaitable[None]:
        """Reject new turns, cancel active turns, and join their work."""
        self._closed = True
        self._effects.close()
        return self._effects.aclose()
