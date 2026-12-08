"""Owned providers, replayable selection, and cancellable model calls."""
import asyncio
import inspect
from collections.abc import Awaitable, Callable, Iterable
from dataclasses import dataclass, field

from pydis.core import Context, Effect, Service
from pydis.plugins.sessions import ConversationItem, Session, ModelSelection, ModelSelectedEvent
from .schema import ToolSchema
from .updates import ResponseUpdate, UpdateCallback
from .types import LlmProvider, LlmRequest, LlmResponse


@dataclass
class ProviderRegistration:
    provider: LlmProvider
    tasks: set[asyncio.Task[LlmResponse]] = field(default_factory=set)
    cleanup: Effect | None = None
    closed: bool = False

    @staticmethod
    async def join(tasks: Iterable[asyncio.Task[LlmResponse]]) -> None:
        # Request awaiters observe provider errors; cleanup only joins completion.
        await asyncio.gather(*tasks, return_exceptions=True)


class LlmRuntime(Service):
    """Own named providers, session model selections, and cancellable calls."""

    provide = 'llm'

    def __init__(self, ctx: Context) -> None:
        self._providers: dict[str, ProviderRegistration] = {}
        self._closed = False
        super().__init__(ctx)
        ctx.effect(lambda: self.close, label='llm.close()')

    def register(self, name: str, provider: LlmProvider) -> Effect:
        """Own a unique provider name under the caller's Fiber.

        Closing the returned Effect removes the name, cancels active calls, and
        joins them. Provider-specific client resources remain the plugin's effects.
        """
        self.ctx.fiber.active(raise_=True)
        if self._closed:
            raise RuntimeError('LLM runtime is closed')
        if not isinstance(name, str) or not name.strip():
            raise ValueError('name must be a nonempty string')
        if name in self._providers:
            raise ValueError(f'name {name!r} is already registered')
        if not callable(getattr(provider, 'generate', None)):
            raise TypeError('provider must implement async generate(request)')
        entry = ProviderRegistration(provider)

        def register() -> Callable[[], Awaitable[None] | None]:
            self._providers[name] = entry

            def remove() -> Awaitable[None] | None:
                entry.closed = True
                if self._providers.get(name) is entry:
                    del self._providers[name]
                tasks = tuple(entry.tasks)
                for task in tasks:
                    if not task.done() and not task.cancelling():
                        task.cancel()
                if tasks:
                    return entry.join(tasks)
                return None

            return remove

        entry.cleanup = self.ctx.effect(register, label=f'llm.register({name!r})')
        return entry.cleanup

    def select(self, session: Session, *, provider: str, model: str) -> None:
        """Record a selection for future turns; no network call or credentials.

        The provider need not be installed yet. Execution resolves it later;
        replay likewise needs no provider. Active turns reject selection changes.
        """
        self.ctx.fiber.active(raise_=True)
        if self._closed:
            raise RuntimeError('LLM runtime is closed')
        sessions = self.ctx.get('sessions')
        if not isinstance(session, Session) or sessions is None or sessions.get(session.id) is not session:
            raise ValueError('selection requires a live session in the caller context')
        session.append(ModelSelectedEvent(provider=provider, model=model))

    async def generate(
        self, *, provider: str, model: str, input: Iterable[ConversationItem],
        instructions: str = '', tools: Iterable[ToolSchema] = (),
        on_update: UpdateCallback | None = None,
    ) -> LlmResponse:
        """Snapshot input, call the selected provider, and validate its response.

        Cancellation propagates to the provider. Caller/provider/runtime unload
        cancels and joins calls; providers must cooperate with cancellation.
        """
        self.ctx.fiber.active(raise_=True)
        if self._closed:
            raise RuntimeError('LLM runtime is closed')
        if on_update is not None and (not callable(on_update) or inspect.iscoroutinefunction(on_update)):
            raise TypeError('on_update must be a synchronous callback')
        ModelSelection(provider, model)
        entry = self._providers[provider]
        accepting = True

        def publish(update: ResponseUpdate) -> None:
            # A provider must publish on its request task, not a detached producer.
            if (not accepting or entry.closed or not self.ctx.fiber.active()
                    or asyncio.current_task() is not task or task.cancelling()):
                raise RuntimeError('generation is no longer accepting updates')
            if not isinstance(update, ResponseUpdate):
                raise TypeError('unsupported model update')
            result = on_update(update)
            if inspect.isawaitable(result):
                if inspect.iscoroutine(result):
                    result.close()
                raise TypeError('on_update must be synchronous')

        request = LlmRequest(model, input if isinstance(input, tuple) else tuple(input), instructions, tuple(tools),
                             publish if on_update is not None else None)

        async def execute() -> LlmResponse:
            nonlocal accepting
            try:
                response = await entry.provider.generate(request)
                if not isinstance(response, LlmResponse):
                    raise TypeError('provider must return LlmResponse')
                return LlmResponse(response.output, response.usage, response.finish)
            finally:
                accepting = False

        task = asyncio.create_task(execute())
        entry.tasks.add(task)

        def cancel() -> Awaitable[None]:
            if not task.done() and not task.cancelling():
                task.cancel()
            return entry.join((task,))

        try:
            cleanup = self.ctx.effect(lambda: cancel, label=f'llm.generate({model!r})')
        except BaseException:
            task.cancel()
            await entry.join((task,))
            entry.tasks.discard(task)
            raise
        try:
            # Owned cleanup cancels once; overlapping owners must not interrupt it.
            response = await asyncio.shield(task)
            caller = asyncio.current_task()
            if entry.closed or not self.ctx.fiber.active() or (caller is not None and caller.cancelling()):
                raise asyncio.CancelledError()
            return response
        finally:
            entry.tasks.discard(task)
            cleanup.close()
            await cleanup.closed()

    def close(self) -> Awaitable[None]:
        """Stop new requests and join every provider registration's cleanup."""
        self._closed = True
        registrations = tuple(entry.cleanup for entry in self._providers.values() if entry.cleanup is not None)
        for registration in registrations:
            registration.close()

        async def join() -> None:
            await asyncio.gather(*(registration.closed() for registration in registrations))

        return join()
