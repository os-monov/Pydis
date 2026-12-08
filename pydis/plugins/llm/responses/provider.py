"""Responses adapter with lifecycle-owned HTTP resources."""
import httpx

from pydis.core import Context, Effect
from pydis.plugins.llm import LlmRequest, LlmResponse, ResponseUpdate, ItemFinished, TokenUsage, ResponseFinished
from pydis.plugins.sessions import FunctionCall, Message, Reasoning
from .settings import ResponsesSettings
from .stream import ResponseStream, events


class ResponsesError(RuntimeError):
    """A transport, provider or unsupported-response failure (without raw payloads)."""


class ResponsesProvider:
    requirements = ('llm',)
    Settings = ResponsesSettings
    name: str
    endpoint: str
    Error = ResponsesError

    def __init__(self, ctx: Context, settings: ResponsesSettings) -> None:
        self.settings = settings
        self.client = httpx.AsyncClient(
            headers={'Authorization': f'Bearer {settings.api_key}'},
            timeout=settings.timeout,
        )
        self.registration: Effect | None = None
        ctx.effect(lambda: self.close, label=f'{settings.provider}.close()')
        self.registration = ctx.llm.register(settings.provider, self)

    async def generate(self, request: LlmRequest) -> LlmResponse:
        streaming = request.on_update is not None
        history = []
        for item in request.input:
            value = item.to_dict()
            if isinstance(item, Reasoning):
                # Source/model attribution is the next session-record slice. Until
                # then, do not replay opaque provider state without provenance.
                value.pop('encrypted_content', None)
                value.pop('id', None)
            history.append(value)
        payload = {
            'model': request.model,
            'input': history,
            'instructions': request.instructions,
            'tools': [tool.to_dict() for tool in request.tools],
            'stream': streaming,
            'store': False,
        }
        callback_error: Exception | None = None
        def publish(update: ResponseUpdate) -> None:
            nonlocal callback_error
            try:
                request.on_update(update)
            except Exception as error:
                callback_error = error
                raise

        try:
            async with self.client.stream('POST', self.endpoint, json=payload) as response:
                if not response.is_success:
                    raise self.Error(f'{self.name} returned HTTP {response.status_code}')
                if not streaming:
                    await response.aread()
                    return self.parse(response.json())
                # Some providers return a complete JSON response despite stream=true.
                if 'application/json' in response.headers.get('content-type', ''):
                    await response.aread()
                    return self.parse(response.json())
                accumulator = ResponseStream()
                ended: dict[int, ItemFinished] = {}
                async for event in events(response):
                    kind = event.get('type')
                    if kind in ('response.failed', 'error') or event.get('error'):
                        raise self.Error(f'{self.name} stream failed or was incomplete')
                    if kind in ('response.completed', 'response.incomplete'):
                        result = self.parse(event['response'])
                        accumulator.finish(event['response'])
                        if any(index >= len(event['response']['output']) for index in ended):
                            raise ValueError('completed item missing from final response')
                        # Completion snapshots also support delta-only provider streams.
                        for index, raw in enumerate(event['response']['output']):
                            if raw.get('type') == 'function_call' and result.finish.reason == 'max-tokens':
                                continue
                            item = self.parse_item(raw, limited=result.finish.reason == 'max-tokens')
                            end = ItemFinished(raw.get('id', f'output-{index}'), index, item)
                            if index in ended and ended[index] != end:
                                raise ValueError('completed item changed')
                            if index not in ended:
                                publish(end)
                        if result.usage is not None:
                            publish(result.usage)
                        publish(result.finish)
                        return result
                    if kind == 'response.output_item.done':
                        raw = event['item']
                        if raw.get('status', 'completed') != 'completed':
                            continue
                        item = self.parse_item(raw)
                        update = ItemFinished(raw['id'], event['output_index'], item)
                        previous = ended.setdefault(update.output_index, update)
                        if previous != update:
                            raise ValueError('completed item changed')
                    else:
                        update = accumulator.apply(event)
                    if update is not None:
                        publish(update)
                    elif kind not in (
                        'response.created', 'response.queued', 'response.in_progress',
                        'response.output_item.added', 'response.output_item.done',
                        'response.content_part.added', 'response.content_part.done',
                        'response.output_text.done', 'response.function_call_arguments.done',
                        'response.reasoning_text.done', 'response.reasoning_summary_text.done',
                        'response.reasoning_summary_part.added', 'response.reasoning_summary_part.done',
                    ):
                        raise self.Error(f'Unsupported {self.name} stream event')
                raise self.Error(f'{self.name} stream ended before completion')
        except httpx.HTTPError:
            raise self.Error(f'{self.name} request failed; check connectivity and timeout') from None
        except (ValueError, TypeError, KeyError, IndexError) as error:
            if error is callback_error:
                raise
            raise self.Error(f'{self.name} returned an invalid response') from None

    @classmethod
    def parse(cls, value: object) -> LlmResponse:
        """Accept text, reasoning and function output; never silently discard unsupported items."""
        details = value.get('incomplete_details') if isinstance(value, dict) else None
        limited = (isinstance(value, dict) and value.get('status') == 'incomplete'
                   and isinstance(details, dict) and details.get('reason') == 'max_output_tokens')
        if not isinstance(value, dict) or value.get('error') or (value.get('status') != 'completed' and not limited):
            raise cls.Error(f'{cls.name} response did not complete successfully')
        items = value.get('output')
        if not isinstance(items, list):
            raise ValueError('output must be an array')
        output = tuple(parsed for item in items if (parsed := cls.parse_item(item, limited=limited)) is not None)
        usage = value.get('usage')
        accounting = None
        if usage is not None:
            if not isinstance(usage, dict):
                raise ValueError('usage must be an object')
            inputs = usage.get('input_tokens_details', {})
            outputs = usage.get('output_tokens_details', {})
            if not isinstance(inputs, dict) or not isinstance(outputs, dict):
                raise ValueError('token details must be objects')
            cached, written = inputs.get('cached_tokens'), inputs.get('cache_write_tokens')
            # Validate counters before arithmetic (bool is not a token count).
            TokenUsage(usage['input_tokens'], usage['output_tokens'], usage.get('total_tokens'),
                       cached, written, outputs.get('reasoning_tokens'))
            total = usage.get('total_tokens')
            if total is None:
                total = usage['input_tokens'] + usage['output_tokens']
            elif total != usage['input_tokens'] + usage['output_tokens']:
                total = None
            accounting = TokenUsage(usage['input_tokens'] - (cached or 0) - (written or 0),
                                    usage['output_tokens'], total, cached, written, outputs.get('reasoning_tokens'))
        finish = ResponseFinished('max-tokens' if limited else 'tool-calls' if any(isinstance(item, FunctionCall) for item in output) else 'stop')
        return LlmResponse(tuple(output), accounting, finish)

    @classmethod
    def parse_item(cls, item: object, *, limited: bool = False) -> Message | Reasoning | FunctionCall | None:
        """Parse one final item for both item boundaries and complete responses."""
        if not isinstance(item, dict):
            raise ValueError('output item must be an object')
        if limited and item.get('type') == 'function_call':
            return None
        if item.get('status', 'completed') != 'completed' and not limited:
            raise cls.Error(f'{cls.name} output item is incomplete')
        if item.get('type') == 'function_call':
            return FunctionCall(item['call_id'], item['name'], item['arguments'])
        if item.get('type') == 'reasoning':
            return Reasoning.parse({key: item[key] for key in
                                    ('type', 'content', 'summary', 'id', 'encrypted_content') if key in item})
        if item.get('type') == 'message' and item.get('role') == 'assistant':
            content = item.get('content')
            if not isinstance(content, list):
                raise ValueError('message content must be an array')
            if any(not isinstance(part, dict) or part.get('type') != 'output_text'
                   or not isinstance(part.get('text'), str) for part in content):
                raise cls.Error(f'Unsupported {cls.name} message content')
            return Message('assistant', ''.join(part['text'] for part in content))
        raise cls.Error(f'Unsupported {cls.name} output item')

    async def close(self) -> None:
        """Join active requests before closing their HTTP connection pool."""
        try:
            if self.registration is not None:
                self.registration.close()
                await self.registration.closed()
        finally:
            await self.client.aclose()
