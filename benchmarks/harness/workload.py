"""Representation adapters for the single source-generated fixture; no random data."""
from __future__ import annotations

import hashlib
import json
from collections.abc import Iterable

from pydis.plugins.llm import (ItemStarted, ItemFinished, TextDelta, ReasoningDelta,
    ToolArgumentsDelta, TokenUsage, ResponseFinished, ResponseAccumulator, LlmResponse)
from pydis.plugins.sessions import (Message, Reasoning, FunctionCall, FunctionCallOutput,
    MessageEvent, AssistantMessageEvent, ToolCallEvent, ToolResultEvent, SessionEvent)


def digest(value: object) -> str:
    return hashlib.sha256(json.dumps(value, ensure_ascii=False, separators=(',', ':')).encode()).hexdigest()


def item(block: dict, role: str = 'assistant'):
    match block['type']:
        case 'text': return Message(role, block['text'])
        case 'reasoning': return Reasoning(block['text'])
        case 'tool-call': return FunctionCall(block['id'], block['name'], block['arguments'])
        case _: raise ValueError(f'Unsupported block: {block}')


def normalized(items: Iterable) -> list:
    result = []
    for value in items:
        match value:
            case Message(): result.append(['text', value.role, value.content])
            case Reasoning(): result.append(['reasoning', value.content])
            case FunctionCall(): result.append(['call', value.call_id, value.name, value.arguments])
            case FunctionCallOutput(): result.append(['result', value.call_id, value.output])
            case _: raise ValueError(f'Unsupported item: {value}')
    return result


def update(chunk: dict):
    kind = chunk['type']
    index = chunk.get('index', 0)
    identity = f'item-{index}'
    match kind:
        case 'block-start': return ItemStarted(identity, index, {'text':'message', 'reasoning':'reasoning', 'tool-call':'function_call'}[chunk['blockType']])
        case 'block-end': return ItemFinished(identity, index, item(chunk['block']))
        case 'text-delta': return TextDelta(identity, index, chunk['text'])
        case 'reasoning-delta': return ReasoningDelta(identity, index, chunk['text'])
        case 'tool-call-delta': return ToolArgumentsDelta(identity, index, chunk['argumentsDelta'], chunk['id'], chunk['name'])
        case 'usage': return TokenUsage(chunk['usage']['inputTokens'], chunk['usage']['outputTokens'])
        case 'finish': return ResponseFinished(chunk['reason']['kind'])
        case _: raise ValueError(f'Unsupported chunk: {kind}')


def history(fixture: dict) -> list[SessionEvent]:
    """Translate envelopes and streams, preserving IDs, timestamps and tool links."""
    events = []
    assistant = None
    for raw in fixture['history']:
        kind, data = raw['type'], raw['data']
        envelope = {'seq':raw['seq'], 'time':raw['time']}
        position = {key:data[key] for key in ('turn', 'step') if key in data}
        if kind == 'assistant/message':
            accumulator = ResponseAccumulator()
            for record in fixture['streams'][str(raw['seq'])]:
                accumulator.push(update(record['chunk']), time=record['time'])
            response = accumulator.response()
            expected = tuple(item(block) for block in data['message']['content'])
            if response.output != expected:
                raise ValueError('Translated history stream changed its response')
            event = AssistantMessageEvent(items=expected, id=data['message']['id'], generation_id=data['message']['id'],
                provider='bench', model='bench', stream=accumulator.snapshot(), usage=response.usage, finish=response.finish, **position, **envelope)
            assistant = event.seq
        elif kind in ('user/message', 'system/message'):
            message = data if kind == 'user/message' else data['message']
            event = MessageEvent(role=message['role'], items=tuple(item(b, message['role']) for b in message['content']),
                id=message['id'], **position, **envelope)
        elif kind == 'tool/call':
            event = ToolCallEvent(call=FunctionCall(data['callId'], data['name'], data['arguments']), assistant_seq=assistant, **position, **envelope)
        elif kind == 'tool/result':
            message = data['message']
            event = ToolResultEvent(call_seq=raw['sourceEventSeqs'][0], call_id=message['toolCallId'],
                output=message['content'][0]['text'], id=message['id'], is_error=message['isError'], **position, **envelope)
        else:
            event = SessionEvent(kind, data, **envelope)
        events.append(event)
    return events


class ScriptedProvider:
    """Emit the fixture's exact chunk boundaries without retaining request objects."""

    def __init__(self, script: dict, *, verify: bool = False) -> None:
        self.replies = [(tuple(update(c) for c in reply['chunks']), LlmResponse(
            tuple(item(b) for b in reply['content']), TokenUsage(10000, 100),
            ResponseFinished(reply['chunks'][-1]['reason']['kind']))) for reply in script['replies']]
        self.count = 0
        self.requests = []
        self.verify = verify

    async def generate(self, request):
        if self.verify:
            values = normalized(request.input)
            self.requests.append({'model':request.model, 'system':request.instructions,
                'items':digest(values), 'count':len(values), 'tools':[tool.to_dict() for tool in request.tools]})
        updates, response = self.replies[self.count]
        self.count += 1
        for value in updates:
            if request.on_update:
                request.on_update(value)
        return response


def signature(value) -> list:
    """Same semantic stream record on both APIs; live wall-clock times are excluded."""
    match value:
        case ItemStarted(): return ['start', value.output_index, {'message':'text', 'reasoning':'reasoning', 'function_call':'tool-call'}[value.kind]]
        case ItemFinished(): return ['end', value.output_index, *normalized((value.item,))[0]]
        case ReasoningDelta(): return ['reasoning-delta', value.output_index, value.text]
        case TextDelta(): return ['text-delta', value.output_index, value.text]
        case ToolArgumentsDelta(): return ['tool-call-delta', value.output_index, value.call_id, value.name, value.text]
        case TokenUsage(): return ['usage', value.input_tokens, value.output_tokens]
        case ResponseFinished(): return ['finish', value.reason]
        case _: raise ValueError(f'Unsupported update: {value}')
