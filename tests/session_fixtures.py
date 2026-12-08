"""Build typed conversation histories for projection, replay and persistence tests."""
from uuid import uuid4
from pydis.plugins.sessions import (
    Session, SessionEvent, Message, ConversationItem, FunctionCall, FunctionCallOutput,
    MessageEvent, AssistantMessageEvent, ToolCallEvent, ToolResultEvent,
)


def append_item(session: Session, item: ConversationItem) -> SessionEvent:
    item = ConversationItem.parse(item)
    if isinstance(item, Message) and item.role in ('user', 'system'):
        event = MessageEvent(role=item.role, items=(item,))
    elif isinstance(item, FunctionCall):
        event = ToolCallEvent(call=item)
    elif isinstance(item, FunctionCallOutput):
        call = next(event for event in reversed(session.events)
                    if isinstance(event, ToolCallEvent) and event.call.call_id == item.call_id)
        event = ToolResultEvent(call_seq=call.seq, call_id=item.call_id, output=item.output)
    else:
        event = AssistantMessageEvent(items=(item,), model='fixture', generation_id=uuid4().hex)
    return session.append(event)
