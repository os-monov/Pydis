"""The model-facing conversation view of a session log."""
from collections.abc import Iterable

from pydis.plugins.events import Event
from pydis.plugins.sessions.messages import ConversationItems, FunctionCall, FunctionCallOutput
from pydis.plugins.sessions import ConversationItem, Message, MessageEvent, ToolCallEvent


class ConversationView:
    """Read typed message items; audit streams never produce duplicate history."""

    def __init__(self) -> None:
        # TODO: Consider a shared primitive for cached projections updated from only the unseen event-log tail.
        # Mutable accumulator plus a reusable, immutable model-input snapshot.
        self._items: list[ConversationItem] = []
        self._snapshot: tuple[ConversationItem, ...] | None = ConversationItems()
        self.tools = ToolHistory()

    @property
    def items(self) -> tuple[ConversationItem, ...]:
        if self._snapshot is None:
            self._snapshot = tuple.__new__(ConversationItems, self._items)
        return self._snapshot

    def apply(self, event: Event) -> None:
        if isinstance(event, MessageEvent):
            items = event.items
            self.tools.apply(items)
            if event.role == 'system':
                self._items = [*items, *(item for item in self._items
                    if not isinstance(item, Message) or item.role != 'system')]
                self._snapshot = None
            else:
                self._items.extend(items)
                self._snapshot = None
        elif isinstance(event, ToolCallEvent) and event.assistant_seq is None:
            # Linked requests already occur in their assistant message.
            self.tools.apply((event.call,))
            self._items.append(event.call)
            self._snapshot = None


class ToolHistory:
    """Recorded call/result pairing, not the registry of executable tools."""

    def __init__(self) -> None:
        self._pending: set[str] = set()
        self._error: str | None = None

    def apply(self, items: Iterable[ConversationItem]) -> None:
        for item in items:
            if isinstance(item, FunctionCall):
                if item.call_id in self._pending:
                    self._error = self._error or 'session has duplicate pending tool calls'
                self._pending.add(item.call_id)
            elif isinstance(item, FunctionCallOutput):
                if item.call_id not in self._pending:
                    self._error = self._error or 'session has an unmatched tool result'
                self._pending.discard(item.call_id)

    def validate(self) -> None:
        if self._error:
            raise ValueError(self._error)
        if self._pending:
            raise ValueError('session has unresolved tool calls; recovery is required')
