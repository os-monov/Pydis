"""A small Textual client; execution and lifetime stay in the harness."""
import asyncio
from collections.abc import Callable
from uuid import uuid4
from dataclasses import dataclass, field

from textual import work
from textual.app import App, ComposeResult
from textual.binding import Binding
from textual.containers import VerticalScroll
from textual.message import Message as UiMessage
from textual.widgets import Input, Markdown, Static

from pydis.harness import Harness
from pydis.plugins.events import Event
from pydis.plugins.llm import TextDelta, ReasoningDelta, ToolArgumentsDelta
from pydis.plugins.loops import GenerationStarted, GenerationFinished, GenerationUpdate
from pydis.plugins.sessions import Session


class TranscriptEntry(UiMessage):
    def __init__(self, text: str, *, markdown: bool = False) -> None:
        super().__init__()
        self.text = text
        self.markdown = markdown


class GenerationEntry(UiMessage):
    def __init__(self, generation_id: str, update: GenerationUpdate) -> None:
        super().__init__()
        self.generation_id = generation_id
        self.update = update


@dataclass
class Preview:
    widget: Markdown | Static
    parts: dict[int, str] = field(default_factory=dict)
    label: str = 'Assistant'

    def render(self, suffix: str = '') -> None:
        text = ''.join(self.parts[index] for index in sorted(self.parts))
        if isinstance(self.widget, Markdown):
            self.widget.update(f'**{self.label}{suffix}**\n\n{text}')
        else:
            self.widget.update(f'Tool arguments{suffix}\n{text}')


class Playground(App):
    """Own one harness and session. Escape cancels a turn; Ctrl+Q closes everything."""

    TITLE = 'pydis'
    ENABLE_COMMAND_PALETTE = False
    CSS = '''
    Screen { background: #f5f5f0; color: #26332e; }
    #heading { height: 3; padding: 1 3 0 3; color: #53665d; }
    #transcript { height: 1fr; padding: 0 3; background: transparent; }
    #prompt { height: 3; margin: 0 3; background: #ffffff;
              border: round #b4c5bb; color: #26332e; }
    #prompt:focus { border: round #507561; }
    #status { height: 1; padding: 0 4; color: #53665d; }
    #hint { height: 2; padding: 0 4; color: #68796f; }
    Markdown { background: transparent; margin: 0 0 1 0; padding: 0; }
    #transcript > Static { margin-bottom: 1; color: #53665d; }
    '''
    BINDINGS = [
        Binding('escape', 'cancel', 'Cancel', priority=True),
        Binding('ctrl+q', 'quit', 'Quit', priority=True),
    ]

    def __init__(self, factory: Callable[[], Harness], *, model: str, provider: str = 'ramp-router') -> None:
        super().__init__()
        self.theme = 'textual-light'
        self.factory = factory
        self.model = model
        self.provider = provider
        self.harness: Harness | None = None
        self.session: Session | None = None
        self.busy = False
        self.previews: dict[tuple[str, str], Preview] = {}
        self.sub_title = f'default · {model}'

    def compose(self) -> ComposeResult:
        yield Static(f'pydis  /  default  /  {self.model}', id='heading', markup=False)
        yield VerticalScroll(id='transcript')
        yield Static('Starting…', id='status', markup=False)
        yield Input(placeholder='Message…', id='prompt')
        yield Static('Enter send   ·   Esc cancel   ·   Ctrl+Q quit', id='hint', markup=False)

    async def on_mount(self) -> None:
        self.harness = self.factory()
        try:
            await self.harness.build()
            self.session = self.harness.sessions.create(uuid4().hex, provider=self.provider, model=self.model)
            self.harness.ctx.on('session/event', self.record)
            self.harness.ctx.on('session/generation', self.generation)
            self.query_one('#status', Static).update('Ready')
            self.query_one('#prompt', Input).focus()
        except Exception as error:
            await self.harness.aclose()
            self.query_one('#status', Static).update(f'Could not start: {type(error).__name__}')

    def record(self, session: Session, event: Event) -> None:
        if session is not self.session:
            return
        if event.type in ('user/message', 'assistant/message', 'tool/result'):
            items = event.data['message']['items']
        else:
            return
        suffix = ' · Interrupted' if event.data.get('interrupted') else ''
        for data in items:
            if data['type'] == 'message':
                self.post_message(TranscriptEntry(f"**{'You' if data['role'] == 'user' else 'Assistant'}{suffix}**\n\n{data['content']}", markdown=True))
            elif data['type'] == 'reasoning':
                text = ''.join(part['text'] for part in (*data.get('content', ()), *data.get('summary', ())))
                if text:
                    self.post_message(TranscriptEntry(f'**Reasoning{suffix}**\n\n{text}', markdown=True))
            elif data['type'] == 'function_call':
                self.post_message(TranscriptEntry(f"Tool · {data['name']} ({data['call_id']})\n{data['arguments']}"))
            elif data['type'] == 'function_call_output':
                self.post_message(TranscriptEntry(f"Result · {data['call_id']}\n{data['output']}"))

    def generation(self, session: Session, generation_id: str, update: GenerationUpdate) -> None:
        if session is self.session:
            self.post_message(GenerationEntry(generation_id, update))

    async def on_generation_entry(self, entry: GenerationEntry) -> None:
        update = entry.update
        if isinstance(update, GenerationStarted):
            return
        transcript = self.query_one('#transcript', VerticalScroll)
        if isinstance(update, GenerationFinished):
            for key in tuple(self.previews):
                if key[0] != entry.generation_id:
                    continue
                preview = self.previews.pop(key)
                committed = (update.event_seq is not None and self.session is not None
                             and self.session.events[update.event_seq].type == 'assistant/message')
                if update.status == 'completed' or committed:
                    # Durable item notifications immediately replace these provisional rows.
                    await preview.widget.remove()
                else:
                    preview.render(' · Interrupted')
            return
        if not isinstance(update, (TextDelta, ToolArgumentsDelta)):
            return
        key = (entry.generation_id, update.item_id)
        preview = self.previews.get(key)
        if preview is None:
            widget = Markdown('') if isinstance(update, TextDelta) else Static('', markup=False)
            preview = self.previews[key] = Preview(widget, label='Reasoning' if isinstance(update, ReasoningDelta) else 'Assistant')
            await transcript.mount(widget)
        part = update.content_index if isinstance(update, TextDelta) else 0
        if isinstance(update, ReasoningDelta):
            part = part * 2 + int(update.summary)
        preview.parts[part] = preview.parts.get(part, '') + update.text
        preview.render()
        transcript.scroll_end(animate=False)

    async def on_transcript_entry(self, entry: TranscriptEntry) -> None:
        transcript = self.query_one('#transcript', VerticalScroll)
        widget = Markdown(entry.text) if entry.markdown else Static(entry.text, markup=False)
        await transcript.mount(widget)
        transcript.scroll_end(animate=False)

    def on_input_submitted(self, event: Input.Submitted) -> None:
        prompt = self.query_one('#prompt', Input)
        if self.busy or self.session is None or not prompt.value.strip():
            return
        text = prompt.value
        prompt.value = ''
        self.busy = True
        self.query_one('#status', Static).update('Running… · Esc to cancel')
        self.generate(text)

    @work
    async def generate(self, text: str) -> None:
        assert self.session is not None
        status = 'Ready'
        try:
            result = await self.session.run(text)
            if result.status == 'step_limit':
                status = 'Step limit reached'
        except asyncio.CancelledError:
            status = 'Cancelled'
        except Exception as error:
            # Provider payloads and exception details may contain credentials.
            status = f'Failed: {type(error).__name__}'
            self.post_message(TranscriptEntry(status))
        finally:
            self.busy = False
            self.query_one('#status', Static).update(status)

    async def action_cancel(self) -> None:
        if self.session is not None and self.busy:
            await self.session.loop.cancel()

    async def on_unmount(self) -> None:
        if self.harness is not None:
            await self.harness.aclose()
