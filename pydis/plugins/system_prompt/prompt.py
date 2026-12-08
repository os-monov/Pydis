"""The initial static-section subset of system prompt assembly."""
from collections.abc import Awaitable
from dataclasses import dataclass
import math

from pydis.core import Context, Effect, Service
from pydis.core.effects import Effects


@dataclass(frozen=True)
class PromptSection:
    name: str
    text: str
    order: float = 0

    def __post_init__(self) -> None:
        if not isinstance(self.name, str) or not self.name:
            raise ValueError('section name must be a nonempty string')
        if not isinstance(self.text, str):
            raise TypeError('section text must be a string')
        if type(self.order) not in (int, float) or not math.isfinite(self.order):
            raise ValueError('section order must be a finite number')


class SystemPrompt(Service):
    """Collect static text sections; registering Fibers own their contributions."""

    provide = 'system_prompt'

    def __init__(self, ctx: Context) -> None:
        self._sections: dict[str, PromptSection] = {}
        self._registrations = Effects()
        self._closed = False
        super().__init__(ctx)
        ctx.effect(lambda: self.close, label='system_prompt.close()')

    def active(self) -> None:
        self.ctx.fiber.active(raise_=True)
        if self._closed:
            raise RuntimeError('system prompt is closed')

    def section(self, section: PromptSection) -> Effect:
        """Register a unique named contribution until its Effect or owner closes."""
        self.active()
        if not isinstance(section, PromptSection):
            raise TypeError('expected PromptSection')
        if section.name in self._sections:
            raise ValueError(f'prompt section {section.name!r} is already registered')
        self._sections[section.name] = section

        def remove() -> None:
            if self._sections.get(section.name) is section:
                del self._sections[section.name]
            discard()

        cleanup = self.ctx.effect(lambda: remove, label=f'system_prompt.section({section.name!r})')
        discard = self._registrations.add(cleanup)
        return cleanup

    def assemble(self) -> str:
        """Join nonempty sections with blank lines, ordered by number then name.

        Name ties use UTF-16 code units, matching the reference ordering even for
        non-BMP characters. Text is literal: no interpolation or trimming.
        """
        self.active()
        sections = sorted(self._sections.values(), key=lambda section: (
            section.order, section.name.encode('utf-16-be', errors='surrogatepass'),
        ))
        return '\n\n'.join(section.text for section in sections if section.text)

    def close(self) -> Awaitable[None]:
        """Remove all contributions, including registrations owned by other Fibers."""
        self._closed = True
        self._registrations.close()
        return self._registrations.aclose()
