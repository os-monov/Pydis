# Session titles

`SessionTitle` is an optional plugin requiring Sessions and Loops. It generates
a fallback from the first human message during `loop/context`, before the
request durability barrier, independently of plugin registration order.

```python
from pydis.plugins import SessionTitle

builder.plugin(SessionTitle)
# After building the configured harness and creating a session:
await session.run("Read the project files and explain the architecture")
assert session.title == "Read the project files and"
```

The generator takes the first five whitespace-separated words and truncates to
40 UTF-8 bytes without splitting a character. It makes no model call. Any
existing title, including an empty one, suppresses fallback generation.
Runtime-context messages are excluded when choosing the first human message.

Sessions owns title storage and reading even when the generator is absent:

```python
from pydis.plugins.sessions import SessionTitleEvent

event = session.events.latest(type="session/title")  # SessionTitleEvent | None
title = session.title                              # str | None
```

The typed event contains `title`, `message_seqs` and fallback source attribution.
Its wire fields are `title`, `messageSeqs`, and `source: {kind: "fallback"}`.
Message references must identify earlier user-message events; validation applies
both on append and replay. The recorded title survives persistence restore.
