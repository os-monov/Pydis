# Working-directory context

`WorkingDirectory` is an optional plugin requiring Sessions and Loops. Install
it on a configured agent harness and supply `cwd` in session creation metadata:

```python
from pydis.plugins import WorkingDirectory

builder.plugin(WorkingDirectory)
app = await builder.build()
session = app.sessions.create(
    "research", provider="configured-provider", model="configured-model",
    metadata={"cwd": "/workspace"},
)
await session.run("Explain this project")
```

Before each loop-built model request, `loop/context(session)` runs after system
prompt assembly and before request configuration and `llm/request`. The plugin
records a user-role `MessageEvent` with `source.kind="runtime-context"` and a
`working-directory:current` section. Its model-visible content is:

```text
<system-reminder>
The following information describes your current session:

Current working directory: "/workspace".
</system-reminder>
```

The latest recorded working-directory section suppresses identical repeats,
including after persistence restore. Other runtime-context sections do not
interfere with this check. Durability flushes this message before dispatch,
regardless of the two plugins' registration order.

Missing `cwd` produces no context message. A supplied value must be a nonempty
string without null bytes; invalid values fail before model dispatch. No path
existence check, normalization, process directory change, or tool configuration
is performed. The directory may describe a remote execution environment.

Session metadata, including the working directory, is immutable after creation. Without persistence, metadata and messages remain in memory.
With persistence, call `save(session)` before running, or use a loaded session.
