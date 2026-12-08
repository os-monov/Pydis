# Plugin settings

Configuration follows Python conventions. A plugin defines a settings type with
a synchronous `from_mapping()` class method. That method applies defaults,
parses fields and checks constraints, returning an instance or raising
`ValidationError` (a `ValueError` subclass).

`Settings` is a typing protocol, not a validation library. Implementing its
method is sufficient; inheriting from it is optional. Dataclass annotations
alone do not validate input. A plugin can implement its own rules or adapt a
Python validation library behind this method.

```python
from collections.abc import Mapping
from dataclasses import dataclass

from pydis.core import Config, ValidationError


@dataclass(frozen=True)
class ToolSettings:
    timeout: int = 30

    @classmethod
    def from_mapping(cls, values: Mapping[str, object]) -> "ToolSettings":
        unknown = values.keys() - {"timeout"}
        if unknown:
            raise ValidationError(f"Unknown settings: {sorted(unknown)}")
        timeout = values.get("timeout", 30)
        if type(timeout) is not int or timeout <= 0:
            raise ValidationError("timeout must be a positive integer")
        return cls(timeout=timeout)


config = Config(settings=ToolSettings, values={"timeout": 60})
settings = config.validate()  # ToolSettings(timeout=60)
print(settings.timeout)
```

The public terminology is consistently **settings**: `Settings` is the
contract, `ToolSettings` is the plugin's concrete type, and `settings=`
selects that type. `Config` pairs it with the raw input. Its generic return
type preserves the concrete settings type for type checkers.

Construction stores references without validating. Every `validate()` call
reads the current input again; no caching or replacement occurs. Implementations
must not mutate the supplied mapping. Exceptions propagate unchanged, including
programming errors. Async validators are outside this synchronous contract.

## Validation boundary

Raw values remain separate from validated settings.
This API intentionally does not emulate Standard Schema envelopes,
JavaScript truthiness, missing-value sentinels, string coercion, promise-like
`then` properties or globally branded errors. There are no camelCase aliases
or runtime-dependent `resolve_config()` adapter. Catch `ValidationError`
using ordinary Python exception handling.

`tests/plugins/test_config.py` exercises this contract. Plugins declare a
`Settings` class; registration validates their values before construction.
Use `await fiber.update(values)` to validate and apply replacement settings.
See [plugin configuration and lifecycle](intro.md).
