"""Settings for local session logs."""
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Self, Literal

from pydis.core import ValidationError


@dataclass(frozen=True)
class PersistenceSettings:
    directory: Path
    compression: Literal["none", "zstd"] = "none"

    @classmethod
    def from_mapping(cls, values: Mapping[str, object]) -> Self:
        if 'directory' not in values or set(values) - {'directory', 'compression'}:
            raise ValidationError('persistence requires a directory and optional compression')
        directory = values['directory']
        if not isinstance(directory, (str, Path)) or not str(directory).strip():
            raise ValidationError('directory must be a nonempty path')
        compression = values.get('compression', 'none')
        if compression not in ('none', 'zstd'):
            raise ValidationError('compression must be none or zstd')
        return cls(Path(directory).expanduser().resolve(), compression)
