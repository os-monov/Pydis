"""One local session's pending events and durable append position."""
import os
from collections.abc import Mapping
from pathlib import Path
from tempfile import NamedTemporaryFile

from pydis.plugins.events import Event
from pydis.plugins.events.event import JsonValue
from .codec import DecodedLog, JsonlCodec, SessionHeader


class SessionFile:
    """Retain pending events on failure; advance only after a successful fsync.

    Assumes one writer per path. A changed file size rejects stale writes; this
    is not a cross-process lock. Failed rollback poisons the writer because its
    durable prefix can no longer be determined safely.
    """

    def __init__(self, id: str, path: Path, codec: JsonlCodec, *, size: int | None = None,
                 metadata: Mapping[str, JsonValue] | None = None) -> None:
        self.id = id
        self.header = SessionHeader(id, metadata={} if metadata is None else metadata)
        self.path = path
        self.codec = codec
        self.size = size
        self.error: BaseException | None = None

    def persist(self, events: tuple[Event, ...]) -> Path:
        if self.error is not None:
            raise RuntimeError('persistence writer needs reload after failed rollback') from self.error
        if self.size is not None and not events:
            return self.path
        body = self.codec.encode(event.to_dict() for event in events) if events else b''
        if self.size is None:
            header = self.codec.encode([self.header.to_dict()])
            self.create(header + body)
        else:
            self.write(body)
        return self.path

    def create(self, content: bytes, *, replace: bool = False) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        temporary: Path | None = None
        published = False
        try:
            with NamedTemporaryFile(dir=self.path.parent, prefix='.session-', delete=False) as stream:
                temporary = Path(stream.name)
                stream.write(content)
                stream.flush()
                os.fsync(stream.fileno())
            # Atomic, no-clobber publication: a reused ID must be loaded, not replaced.
            if replace:
                os.replace(temporary, self.path)
            else:
                os.link(temporary, self.path)
            published = True
            directory = os.open(self.path.parent, os.O_RDONLY)
            try:
                os.fsync(directory)
            finally:
                os.close(directory)
            self.size = len(content)
        except BaseException as error:
            if published:
                # The file may be durable despite the error. Never blindly retry.
                self.error = error
            raise
        finally:
            if temporary is not None:
                temporary.unlink(missing_ok=True)

    def write(self, content: bytes) -> None:
        assert self.size is not None
        with self.path.open('r+b', buffering=0) as stream:
            if os.fstat(stream.fileno()).st_size != self.size:
                raise RuntimeError('session file changed outside this writer')
            stream.seek(self.size)
            try:
                remaining = memoryview(content)
                while remaining:
                    written = stream.write(remaining)
                    if not written:
                        raise OSError('short persistence write')
                    remaining = remaining[written:]
                os.fsync(stream.fileno())
            except BaseException as error:
                try:
                    stream.truncate(self.size)
                    os.fsync(stream.fileno())
                except BaseException as rollback_error:
                    self.error = rollback_error
                    raise BaseExceptionGroup('append and rollback failed', [error, rollback_error])
                raise
        self.size += len(content)

    def read(self) -> tuple[bytes, DecodedLog]:
        data = self.path.read_bytes()
        return data, self.codec.recover(data)

    def repair(self, original: bytes, decoded: DecodedLog) -> int:
        """Atomically replace only an authorized torn tail, preserving valid records."""
        if decoded.truncate is None:
            return len(original)
        if self.path.read_bytes() != original:
            raise RuntimeError('session file changed during recovery')
        content = original[:decoded.truncate] + decoded.tail
        self.create(content, replace=True)
        return len(content)
