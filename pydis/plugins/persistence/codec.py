"""JSONL and Zstandard frames with conservative incomplete-tail recovery."""
from __future__ import annotations
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from typing import Literal, Self
from pydis.codec import Record
from pydis.plugins.sessions import SessionEvent
from pydis.plugins.events import Event
from pydis.plugins.events.event import JsonValue

import zstandard


class JsonlCodec:
    def __init__(self, compression: Literal['none', 'zstd']) -> None:
        self.compression = compression

    def encode(self, records: Iterable[dict[str, object]]) -> bytes:
        data = b''.join(Record.encode(record) + b'\n' for record in records)
        if self.compression == 'zstd':
            # Large histories favor the fast match strategy; small checkpoint
            # frames need a denser search to amortize their independent headers.
            level = 2 if len(data) >= 256 * 1024 else 13
            return zstandard.ZstdCompressor(level=level, write_checksum=True).compress(data)
        return data

    def decode(self, data: bytes) -> DecodedLog:
        """Strict decoder for callers that do not authorize tail recovery."""
        decoded = self.recover(data)
        if decoded.truncate is not None:
            raise ValueError('incomplete session log')
        return decoded

    def recover(self, data: bytes) -> DecodedLog:
        """Recover only a structurally incomplete tail; complete corruption rejects."""
        recovered: list[SessionEvent] = []
        if self.compression == 'none':
            end = data.rfind(b'\n') + 1
            plaintext = data[:end]
            truncate = end if end != len(data) else None
        else:
            frames, truncate = self.frames(data)
            if not frames:
                raise ValueError('missing complete Zstandard header frame')
            chunks = []
            for start, end in frames:
                try:
                    decoder = zstandard.ZstdDecompressor().decompressobj()
                    chunks.append(decoder.decompress(data[start:end]))
                    if not decoder.eof:
                        raise ValueError('corrupt Zstandard frame boundary')
                except zstandard.ZstdError as error:
                    raise ValueError('corrupt Zstandard frame') from error
            plaintext = b''.join(chunks)
            if plaintext and not plaintext.endswith(b'\n'):
                raise ValueError('complete frame contains an incomplete JSONL record')
            if truncate is not None:
                try:
                    prefix = zstandard.ZstdDecompressor().decompressobj().decompress(data[truncate:])
                except zstandard.ZstdError:
                    prefix = b''  # Structural EOF can precede any decodable output.
                recovered = self.records(prefix[:prefix.rfind(b'\n') + 1])
        header_line, separator, body = plaintext.partition(b'\n')
        if not separator:
            raise ValueError('missing complete session header')
        header = SessionHeader.from_dict(self.record(header_line.decode('utf-8') + '\n'))
        events = tuple(self.records(body)) + tuple(recovered)
        tail = self.encode(event.to_dict() for event in recovered) if recovered else b''
        return DecodedLog(header, events, truncate, tail)

    def records(self, data: bytes) -> list[SessionEvent]:
        """Decode event-only JSONL into validated concrete session event types."""
        if not data:
            return []
        if not data.endswith(b'\n'):
            raise ValueError('complete frame contains an incomplete JSONL record')
        return [SessionEvent.from_dict(record) for record in Record.decode(data, many=True)]

    @staticmethod
    def frames(data: bytes) -> tuple[list[tuple[int, int]], int | None]:
        """Locate complete frames; reserved structure is corruption, not truncation.

        Mirrors the pinned source's structural scan (see persistence.md). Payload
        validity and checksums are checked separately by the Zstandard decoder.
        """
        frames: list[tuple[int, int]] = []
        offset = 0
        while offset < len(data):
            start = offset
            if len(data) - offset < 4:
                return frames, start
            if data[offset:offset + 4] != b'\x28\xb5\x2f\xfd':
                raise ValueError('corrupt Zstandard frame magic')
            offset += 4
            if offset == len(data):
                return frames, start
            descriptor = data[offset]
            offset += 1
            if descriptor & 0x18:
                raise ValueError('corrupt Zstandard reserved header bits')
            flag = descriptor >> 6
            single = bool(descriptor & 0x20)
            dictionary = descriptor & 3
            header = (0 if single else 1) + (4 if dictionary == 3 else dictionary)
            header += (1 if single else 0) if flag == 0 else 1 << flag
            if len(data) - offset < header:
                return frames, start
            offset += header
            while True:
                if len(data) - offset < 3:
                    return frames, start
                block = int.from_bytes(data[offset:offset + 3], 'little')
                offset += 3
                kind = (block >> 1) & 3
                if kind == 3:
                    raise ValueError('corrupt Zstandard reserved block type')
                size = 1 if kind == 1 else block >> 3
                if len(data) - offset < size:
                    return frames, start
                offset += size
                if block & 1:
                    break
            if descriptor & 4:
                if len(data) - offset < 4:
                    return frames, start
                offset += 4
            frames.append((start, offset))
        return frames, None

    @staticmethod
    def record(line: str) -> dict[str, object]:
        if not line.endswith('\n'):
            raise ValueError('incomplete JSONL record')

        return Record.decode(line.encode('utf-8'))


@dataclass(frozen=True, slots=True)
class SessionHeader:
    id: str
    format: Literal['pydis.session'] = 'pydis.session'
    version: Literal[2] = 2
    metadata: Mapping[str, JsonValue] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if (not isinstance(self.id, str) or not self.id or self.format != 'pydis.session'
                or type(self.version) is not int or self.version != 2):
            raise ValueError('unsupported or invalid session log header')
        if not isinstance(self.metadata, Mapping) or 'id' in self.metadata:
            raise ValueError('session metadata must be an object without an id override')
        plain = Event('metadata', 0, 0, self.metadata).to_dict()['data']
        object.__setattr__(self, 'metadata', Event.snapshot(plain))

    def to_dict(self) -> dict[str, object]:
        return {'format': self.format, 'version': self.version, 'id': self.id,
                **({'metadata': Event('metadata', 0, 0, self.metadata).to_dict()['data']} if self.metadata else {})}

    @classmethod
    def from_dict(cls, data: object) -> Self:
        if (not isinstance(data, Mapping) or not {'format', 'version', 'id'} <= set(data)
                or set(data) - {'format', 'version', 'id', 'metadata'}):
            raise ValueError('unsupported or invalid session log header')
        return cls(id=data['id'], format=data['format'], version=data['version'], metadata=data.get('metadata', {}))


@dataclass(frozen=True, slots=True)
class DecodedLog:
    """Typed file contents; cross-event validation precedes repair/publication."""

    header: SessionHeader
    events: tuple[SessionEvent, ...]
    truncate: int | None = None
    tail: bytes = b''
