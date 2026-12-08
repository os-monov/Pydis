"""Static contracts: run with mypy --follow-imports=silent."""
from collections.abc import Mapping
from typing import assert_type

from pydis.plugins.llm import RequestConfig, RequestConfigEvent
from pydis.plugins.message_queue.events import QueueAppendEvent
from pydis.plugins.sessions import MessageEvent, Session, SessionEvent, Sessions, SessionTitleEvent, Turn
from pydis.plugins.session_snapshots import SessionSnapshot, SessionSnapshots
from pydis.plugins.persistence.codec import DecodedLog, JsonlCodec, SessionHeader
from pydis.codec import Record


def check_session_api(session: Session, message: MessageEvent, config: RequestConfigEvent) -> None:
    assert_type(session.events.latest(type='system/message'), MessageEvent | None)
    assert_type(session.events.latest(type='request/config'), RequestConfigEvent | None)
    assert_type(session.events.latest(type='turn/start'), SessionEvent | None)
    assert_type(session.events.since(0), tuple[SessionEvent, ...])
    assert_type(session.queue.pending(), tuple[QueueAppendEvent, ...])
    assert_type(session.turn, Turn | None)
    assert_type(message.update(seq=1, time=2, source='producer'), MessageEvent)
    assert_type(message.source, str | None)
    assert_type(message.attribution, Mapping[str, object])
    assert_type(config.update(seq=1, time=2), RequestConfigEvent)
    assert_type(config.config, RequestConfig)
    assert_type(session.title, str | None)
    assert_type(session.events.latest(type='session/title'), SessionTitleEvent | None)


async def check_snapshot_api(sessions: Sessions) -> None:
    assert_type(sessions.snapshots, SessionSnapshots)
    assert_type(await sessions.snapshots.get('session'), SessionSnapshot)


def check_persistence_api(codec: JsonlCodec, data: bytes) -> None:
    assert_type(Record.decode(data), dict[str, object])
    assert_type(Record.decode(data, many=False), dict[str, object])
    assert_type(Record.decode(data, many=True), list[dict[str, object]])
    assert_type(codec.records(data), list[SessionEvent])
    assert_type(codec.decode(data), DecodedLog)
    decoded = codec.recover(data)
    assert_type(decoded.header, SessionHeader)
    assert_type(decoded.events, tuple[SessionEvent, ...])
