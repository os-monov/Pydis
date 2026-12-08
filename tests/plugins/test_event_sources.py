"""Generic event provenance across copying, persistence and per-source views."""
import tempfile
import unittest

from pydis.harness import Harness
from pydis.plugins import JsonlPersistence, Projection, Sessions, SessionSnapshots
from pydis.plugins.events import Event
from pydis.plugins.sessions import Message, MessageEvent, SessionEvent


class OwnEvents:
    def __init__(self, id: str) -> None:
        self.id = id
        self.seqs: list[int] = []

    def apply(self, event: Event) -> None:
        if event.source == self.id:
            self.seqs.append(event.seq)


class EventSourceTests(unittest.TestCase):
    def test_generic_source_round_trip_and_immutable_updates(self):
        event = Event.create('job/finished', 0, {'result': 'ok'}, time=1, source='worker-7')
        self.assertEqual(Event.from_dict(event.to_dict()), event)
        updated = event.update(seq=2, time=3)
        self.assertEqual(updated.source, 'worker-7')
        self.assertIs(updated.data, event.data)
        self.assertEqual((event.seq, event.time), (0, 1))
        with self.assertRaises(AttributeError):
            event.source = 'other'
        # Drafts and legacy records retain unknown provenance, never an invented ID.
        legacy = {'type': 'job/finished', 'seq': 0, 'time': 1, 'data': {}}
        self.assertIsNone(Event.from_dict(legacy).source)
        self.assertEqual(Event.from_dict(legacy).to_dict(), legacy)
        self.assertIsNone(Event.from_dict({**legacy, 'source': None}).source)

    def test_invalid_sources_reject_on_create_decode_and_update(self):
        event = Event.create('turn/start', 0, {}, time=1)
        for source in ('', False, 0, [], {}):
            with self.subTest(source=source):
                for cls in (Event, SessionEvent):
                    with self.assertRaises(ValueError):
                        cls.create('turn/start', 0, {}, time=1, source=source)
                    with self.assertRaises(ValueError):
                        cls.from_dict({**event.to_dict(), 'source': source})
                with self.assertRaises(ValueError):
                    event.update(seq=1, time=2, source=source)
        self.assertIsNone(event.source)


class SessionSourceTests(unittest.IsolatedAsyncioTestCase):
    async def app(self, compression='none'):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        app = await (Harness().plugin(Sessions).plugin(Projection)
                     .plugin(JsonlPersistence, {'directory': directory.name, 'compression': compression})
                     .plugin(SessionSnapshots).build())
        self.addAsyncCleanup(app.aclose)
        return app

    async def test_append_assigns_source_and_copying_preserves_original_origin(self):
        app = await self.app()
        parent = app.sessions.create('parent')
        draft = MessageEvent(role='user', items=(Message('user', 'inherited'),))
        message = parent.append(draft)
        self.assertEqual(message.source, 'parent')
        self.assertIsNone(draft.source)
        self.assertIs(message.items, draft.items)
        child = app.sessions.create('child', events=parent.events)
        local = child.append('turn/start', {})
        self.assertEqual(local.source, 'child')
        copied = child.append(parent.append('turn/end', {}))
        self.assertEqual(copied.source, 'parent')
        self.assertEqual(copied.seq, 2)
        grandchild = app.sessions.create('grandchild', events=child.events)
        self.assertEqual([e.source for e in grandchild.events], ['parent', 'child', 'parent'])
        # Generic seed events and typed deserialization preserve origin too.
        restored = app.sessions.create('replayed', events=[Event.from_dict(e.to_dict()) for e in grandchild.events])
        self.assertEqual(restored.events, grandchild.events)
        self.assertIsInstance(restored.events[0], MessageEvent)
        self.assertEqual(restored.events[0].items, message.items)
        for event in (SessionEvent('turn/start', {}, source='producer'),
                      SessionEvent('turn/end', {})):
            committed = restored.append(event)
            self.assertEqual(committed.source, event.source or 'replayed')

    async def test_projection_injects_each_id_and_filters_interleaved_origins(self):
        app = await self.app()
        parent = app.sessions.create('parent')
        parent.append(MessageEvent(role='user', items=(Message('user', 'history'),)))
        child = app.sessions.create('child', events=parent.events)
        child.append('turn/start', {})
        projector = app.ctx.projection.register('own', OwnEvents, snapshot=lambda view: view.seqs)
        parent_view, child_view = projector.view(parent), projector.view(child)
        self.assertEqual((parent_view.id, child_view.id), ('parent', 'child'))
        self.assertEqual((parent_view.seqs, child_view.seqs), ([0], [1]))
        child.append(parent.append('turn/start', {}))
        child.append('turn/end', {})
        self.assertEqual(child_view.seqs, [1, 3])
        self.assertEqual(parent_view.seqs, [0, 1])
        self.assertIs(projector.view(child), child_view)
        # The shared conversation projection still includes inherited messages.
        self.assertEqual(app.ctx.projection.view(child).items[0].content, 'history')
        first = await app.sessions.snapshots.get('child')
        await app.ctx.persistence.save(child)
        await child.aclose()
        cold = await app.sessions.snapshots.get('child')
        self.assertEqual(cold.views['own'], first.views['own'])
        self.assertIsNone(app.sessions.get('child'))

    async def test_jsonl_and_zstd_preserve_sources_across_restart_and_resume(self):
        for compression in ('none', 'zstd'):
            with self.subTest(compression=compression):
                app = await self.app(compression)
                parent = app.sessions.create('parent')
                parent.append('turn/start', {})
                parent.append('turn/end', {})
                child = app.sessions.create('child', events=parent.events)
                child.append(MessageEvent(role='user', items=(Message('user', 'local'),)))
                path = await app.ctx.persistence.save(child)
                original = tuple(child.events)
                await child.aclose()
                decoded = app.ctx.persistence.codec.decode(path.read_bytes())
                self.assertEqual(decoded.events, original)
                restored = await app.ctx.persistence.load('child')
                self.assertEqual(tuple(restored.events), original)
                self.assertEqual(restored.append('turn/start', {}).source, 'child')
                await app.ctx.persistence.flush(restored)
                self.assertEqual([e.source for e in app.ctx.persistence.codec.decode(path.read_bytes()).events],
                                 ['parent', 'parent', 'child', 'child'])

    async def test_legacy_sources_stay_unknown_and_invalid_records_do_not_repair(self):
        for compression in ('none', 'zstd'):
            with self.subTest(compression=compression):
                app = await self.app(compression)
                service = app.ctx.persistence
                path = service.path('legacy')
                path.parent.mkdir(parents=True, exist_ok=True)
                header = {'format': 'pydis.session', 'version': 2, 'id': 'legacy'}
                legacy = {'type': 'turn/end', 'seq': 0, 'time': 1, 'data': {}}
                prefix = service.codec.encode([header, legacy])
                path.write_bytes(prefix)
                session = await service.load('legacy')
                self.assertIsNone(session.events[0].source)
                session.append('turn/start', {})
                await service.flush(session)
                self.assertTrue(path.read_bytes().startswith(prefix))
                self.assertEqual([e.source for e in service.codec.decode(path.read_bytes()).events], [None, 'legacy'])
                await session.aclose()
                # Bad complete envelopes must not be mistaken for a recoverable tail.
                corrupt = service.codec.encode([header, {**legacy, 'source': 42}])
                torn = service.codec.encode([legacy])[:-1] if compression == 'zstd' else b'{"type":'
                original = corrupt + torn
                path.write_bytes(original)
                with self.assertRaises(ValueError):
                    await service.load('legacy')
                self.assertEqual(path.read_bytes(), original)
                self.assertIsNone(app.sessions.get('legacy'))
