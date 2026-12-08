"""Passive subagent list, identity and timing projections."""
import json
from pathlib import Path
import tempfile
import unittest

from pydis.harness import Harness
from pydis.plugins import Sessions, Projection, JsonlPersistence, SessionSnapshots, Subagents
from pydis.plugins.events import Event
from pydis.plugins.sessions import SessionEvent
from pydis.plugins.subagents.list import ListView
from pydis.plugins.subagents.identity import IdentityView
from pydis.plugins.subagents.timing import TimingView


FIXTURE = Path(__file__).parents[1] / 'fixtures' / 'subagent-projections.json'


class SubagentProjectionDifferentialTests(unittest.TestCase):
    def test_pinned_production_folds(self):
        fixture = json.loads(FIXTURE.read_text())
        self.assertEqual(fixture['revision'], '2e39e70496aa02986ca6a820c5d497e816b69d7e')
        for case in fixture['cases']:
            with self.subTest(case=case['name']):
                children, identity, timing = ListView('child'), IdentityView(), TimingView()
                invalid = False
                for raw, expected in zip(case['events'], case['snapshots'], strict=True):
                    # The fixture records a known inherited boundary; adapt it to
                    # provenance without changing the pinned source artifact.
                    event = Event.from_dict({**raw, 'source': 'parent' if raw['seq'] < case['inherited'] else 'child'})
                    try:
                        children.apply(event)
                    except (ValueError, TypeError):
                        invalid = True
                    identity.apply(event)
                    timing.apply(event)
                    self.assertEqual({'catalog': None if invalid else children.entries, 'catalogError': invalid,
                                      'identity': identity.identity, 'timing': timing.snapshot()}, expected)


class SubagentProjectionTests(unittest.IsolatedAsyncioTestCase):
    async def app(self, compression='zstd'):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        app = await (Harness().plugin(Sessions).plugin(Projection)
                     .plugin(JsonlPersistence, {'directory': directory.name, 'compression': compression})
                     .plugin(SessionSnapshots).plugin(Subagents).build())
        self.addAsyncCleanup(app.aclose)
        return app

    def catalog_event(self, id, *, seq=0, version=0, name=None, source=None):
        data = {'version': version, 'childId': id, 'childCreatedAt': 100,
                'mode': 'continuable', 'label': id}
        if name is not None:
            data['name'] = name
        return SessionEvent.create('subagent/catalog', seq, data, time=100 + seq, source=source)

    def descriptor(self, label='child', *, seq=0, time=100):
        return SessionEvent.create('subagent/descriptor', seq,
                                   {'version': 3, 'mode': 'continuable', 'provider': 'fork', 'label': label}, time=time)

    async def test_sixteen_child_list_is_passive_durable_and_immutable(self):
        for compression in ('none', 'zstd'):
            with self.subTest(compression=compression):
                app = await self.app(compression)
                parent = app.sessions.create('parent', events=[self.catalog_event(f'child-{i}', seq=i, source='parent') for i in range(16)])
                await app.ctx.persistence.save(parent)
                await parent.aclose()
                first = await app.sessions.snapshots.get('parent')
                repeated = await app.sessions.snapshots.get('parent')
                self.assertEqual(first.views, repeated.views)
                self.assertEqual([row['id'] for row in first.views['subagents.list']], [f'child-{i}' for i in range(16)])
                with self.assertRaises(TypeError):
                    first.views['subagents.list'][0]['id'] = 'changed'
                self.assertEqual(app.sessions.list(), ())
                self.assertFalse(app.ctx.persistence._writers)
                self.assertIsNone(app.ctx.get('loops'))

    async def test_list_filters_by_source_and_folds_only_new_events(self):
        app = await self.app()
        events = [self.catalog_event('ancestor', source='parent'), SessionEvent.create('session/end-seed', 1, {'inherited': True}),
                  self.catalog_event('own', seq=2, source='child')]
        child = app.sessions.create('child', events=events, metadata={'parent_session': 'parent'})
        first = await app.sessions.snapshots.get('child')
        self.assertEqual([row['id'] for row in first.views['subagents.list']], ['own'])
        child.append(self.catalog_event('new'))
        child.append('turn/start', {'turn': 1})
        child.append('turn/end', {'turn': 1, 'status': 'completed'})
        second = await app.sessions.snapshots.get('child')
        self.assertEqual([row['id'] for row in second.views['subagents.list']], ['own', 'new'])
        self.assertEqual(len(first.views['subagents.list']), 1)
        await app.ctx.persistence.save(child)
        await child.aclose()
        restored = await app.sessions.snapshots.get('child')
        self.assertEqual(restored.views['subagents.list'], second.views['subagents.list'])
        self.assertEqual(restored.events[0].source, 'parent')
        self.assertEqual(restored.events[2].source, 'child')

    async def test_child_descriptor_resets_inherited_identity_and_timing(self):
        app = await self.app()
        events = [self.descriptor('ancestor'), SessionEvent.create('turn/start', 1, {'turn': 1}, time=110),
                  SessionEvent.create('turn/end', 2, {'turn': 1, 'status': 'completed'}, time=140),
                  SessionEvent.create('session/end-seed', 3, {'inherited': True}, time=150),
                  self.descriptor('child', seq=4, time=160),
                  SessionEvent.create('turn/start', 5, {'turn': 2}, time=170),
                  SessionEvent.create('turn/end', 6, {'turn': 2, 'status': 'completed'}, time=190)]
        child = app.sessions.create('child', events=events)
        snapshot = await app.sessions.snapshots.get('child')
        self.assertEqual(snapshot.views['subagents.identity'], {'mode': 'continuable', 'label': 'child', 'seq': 4})
        self.assertEqual(snapshot.views['subagents.timing'], {'settledMs': 20, 'lastTurnCompleted': True})
        child.append('subagent/descriptor', {'version': 99, 'future': 'preserved'})
        unknown = await app.sessions.snapshots.get('child')
        self.assertIsNone(unknown.views['subagents.identity'])
        self.assertEqual(unknown.views['subagents.timing'], {'settledMs': 0})
        self.assertEqual(unknown.events[-1].data['future'], 'preserved')

    async def test_invalid_events_reject_before_append_or_file_repair(self):
        app = await self.app('none')
        session = app.sessions.create('valid')
        invalid = [
            ('subagent/catalog', {'version': 0}),
            ('subagent/catalog', {'version': 3, 'childId': 'x', 'childCreatedAt': 1, 'mode': 'external', 'name': 'lead'}),
            ('subagent/descriptor', {'version': 3, 'mode': 'continuable', 'provider': 'fork'}),
            ('subagent/descriptor', {'version': 3, 'mode': 'one-shot', 'provider': 'fork', 'toolFilter': {}}),
            ('subagent/descriptor', {'version': True}),
            ('session/end-seed', {'inherited': False}),
        ]
        for kind, data in invalid:
            with self.subTest(kind=kind, data=data):
                # Raw SessionEvent cannot bypass validation on append.
                with self.assertRaises((ValueError, TypeError)):
                    session.append(SessionEvent(kind, data))
                self.assertEqual(session.seq, 0)
        path = app.ctx.persistence.path('bad')
        path.parent.mkdir(parents=True, exist_ok=True)
        records = [{'format': 'pydis.session', 'version': 2, 'id': 'bad'},
                   {'type': invalid[0][0], 'seq': 0, 'time': 1, 'data': invalid[0][1]}]
        original = app.ctx.persistence.codec.encode(records) + b'{"type":'
        path.write_bytes(original)
        with self.assertRaises(ValueError):
            await app.ctx.persistence.load('bad')
        self.assertEqual(path.read_bytes(), original)
        self.assertIsNone(app.sessions.get('bad'))

    async def test_list_excludes_unknown_and_interleaved_foreign_sources(self):
        app = await self.app()
        child = app.sessions.create('child', events=[self.catalog_event('legacy')])
        child.append(self.catalog_event('own'))
        child.append(self.catalog_event('ancestor', source='parent'))
        child.append(self.catalog_event('own-again'))
        snapshot = await app.sessions.snapshots.get('child')
        self.assertEqual([row['id'] for row in snapshot.views['subagents.list']], ['own', 'own-again'])
        self.assertEqual([event.source for event in snapshot.events], [None, 'child', 'parent', 'child'])

    async def test_plugin_registration_lifetime_replays_existing_sessions(self):
        app = await (Harness().plugin(Sessions).plugin(Projection).build())
        self.addAsyncCleanup(app.aclose)
        session = app.sessions.create('parent', events=[self.catalog_event('first', source='parent')])
        plugin = app.ctx.plugin(Subagents)
        await plugin.ready()
        before = app.ctx.projection.snapshot(session)
        self.assertEqual(len(before['subagents.list']), 1)
        await plugin.aclose()
        with self.assertRaises(KeyError):
            app.ctx.projection.view(session, 'subagents.list')
        session.append(self.catalog_event('second'))
        replacement = app.ctx.plugin(Subagents)
        await replacement.ready()
        self.assertEqual(len(app.ctx.projection.snapshot(session)['subagents.list']), 2)
        self.assertEqual(len(before['subagents.list']), 1)
