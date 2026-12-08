"""Event serialization and validated, silent session-history restoration."""
from tests.session_fixtures import append_item
import json
import unittest

from pydis.plugins.events import Event
from pydis.harness import Harness
from pydis.plugins import Projection, Sessions
from pydis.plugins.sessions import FunctionCall, FunctionCallOutput, Message


class SessionReplayTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.harness = await Harness().plugin(Sessions).plugin(Projection).build()
        self.addAsyncCleanup(self.harness.aclose)
        self.ctx = self.harness.ctx

    async def test_restart_restores_projection_and_continues_sequence(self):
        original = self.ctx.sessions.create('demo')
        items = (Message('user', 'Read'), FunctionCall('c1', 'read', '{}'),
                 FunctionCallOutput('c1', 'hello'), Message('assistant', 'Hello'))
        original.append('turn/start', {})
        for item in items:
            append_item(original, item)
        original.append('turn/end', {})
        saved = json.dumps([event.to_dict() for event in original.events])
        expected = original.events
        await self.harness.aclose()
        restarted = await Harness().plugin(Sessions).plugin(Projection).build()
        self.addAsyncCleanup(restarted.aclose)
        created, appended = [], []
        restarted.ctx.on('session/created', lambda session: created.append(session.events))
        restarted.ctx.on('session/event', lambda *args: appended.append(args))
        restored = restarted.sessions.create('demo', events=(
            Event.from_dict(record) for record in json.loads(saved)
        ))
        self.assertEqual(restored.events, expected)
        self.assertEqual(created, [expected])
        self.assertEqual(appended, [])
        self.assertEqual(restarted.ctx.projection.view(restored).items, items)
        event = append_item(restored, Message('user', 'Next'))
        self.assertEqual(event.seq, 6)
        self.assertEqual(len(appended), 1)
        self.assertEqual(len(restarted.ctx.projection.view(restored).items), 5)

    async def test_invalid_seed_has_no_publication_or_registry_entry(self):
        seen = []
        self.ctx.on('session/created', lambda session: seen.append('created'))
        self.ctx.on('session/disposed', lambda session: seen.append('disposed'))
        zero = Event.create('turn/start', 0, {}, time=1)
        invalid_seeds = [
            [zero, zero],
            [Event.create('turn/start', 1, {}, time=1)],
            [zero, Event.create('turn/end', 2, {}, time=2)],
            [zero, object()],
            [Event('turn/start', 0, None, {})],
        ]
        for events in invalid_seeds:
            with self.subTest(events=events), self.assertRaises((TypeError, ValueError)):
                self.ctx.sessions.create('bad', events=events)
            self.assertIsNone(self.ctx.sessions.get('bad'))
            self.assertEqual(seen, [])
        self.assertEqual(self.ctx.sessions.create('bad', events=[zero]).seq, 1)

    async def test_iterator_failure_does_not_publish_partial_session(self):
        def events():
            yield Event.create('turn/start', 0, {})
            raise ValueError('broken input')
        seen = []
        self.ctx.on('session/created', lambda session: seen.append(session))
        with self.assertRaisesRegex(ValueError, 'broken input'):
            self.ctx.sessions.create('partial', events=events())
        self.assertIsNone(self.ctx.sessions.get('partial'))
        self.assertEqual(seen, [])

    async def test_seed_is_revalidated_and_detached_even_for_direct_dataclass(self):
        payload = {'nested': ['original']}
        event = Event('turn/start', 0, 42, payload)
        restored = self.ctx.sessions.create('detached', events=[event])
        payload['nested'].append('changed')
        self.assertEqual(restored.events[0].data['nested'], ('original',))
        self.assertIsNot(restored.events[0], event)
        self.assertEqual(restored.events[0].time, 42)

    async def test_creation_veto_rolls_back_seeded_session(self):
        def reject(session):
            self.assertEqual(session.seq, 1)
            raise ValueError('reject restore')
        hook = self.ctx.on('session/created', reject)
        events = [Event.create('turn/start', 0, {})]
        with self.assertRaisesRegex(ValueError, 'reject restore'):
            self.ctx.sessions.create('same', events=events)
        self.assertIsNone(self.ctx.sessions.get('same'))
        hook.close()
        self.assertEqual(self.ctx.sessions.create('same', events=events).seq, 1)

    async def test_restored_session_still_belongs_to_creating_plugin(self):
        class Consumer:
            requirements = ('sessions',)
            def __init__(self, ctx):
                ctx.sessions.create('owned', events=[Event.create('turn/start', 0, {})])
        owner = self.ctx.plugin(Consumer)
        await owner.ready()
        session = self.ctx.sessions.get('owned')
        await owner.aclose()
        self.assertIsNone(self.ctx.sessions.get('owned'))
        self.assertEqual(session.seq, 1)
        with self.assertRaises(RuntimeError):
            session.append('turn/end', {})

    async def test_session_rules_apply_to_generic_replay_before_publication(self):
        seen = []
        self.ctx.on('session/created', lambda session: seen.append(session))
        event = Event.create('custom/event', 0, {}, time=123)
        with self.assertRaises(NotImplementedError):
            self.ctx.sessions.create('invalid', events=[event])
        self.assertIsNone(self.ctx.sessions.get('invalid'))
        self.assertEqual(seen, [])
