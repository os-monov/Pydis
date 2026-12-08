"""Session log ownership, immutable data, and publication transactions."""
from dataclasses import FrozenInstanceError
import unittest

from pydis.harness import Harness
from pydis.plugins.sessions import Sessions


class SessionsTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.harness = await Harness().plugin(Sessions).build()
        self.ctx = self.harness.ctx
        self.store = self.harness.sessions
        self.addAsyncCleanup(self.harness.aclose)

    async def test_ids_lookup_order_and_independent_logs(self):
        first = self.store.create('session-1')
        second = self.store.create()
        self.assertEqual(second.id, 'session-2')
        self.assertIs(self.store.get(first.id), first)
        self.assertIsNone(self.store.get('absent'))
        self.assertEqual(self.store.list(), (first, second))
        first.append('turn/start', {'turn': 1})
        self.assertEqual((first.seq, second.seq), (1, 0))
        for id in ('', 7, 'session-1'):
            with self.assertRaises(ValueError):
                self.store.create(id)
        self.assertEqual(self.store.list(), (first, second))

    async def test_events_are_detached_deeply_immutable_and_ordered(self):
        session = self.store.create()
        data = {'turn': 1, 'extra': [{'value': 'original'}]}
        event = session.append('turn/start', data)
        snapshot = session.events
        data['extra'][0]['value'] = 'changed'
        self.assertEqual(event.data['extra'][0]['value'], 'original')
        with self.assertRaises(TypeError):
            event.data['extra'][0]['value'] = 'mutation'
        with self.assertRaises(FrozenInstanceError):
            event.seq = 4
        session.append('turn/end', {'turn': 1, 'reason': {'kind': 'completed'}})
        self.assertEqual([event.seq for event in session.events], [0, 1])
        self.assertEqual(len(snapshot), 1)
        self.assertGreater(event.time, 0)
        self.assertEqual(session.seq, 2)

    async def test_invalid_data_and_unsupported_events_do_not_commit(self):
        session = self.store.create()
        cycle = []
        cycle.append(cycle)
        for value in [float('nan'), float('inf'), -0.0, 2**53, {1: 'bad'}, object(), cycle, (1, 2)]:
            with self.assertRaises((TypeError, ValueError)):
                session.append('turn/start', value)
            self.assertEqual(session.seq, 0)
        with self.assertRaises(NotImplementedError):
            session.append('unsupported/event', {'content': 'not a valid message'})
        shared = {'value': 1}
        event = session.append('turn/start', {'a': shared, 'b': shared})
        self.assertEqual(event.data['a'], event.data['b'])

    async def test_creation_failure_rolls_back_and_allows_id_reuse(self):
        failed = ValueError('reject creation')
        seen = []
        def reject(session):
            self.assertIs(self.store.get(session.id), session)
            with self.assertRaises(RuntimeError):
                session.append('turn/start', {})
            raise failed
        registration = self.ctx.on('session/created', reject)
        self.ctx.on('session/disposed', lambda session: seen.append(session.id))
        with self.assertRaises(ValueError) as result:
            self.store.create('same')
        self.assertIs(result.exception, failed)
        self.assertIsNone(self.store.get('same'))
        self.assertEqual(seen, ['same'])
        registration.close()
        self.assertEqual(self.store.create('same').id, 'same')

    async def test_observers_see_committed_log_and_failures_do_not_skip_siblings(self):
        session, seen = self.store.create(), []
        def broken(current, event):
            self.assertIs(current.events[-1], event)
            seen.append('broken')
            raise ValueError('observer')
        self.ctx.on('session/event', broken)
        self.ctx.on('session/event', lambda current, event: seen.append(event.seq))
        with self.assertLogs('pydis.plugins.sessions.session', level='ERROR'):
            event = session.append('turn/start', {})
        self.assertEqual(seen, ['broken', 0])
        self.assertEqual(session.events, (event,))

    async def test_dispatch_failure_and_reentrant_append_reject_before_commit(self):
        session = self.store.create()
        def validate(mode, name, args, filter):
            if name == 'session/event':
                raise ValueError('dispatch')
        hook = self.ctx.on('internal/dispatch', validate)
        with self.assertRaises(ValueError):
            session.append('turn/start', {})
        self.assertEqual(session.seq, 0)
        hook.close()
        def reenter(current, event):
            with self.assertRaises(RuntimeError):
                current.append('step/start', {})
        self.ctx.on('session/event', reenter)
        session.append('turn/start', {})
        self.assertEqual(session.seq, 1)

    async def test_consumer_owns_session_and_disposal_keeps_log_readable(self):
        sessions = []
        class Consumer:
            requirements = ('sessions',)
            def __init__(self, ctx):
                sessions.append(ctx.sessions.create('owned'))
        owner = self.ctx.plugin(Consumer)
        await owner.ready()
        session = sessions[0]
        session.append('turn/start', {})
        await owner.aclose()
        self.assertIsNone(self.store.get('owned'))
        self.assertEqual(session.seq, 1)
        with self.assertRaises(RuntimeError):
            session.append('turn/end', {})
        self.assertIsNot(self.store.create('owned'), session)

    async def test_owner_close_during_publication_defers_disposal(self):
        sessions, seen = [], []
        class Consumer:
            requirements = ('sessions',)
            def __init__(self, ctx):
                sessions.append(ctx.sessions.create('owned'))
        owner = self.ctx.plugin(Consumer)
        await owner.ready()
        def close(current, event):
            owner.close()
            seen.append(self.store.get(current.id) is current)
        self.ctx.on('session/event', close)
        self.ctx.on('session/event', lambda current, event: seen.append('last observer'))
        self.ctx.on('session/disposed', lambda current: seen.append('disposed'))
        sessions[0].append('turn/start', {})
        await owner.aclose()
        self.assertEqual(seen, [True, 'last observer', 'disposed'])
        self.assertIsNone(self.store.get('owned'))

    async def test_isolated_stores_and_observers(self):
        other = self.ctx.isolate('sessions')
        provider = other.plugin(Sessions)
        seen = []
        self.ctx.on('session/created', lambda session: seen.append('root'))
        other.on('session/created', lambda session: seen.append('other'))
        self.store.create('same')
        other.sessions.create('same')
        self.assertEqual(seen, ['root', 'other'])
        self.assertIsNot(self.store.get('same'), other.sessions.get('same'))

    async def test_missing_service_shortcut_explains_required_plugin(self):
        harness = await Harness().build()
        with self.assertRaisesRegex(RuntimeError, 'install Sessions'):
            _ = harness.sessions
        await harness.aclose()

    async def test_listener_mutation_applies_to_next_append(self):
        session, seen = self.store.create(), []
        def first(current, event):
            second.close()
            self.ctx.on('session/event', lambda current, event: seen.append('new'))
        self.ctx.once('session/event', first)
        second = self.ctx.on('session/event', lambda current, event: seen.append('second'))
        session.append('turn/start', {})
        session.append('turn/end', {})
        self.assertEqual(seen, ['second', 'new'])

    async def test_creation_owner_close_waits_until_all_creation_observers_finish(self):
        seen, sessions = [], []
        class Consumer:
            requirements = ('sessions',)
            def __init__(self, ctx):
                sessions.append(ctx.sessions.create('closing'))
        def close(session):
            owner = next(iter(self.ctx.registry.get(Consumer).fibers))
            owner.close()
            seen.append(self.store.get(session.id) is session)
        self.ctx.on('session/created', close)
        self.ctx.on('session/created', lambda session: seen.append('last created'))
        self.ctx.on('session/disposed', lambda session: seen.append('disposed'))
        owner = self.ctx.plugin(Consumer)
        with self.assertRaises(RuntimeError):
            await owner.ready()
        await owner.aclose()
        self.assertEqual(seen, [True, 'last created', 'disposed'])
        self.assertIsNone(self.store.get('closing'))
        with self.assertRaises(RuntimeError):
            sessions[0].append('turn/start', {})

    async def test_async_creation_callback_is_rejected_without_leaking_coroutine(self):
        async def observer(session):
            raise AssertionError('must not execute')
        self.ctx.on('session/created', observer)
        with self.assertRaises(TypeError):
            self.store.create('rejected')
        self.assertIsNone(self.store.get('rejected'))

    async def test_disposal_observer_errors_do_not_escape_cleanup(self):
        seen = []
        self.store.create('closing')
        def fail(session):
            raise ValueError('dispose observer')
        self.ctx.on('session/disposed', fail)
        self.ctx.on('session/disposed', lambda session: seen.append(session.id))
        # Keep observer registrations alive while explicitly closing the session owner.
        # A separate caller Fiber owns this session; root owns its observers.
        from pydis.core import Fiber
        caller = self.ctx.extend(fiber=Fiber())
        caller.fiber.ctx = caller
        caller.sessions.create('child')
        with self.assertLogs('pydis.core.events', level='ERROR'):
            await caller.fiber.aclose()
        self.assertEqual(seen, ['child'])
        self.assertIsNone(self.store.get('child'))
