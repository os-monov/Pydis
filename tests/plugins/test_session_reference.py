"""Compare supported session contracts against executed, hashed reference traces."""
from collections.abc import Mapping
import json
from pathlib import Path
import unittest

from pydis.harness import Harness
from pydis.plugins.sessions import Sessions


def plain(value):
    if isinstance(value, Mapping):
        return {key: plain(item) for key, item in value.items()}
    if isinstance(value, tuple):
        return [plain(item) for item in value]
    return value


class SessionReferenceTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.harness = await Harness().plugin(Sessions).build()
        self.ctx = self.harness.ctx
        self.store = self.harness.sessions
        self.addAsyncCleanup(self.harness.aclose)

    def expected(self, name):
        fixture = Path(__file__).parents[1] / 'fixtures' / 'session.json'
        return next(case['expected'] for case in json.loads(fixture.read_text())['cases']
                    if case['name'] == name)

    async def test_log_snapshot(self):
        first = self.store.create('session-1')
        second = self.store.create()
        data = {'turn': 1, 'extra': [{'value': 'original'}]}
        event = first.append('turn/start', data)
        data['extra'][0]['value'] = 'changed'
        first.append('turn/end', {'turn': 1, 'reason': {'kind': 'completed'}})
        with self.assertRaises(TypeError):
            event.data['extra'][0]['value'] = 'changed'
        self.assertEqual({
            'ids': [session.id for session in self.store.list()],
            'seqs': [first.seq, second.seq],
            'events': [{'type': e.type, 'seq': e.seq, 'data': plain(e.data)} for e in first.events],
            'frozen': True,
        }, self.expected('log-snapshot'))

    async def test_owner_close_during_append(self):
        sessions, out = [], []
        class Consumer:
            requirements = ('sessions',)
            def __init__(self, owner):
                sessions.append(owner.sessions.create('owned'))
        owner = self.ctx.plugin(Consumer)
        await owner.ready()
        session = sessions[0]
        def close(current, event):
            owner.close()
            out.append(self.store.get(current.id) is current)
        self.ctx.on('session/event', close)
        self.ctx.on('session/event', lambda current, event: out.append('last observer'))
        self.ctx.on('session/disposed', lambda current: out.append('disposed'))
        session.append('turn/start', {'turn': 1})
        await owner.aclose()
        with self.assertRaises(RuntimeError):
            session.append('turn/end', {'turn': 1, 'reason': {'kind': 'completed'}})
        self.assertEqual({'out': out, 'rejected': True, 'seq': session.seq,
                          'removed': self.store.get('owned') is None},
                         self.expected('owner-close-during-append'))

    async def test_creation_rollback(self):
        out = []
        def reject(session):
            out.append(self.store.get(session.id) is session)
            try:
                session.append('turn/start', {'turn': 1})
            except RuntimeError:
                out.append('append rejected')
            raise ValueError('reject creation')
        remove = self.ctx.on('session/created', reject)
        self.ctx.on('session/disposed', lambda session: out.append(session.id))
        try:
            self.store.create('same')
        except ValueError:
            out.append('creation rejected')
        out.append(self.store.get('same') is None)
        remove.close()
        out.append(self.store.create('same').id)
        self.assertEqual(out, self.expected('creation-rollback'))

    async def test_dispatch_and_listener_snapshot(self):
        session, out = self.store.create(), []
        def reject(mode, name, args, filter):
            if name == 'session/event':
                raise ValueError('reject dispatch')
        remove = self.ctx.on('internal/dispatch', reject)
        try:
            session.append('turn/start', {'turn': 1})
        except ValueError:
            out.append('rejected')
        out.append(session.seq)
        remove.close()
        def first(current, event):
            second.close()
            self.ctx.on('session/event', lambda current, event: out.append('new'))
            try:
                session.append('step/start', {'turn': 1, 'step': 1})
            except RuntimeError:
                out.append('reentrant rejected')
        self.ctx.once('session/event', first)
        second = self.ctx.on('session/event', lambda current, event: out.append('second'))
        session.append('turn/start', {'turn': 1})
        session.append('turn/end', {'turn': 1, 'reason': {'kind': 'completed'}})
        self.assertEqual(out, self.expected('dispatch-and-listener-snapshot'))
