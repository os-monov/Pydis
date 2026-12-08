"""Per-session directory context, immutable metadata, and persisted restoration."""
import json
import os
import tempfile
import unittest

from pydis.plugins import Durability, JsonlPersistence, WorkingDirectory
from pydis.plugins.llm import LlmResponse, MockProvider
from pydis.plugins.sessions import Message, MessageEvent
from tests.plugins.test_loops import harness


class WorkingDirectoryTests(unittest.IsolatedAsyncioTestCase):
    async def app(self, compression='none', *, durability=False):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        builder = harness().plugin(JsonlPersistence, {'directory': directory.name, 'compression': compression})
        # Reverse registration order verifies context precedes the request flush.
        if durability:
            builder.plugin(Durability)
        app = await builder.plugin(WorkingDirectory).build()
        self.addAsyncCleanup(app.aclose)
        provider = MockProvider([LlmResponse((Message('assistant', 'done'),)) for _ in range(8)])
        app.ctx.llm.register('test', provider)
        return app, provider

    @staticmethod
    def contexts(session):
        return [event for event in session.events if isinstance(event, MessageEvent)
                and event.attribution['kind'] == 'runtime-context'
                and any(section['name'] == 'working-directory:current' for section in event.attribution['sections'])]

    async def test_context_is_model_visible_once_and_does_not_change_process_directory(self):
        app, provider = await self.app()
        cwd = os.getcwd()
        session = app.sessions.create('test', provider='test', model='test', metadata={'cwd': '/workspace/世界 "quoted"'})
        await session.run('first')
        other = {'kind': 'runtime-context', 'form': 'snapshot', 'sections': [{'name': 'clock', 'text': 'noon'}]}
        session.append(MessageEvent(role='user', items=(Message('user', 'noon'),), attribution=other))
        await session.run('second')
        contexts = self.contexts(session)
        self.assertEqual(len(contexts), 1)
        expected = 'Current working directory: ' + json.dumps(session.metadata['cwd'], ensure_ascii=False) + '.'
        self.assertIn(expected, contexts[0].items[0].content)
        for request in provider.requests:
            self.assertIn(contexts[0].items[0], request.input)
        self.assertEqual(os.getcwd(), cwd)

    async def test_sessions_have_independent_directories_and_missing_directory_is_noop(self):
        app, provider = await self.app()
        for index, metadata in enumerate(({'cwd': '/one'}, {'cwd': '/two'}, {})):
            session = app.sessions.create(str(index), provider='test', model='test', metadata=metadata)
            await session.run('hello')
            self.assertEqual(len(self.contexts(session)), 1 if metadata else 0)
        self.assertIn('/one', str(provider.requests[0].input))
        self.assertNotIn('/one', str(provider.requests[1].input))
        self.assertIn('/two', str(provider.requests[1].input))
        self.assertNotIn('Current working directory', str(provider.requests[2].input))

    async def test_invalid_directory_prevents_model_dispatch(self):
        app, provider = await self.app()
        for index, value in enumerate((None, 1, [], '', 'bad\x00path')):
            session = app.sessions.create(str(index), provider='test', model='test', metadata={'cwd': value})
            with self.assertRaisesRegex(ValueError, 'working directory'):
                await session.run('blocked')
        self.assertEqual(provider.requests, ())

    async def test_creation_metadata_is_detached_and_read_only(self):
        app, _ = await self.app()
        metadata = {'cwd': '/original', 'labels': ['one']}
        session = app.sessions.create('test', metadata=metadata)
        metadata['cwd'] = '/changed'
        metadata['labels'].append('two')
        self.assertEqual(session.metadata['cwd'], '/original')
        self.assertEqual(session.metadata['labels'], ('one',))
        with self.assertRaises(TypeError):
            session.metadata['cwd'] = '/changed'
        with self.assertRaises(AttributeError):
            session.metadata = {}
        for invalid in ([], {'id': 'override'}, {'bad': object()}):
            with self.assertRaises((TypeError, ValueError)):
                app.sessions.create('invalid', metadata=invalid)
            self.assertIsNone(app.sessions.get('invalid'))

    async def test_metadata_and_context_round_trip_without_duplicate_after_resume(self):
        for compression in ('none', 'zstd'):
            with self.subTest(compression=compression):
                app, _ = await self.app(compression, durability=True)
                session = app.sessions.create('test', provider='test', model='test', metadata={'cwd': '/workspace', 'labels': ['one']})
                await app.ctx.persistence.save(session)

                def request(target):
                    decoded = app.ctx.persistence.codec.decode(app.ctx.persistence.path('test').read_bytes())
                    self.assertEqual(decoded.header.metadata, target.metadata)
                    self.assertTrue(any(isinstance(e, MessageEvent) and e.attribution['kind'] == 'runtime-context' for e in decoded.events))

                app.ctx.on('llm/request', request)
                await session.run('first')
                await session.aclose()
                restored = await app.ctx.persistence.load('test')
                self.assertEqual(restored.metadata, session.metadata)
                await restored.run('second')
                self.assertEqual(len(self.contexts(restored)), 1)

    async def test_invalid_metadata_rejects_before_torn_tail_repair(self):
        app, _ = await self.app()
        path = app.ctx.persistence.path('bad')
        path.parent.mkdir(parents=True, exist_ok=True)
        for metadata in (None, [], {'id': 'override'}):
            original = (json.dumps({'format': 'pydis.session', 'version': 2, 'id': 'bad', 'metadata': metadata}) + '\n{"type":').encode()
            path.write_bytes(original)
            with self.assertRaises((TypeError, ValueError)):
                await app.ctx.persistence.load('bad')
            self.assertEqual(path.read_bytes(), original)
            self.assertIsNone(app.sessions.get('bad'))
