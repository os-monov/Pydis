"""Fallback title generation and typed, durable source-message references."""
import tempfile
import unittest

from pydis.plugins import Durability, JsonlPersistence, SessionTitle, WorkingDirectory
from pydis.plugins.llm import LlmResponse, MockProvider
from pydis.plugins.sessions import Message, MessageEvent, SessionEvent, SessionTitleEvent
from tests.plugins.test_loops import harness


class SessionTitleTests(unittest.IsolatedAsyncioTestCase):
    async def app(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        app = await (harness().plugin(JsonlPersistence, {'directory': directory.name})
                     .plugin(Durability).plugin(WorkingDirectory).plugin(SessionTitle).build())
        self.addAsyncCleanup(app.aclose)
        return app

    async def test_first_human_message_titles_once_before_durable_request_and_restores(self):
        app = await self.app()
        session = app.sessions.create('title', provider='test', model='test', metadata={'cwd': '/workspace'})
        await app.ctx.persistence.save(session)
        test = self

        class Provider:
            async def generate(self, request):
                events = app.ctx.persistence.codec.decode(app.ctx.persistence.path('title').read_bytes()).events
                title = next(event for event in events if isinstance(event, SessionTitleEvent))
                test.assertEqual(title.title, 'Read the project files and')
                test.assertEqual(events[title.message_seqs[0]].attribution['kind'], 'user')
                return LlmResponse((Message('assistant', 'done'),))

        app.ctx.llm.register('test', Provider())
        await session.run('  Read  the project\nfiles and explain everything')
        await session.run('Replace this title')
        self.assertEqual(session.title, 'Read the project files and')
        self.assertEqual(sum(event.type == 'session/title' for event in session.events), 1)
        await session.aclose()
        restored = await app.ctx.persistence.load('title')
        self.assertEqual(restored.title, session.title)
        await restored.run('Another prompt')
        self.assertEqual(sum(event.type == 'session/title' for event in restored.events), 1)

    async def test_unicode_limit_and_existing_title(self):
        app = await self.app()
        app.ctx.llm.register('test', MockProvider([LlmResponse((Message('assistant', 'done'),))] * 2))
        session = app.sessions.create('unicode', provider='test', model='test')
        await app.ctx.persistence.save(session)
        await session.run('界' * 20)
        self.assertEqual(session.title, '界' * 13)
        event = session.events.latest(type='session/title')
        self.assertIsInstance(event, SessionTitleEvent)
        self.assertIsInstance(event.update(seq=99, time=1), SessionTitleEvent)
        await session.run('different')
        self.assertEqual(session.title, '界' * 13)

    async def test_title_validation_rejects_invalid_and_missing_references(self):
        app = await self.app()
        session = app.sessions.create('references')
        with self.assertRaisesRegex(ValueError, 'existing user message'):
            session.append(SessionTitleEvent('invalid', (0,)))
        session.append(MessageEvent(role='system', items=(Message('system', 'system'),)))
        with self.assertRaisesRegex(ValueError, 'existing user message'):
            session.append(SessionTitleEvent('invalid', (0,)))
        for payload in ({'title': 'x', 'messageSeqs': [True], 'source': {'kind': 'fallback'}},
                        {'title': 'x', 'messageSeqs': [], 'source': {'kind': 'fallback'}},
                        {'title': 'x', 'messageSeqs': [0], 'source': {'kind': 'unknown'}}):
            with self.assertRaises((TypeError, ValueError)):
                SessionEvent.create('session/title', 0, payload)
