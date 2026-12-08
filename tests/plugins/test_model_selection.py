"""Session selection, atomic creation, replay and explicit provider/model routing."""
import asyncio
from tempfile import TemporaryDirectory
import unittest

from pydis.harness import Harness
from pydis.plugins import Sessions, MessageQueue, JsonlPersistence
from pydis.plugins.events import Event
from pydis.plugins.llm import MockProvider
from pydis.plugins.sessions import ModelSelection, ModelSelectedEvent, SessionEvent
from tests.plugins.test_loops import harness
from tests.plugins.test_message_queue import GatedProvider, answer


class ModelSelectionTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.app = await harness().plugin(MessageQueue).build()
        self.addAsyncCleanup(self.app.aclose)
        self.ctx = self.app.ctx

    async def test_creation_announces_initialized_session_with_selection_event(self):
        observed = []
        self.ctx.on('session/created', lambda session: observed.append((session.model, session.events)))
        session = self.ctx.sessions.create('demo', provider='remote', model='model-a')
        self.assertEqual(session.model, ModelSelection('remote', 'model-a'))
        self.assertEqual(observed, [(session.model, session.events)])
        event, = session.events
        self.assertIsInstance(event, ModelSelectedEvent)
        self.assertEqual(event.seq, 0)
        self.assertEqual(event.to_dict()['data'], {'provider': 'remote', 'model': 'model-a'})
        self.assertEqual(SessionEvent.from_dict(event.to_dict()), event)
        self.assertEqual(self.ctx.projection.view(session).items, ())

    async def test_plain_sessions_need_no_llm_and_creation_requires_paired_options(self):
        app = await Harness().plugin(Sessions).build()
        self.addAsyncCleanup(app.aclose)
        session = app.sessions.create('log')
        self.assertIsNone(session.model)
        self.assertEqual(session.events, ())
        for options in ({'provider': 'remote'}, {'model': 'a'}):
            with self.assertRaisesRegex(ValueError, 'together'):
                app.sessions.create('bad', **options)
        with self.assertRaisesRegex(RuntimeError, 'LlmRuntime'):
            app.sessions.create('bad', provider='remote', model='a')
        self.assertIsNone(app.sessions.get('bad'))

    async def test_invalid_selection_rolls_back_creation_without_announcement(self):
        observed = []
        self.ctx.on('session/created', observed.append)
        for provider, model in [('', 'a'), ('remote', ''), ('remote', '  '), (False, 'a'), ('remote', 3)]:
            with self.assertRaises(ValueError):
                self.ctx.sessions.create('retry', provider=provider, model=model)
            self.assertIsNone(self.ctx.sessions.get('retry'))
        self.assertEqual(observed, [])
        session = self.ctx.sessions.create('retry', provider='remote', model='a')
        self.assertEqual(observed, [session])

    async def test_selection_dispatch_failure_rolls_back_creation(self):
        # Event dispatch hooks can fail before the append commits.
        original = self.ctx.events._select
        from unittest.mock import patch
        def select(mode, name, args, filter=None):
            if name == 'session/event':
                raise ValueError('rejected')
            return original(mode, name, args, filter)
        with patch.object(type(self.ctx.events), '_select', lambda _, *args, **kwargs: select(*args, **kwargs)):
            with self.assertRaisesRegex(ValueError, 'rejected'):
                self.ctx.sessions.create('failed', provider='remote', model='a')
        self.assertIsNone(self.ctx.sessions.get('failed'))

    async def test_selection_observer_removal_does_not_resurrect_creation(self):
        removed = []
        def remove(session, event):
            if event.type == 'model/selected':
                removed.append(session)
                session.remove()
        self.ctx.on('session/event', remove)
        with self.assertRaisesRegex(RuntimeError, 'closed during model selection'):
            self.ctx.sessions.create('removed', provider='remote', model='a')
        self.assertIsNone(self.ctx.sessions.get('removed'))
        self.assertFalse(removed[0].active())

    async def test_creation_observer_failure_removes_configured_session(self):
        observed = []
        def fail(session):
            observed.append(session)
            raise ValueError('creation failed')
        self.ctx.on('session/created', fail)
        with self.assertRaisesRegex(ValueError, 'creation failed'):
            self.ctx.sessions.create('failed', provider='remote', model='a')
        self.assertIsNone(self.ctx.sessions.get('failed'))
        self.assertFalse(observed[0].active())

    async def test_replay_restores_latest_selection_without_runtime_or_provider(self):
        session = self.ctx.sessions.create('saved', provider='remote', model='a')
        self.ctx.llm.select(session, provider='other', model='b')
        with TemporaryDirectory() as directory:
            plugin = self.ctx.plugin(JsonlPersistence, {'directory': directory})
            await plugin.ready()
            await self.ctx.persistence.save(session)
            restored_app = await (Harness().plugin(Sessions)
                                  .plugin(JsonlPersistence, {'directory': directory}).build())
            self.addAsyncCleanup(restored_app.aclose)
            restored = await restored_app.ctx.persistence.load('saved')
            self.assertEqual(restored.events, session.events)
            self.assertEqual(restored.model, ModelSelection('other', 'b'))
            self.assertIsNone(restored_app.ctx.get('llm'))
            await restored_app.aclose()
            await plugin.aclose()

    async def test_provider_and_model_are_distinct_and_changes_apply_between_turns(self):
        provider = MockProvider([answer('a'), answer('b')])
        self.ctx.llm.register('remote', provider)
        session = self.ctx.sessions.create('s', provider='remote', model='model-a')
        await session.run('first')
        self.ctx.llm.select(session, provider='remote', model='model-b')
        await session.run('second')
        self.assertEqual([request.model for request in provider.requests], ['model-a', 'model-b'])
        self.assertEqual([event.attribution for event in session.events if event.type == 'assistant/message'],
                         [{'kind': 'model', 'provider': 'remote', 'model': 'model-a'},
                          {'kind': 'model', 'provider': 'remote', 'model': 'model-b'}])

    async def test_active_turn_rejects_api_and_raw_event_changes_without_append(self):
        provider = GatedProvider()
        self.ctx.llm.register('remote', provider)
        session = self.ctx.sessions.create('s', provider='remote', model='a')
        task = asyncio.create_task(session.run('go'))
        await provider.next()
        before = session.events
        with self.assertRaisesRegex(RuntimeError, 'active turn'):
            self.ctx.llm.select(session, provider='remote', model='b')
        with self.assertRaisesRegex(RuntimeError, 'active turn'):
            session.append('model/selected', {'provider': 'remote', 'model': 'b'})
        self.assertEqual(session.events, before)
        self.assertEqual(session.model, ModelSelection('remote', 'a'))
        provider.responses.put_nowait(answer())
        await task
        self.ctx.llm.select(session, provider='remote', model='b')
        self.assertEqual(session.model.model, 'b')

    async def test_queued_input_reads_selection_when_turn_starts(self):
        provider = MockProvider([answer()])
        self.ctx.llm.register('remote', provider)
        session = self.ctx.sessions.create('s', provider='remote', model='a')
        session.queue.push('pending')
        self.ctx.llm.select(session, provider='remote', model='b')
        await session.idle()
        self.assertEqual(provider.requests[0].model, 'b')

    async def test_missing_provider_fails_execution_not_selection_or_replay(self):
        session = self.ctx.sessions.create('s', provider='missing', model='a')
        with self.assertRaises(KeyError):
            await session.run('go')
        self.assertEqual(session.events[-1].data['status'], 'error')
        self.ctx.llm.register('missing', MockProvider([answer()]))
        self.assertEqual((await session.run('retry')).status, 'completed')

    async def test_selection_checks_ownership_closed_sessions_and_payload_schema(self):
        foreign = await Harness().plugin(Sessions).build()
        self.addAsyncCleanup(foreign.aclose)
        with self.assertRaises(ValueError):
            self.ctx.llm.select(foreign.sessions.create(), provider='p', model='m')
        session = self.ctx.sessions.create()
        for payload in ({'model': 'm'}, {'provider': 'p'}, {'provider': 'p', 'model': 'm', 'api_key': 'secret'},
                        {'provider': 4, 'model': 'm'}):
            with self.assertRaises(ValueError):
                session.append('model/selected', payload)
        self.assertEqual(session.seq, 0)
        with self.assertRaises(ValueError):
            self.ctx.sessions.create(events=(Event.create('model/selected', 0, {'model': 'm'}),))
        await session.aclose()
        with self.assertRaises(ValueError):
            self.ctx.llm.select(session, provider='p', model='m')
