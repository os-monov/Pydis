"""Per-session views, incremental replay, ownership, and failure contracts."""
from pydis.plugins.sessions import MessageEvent, ToolCallEvent, ToolResultEvent
from tests.session_fixtures import append_item
import gc
import unittest
import weakref

from pydis.plugins.events import Event
from pydis.core import Fiber
from pydis.harness import Harness
from pydis.plugins import Projection, Sessions
from pydis.plugins.projections import ConversationView
from pydis.plugins.sessions import FunctionCall, FunctionCallOutput, Message


class CounterView:
    def __init__(self, source: str):
        self.applied = []

    def apply(self, event):
        self.applied.append(event.seq)

    @property
    def count(self):
        return len(self.applied)


class ProjectionTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.harness = await Harness().plugin(Projection).plugin(Sessions).build()
        self.addAsyncCleanup(self.harness.aclose)
        self.ctx = self.harness.ctx
        self.projection = self.ctx.projection
        self.session = self.ctx.sessions.create()

    def test_tool_history_validates_call_result_pairing(self):
        view = ConversationView()
        call = ToolCallEvent(call=FunctionCall('call', 'read', '{}'))
        result = ToolResultEvent(call_seq=0, call_id='call', output='done')
        view.apply(call)
        with self.assertRaisesRegex(ValueError, 'unresolved tool calls'):
            view.tools.validate()
        view.apply(result)
        view.tools.validate()

        duplicate = ConversationView()
        duplicate.apply(call)
        duplicate.apply(call)
        duplicate.apply(result)
        with self.assertRaisesRegex(ValueError, 'duplicate pending tool calls'):
            duplicate.tools.validate()

        unmatched = ConversationView()
        unmatched.apply(result)
        with self.assertRaisesRegex(ValueError, 'unmatched tool result'):
            unmatched.tools.validate()

    async def test_live_conversation_view_and_immutable_item_snapshots(self):
        view = self.projection.view(self.session)
        self.assertEqual(view.items, ())
        self.session.append('turn/start', {})
        items = (Message('user', 'read'), FunctionCall('call_1', 'read', '{}'),
                 FunctionCallOutput('call_1', 'hello'), Message('assistant', 'hello'))
        for item in items:
            append_item(self.session, item)
        snapshot = view.items
        self.assertEqual(snapshot, items)
        self.session.append('step/end', {})
        self.assertIs(view.items, snapshot)
        append_item(self.session, Message('user', 'next'))
        self.assertIs(self.projection.view(self.session), view)
        self.assertEqual(len(view.items), 5)
        self.assertEqual(snapshot, items)
        with self.assertRaises(AttributeError):
            view.items = ()
        self.assertEqual(snapshot[1].call_id, snapshot[2].call_id)

    async def test_replay_incremental_drive_and_independent_views(self):
        self.session.append('turn/start', {})
        projector = self.projection.register('count', CounterView)
        self.assertEqual(projector.key, 'count')
        view = projector.view(self.session)
        self.assertEqual(view.applied, [0])
        self.session.append('turn/end', {})
        self.assertEqual(view.applied, [0, 1])
        self.assertIs(projector.view(self.session), view)
        other = self.ctx.sessions.create()
        other_view = projector.view(other)
        self.assertIsNot(other_view, view)
        self.assertEqual(other_view.count, 0)
        other.append('turn/start', {})
        self.assertEqual(other_view.count, 1)
        self.assertEqual(view.count, 2)

    async def test_owner_unload_releases_key_but_projector_remains_readable(self):
        projectors = []
        class Consumer:
            requirements = ('projection',)
            def __init__(self, ctx):
                projectors.append(ctx.projection.register('count', CounterView))
        owner = self.ctx.plugin(Consumer)
        await owner.ready()
        projector = projectors[0]
        view = projector.view(self.session)
        await owner.aclose()
        with self.assertRaises(KeyError):
            self.projection.view(self.session, 'count')
        self.session.append('turn/start', {})
        self.assertEqual(view.count, 0)
        self.assertEqual(projector.view(self.session).count, 1)
        replacement = self.projection.register('count', CounterView)
        projector.unregister()
        self.assertIs(self.projection.view(self.session, 'count'), replacement.view(self.session))
        self.assertIsNot(replacement.view(self.session), view)

    async def test_failed_replay_rolls_back_and_key_can_be_reused(self):
        self.session.append('turn/start', {})
        class Broken(CounterView):
            def apply(self, event):
                raise ValueError('broken fold')
        with self.assertRaisesRegex(ValueError, 'broken fold'):
            self.projection.register('count', Broken)
        projector = self.projection.register('count', CounterView)
        self.assertEqual(projector.view(self.session).count, 1)
        with self.assertRaisesRegex(ValueError, 'already registered'):
            self.projection.register('count', CounterView)

    async def test_failure_retries_without_blocking_other_views(self):
        class Flaky(CounterView):
            fail = True
            def apply(self, event):
                if self.fail:
                    raise ValueError('retry me')
                super().apply(event)
        projector = self.projection.register('flaky', Flaky)
        view = projector.view(self.session)
        other = self.projection.register('count', CounterView).view(self.session)
        with self.assertLogs('pydis.plugins.sessions.session', level='ERROR'):
            self.session.append('turn/start', {})
        self.assertEqual(other.count, 1)
        self.assertEqual(view.count, 0)
        with self.assertRaisesRegex(ValueError, 'retry me'):
            projector.view(self.session)
        view.fail = False
        self.assertEqual(projector.view(self.session).applied, [0])
        self.assertEqual(projector.view(self.session).applied, [0])

    async def test_async_factory_and_apply_rejected_without_coroutine_leaks(self):
        async def factory(source: str):
            return CounterView(source)
        with self.assertRaisesRegex(TypeError, 'synchronous'):
            self.projection.register('async', factory)
        class AsyncApply(CounterView):
            async def apply(self, event):
                super().apply(event)
        projector = self.projection.register('async', AsyncApply)
        view = projector.view(self.session)
        with self.assertLogs('pydis.plugins.sessions.session', level='ERROR'):
            self.session.append('turn/start', {})
        with self.assertRaisesRegex(TypeError, 'synchronous'):
            projector.view(self.session)
        self.assertEqual(view.count, 0)
        projector.unregister()

    async def test_cache_does_not_retain_removed_sessions(self):
        self.projection.register('other', lambda source: ConversationView())
        caller = self.ctx.extend(fiber=Fiber())
        caller.fiber.ctx = caller
        owned = caller.sessions.create('owned')
        append_item(owned, Message('user', 'owned'))
        ref = weakref.ref(owned)
        await caller.fiber.aclose()
        del owned
        gc.collect()
        self.assertIsNone(ref())

    async def test_isolated_sessions_do_not_drive_other_scope(self):
        isolated = self.ctx.isolate('sessions').isolate('projection')
        sessions = isolated.plugin(Sessions)
        provider = isolated.plugin(Projection)
        await sessions.ready()
        await provider.ready()
        projector = self.projection.register('count', CounterView)
        other_projector = isolated.projection.register('count', CounterView)
        other = isolated.sessions.create()
        # Explicit reads are allowed; only notification drives are scope-filtered.
        root_view = projector.view(other)
        other_view = other_projector.view(other)
        other.append('turn/start', {})
        self.assertEqual(root_view.count, 0)
        self.assertEqual(other_view.count, 1)

    async def test_provider_unload_stops_updates_but_keeps_reader(self):
        projector = self.projection.register('count', CounterView)
        view = projector.view(self.session)
        provider = next(iter(self.ctx.registry.get(Projection).fibers))
        await provider.aclose()
        self.session.append('turn/start', {})
        self.assertEqual(view.count, 0)
        self.assertEqual(projector.view(self.session).count, 1)
        self.session.remove()
        self.assertEqual(projector.view(self.session).count, 1)

    async def test_dropped_projector_stays_registered(self):
        projector = self.projection.register('count', CounterView)
        ref = weakref.ref(projector)
        del projector
        gc.collect()
        self.assertIsNotNone(ref())
        self.session.append('turn/start', {})
        self.assertEqual(self.projection.view(self.session, 'count').count, 1)

    async def test_unregistered_projector_skipped_in_selected_dispatch(self):
        projectors = []
        self.ctx.on('session/event', lambda *args: projectors[0].unregister())
        projector = self.projection.register('count', CounterView)
        projectors.append(projector)
        view = projector.view(self.session)
        self.session.append('turn/start', {})
        self.assertEqual(view.count, 0)
        self.assertEqual(projector.view(self.session).count, 1)

    async def test_fresh_replay_equals_incremental_conversation(self):
        for item in (Message('user', 'hello'), Message('assistant', 'hi')):
            append_item(self.session, item)
            self.session.append('step/end', {})
        projector = self.projection.register('other', lambda source: ConversationView())
        self.assertEqual(projector.view(self.session).items, self.projection.view(self.session).items)

    async def test_reentrant_read_rejected(self):
        class Reentrant(CounterView):
            def apply(inner, event):
                projector.view(self.session)
        projector = self.projection.register('reentrant', Reentrant)
        with self.assertLogs('pydis.plugins.sessions.session', level='ERROR'):
            self.session.append('turn/start', {})
        with self.assertRaisesRegex(RuntimeError, 'reenter'):
            projector.view(self.session)

    async def test_invalid_factory_key_and_apply_result(self):
        with self.assertRaises(ValueError):
            self.projection.register('', CounterView)
        with self.assertRaises(TypeError):
            self.projection.register('bad', None)
        with self.assertRaises(TypeError):
            self.projection.register('bad', lambda source: object())
        class Invalid(CounterView):
            def apply(self, event):
                return 1
        self.projection.register('bad', Invalid)
        with self.assertLogs('pydis.plugins.sessions.session', level='ERROR'):
            self.session.append('turn/start', {})
        with self.assertRaisesRegex(TypeError, 'return None'):
            self.projection.view(self.session, 'bad')

    async def test_conversation_validation_failure_preserves_existing_items(self):
        view = ConversationView()
        view.apply(MessageEvent(role='user', items=(Message('user', 'hello'),)))
        before = view.items
        with self.assertRaises(ValueError):
            view.apply(MessageEvent(role='user', items=({'type': 'unknown'},)))
        self.assertIs(view.items, before)

    async def test_factory_recursion_rejected_and_cursor_can_retry(self):
        self.session.remove()  # Register without eagerly constructing any views.
        recurse = True
        calls = []
        def factory(source: str):
            calls.append('factory')
            if recurse:
                projector.view(session)
            return CounterView(source)
        projector = self.projection.register('recursive_factory', factory)
        session = self.ctx.sessions.create()
        with self.assertRaisesRegex(RuntimeError, 'reenter'):
            projector.view(session)
        self.assertEqual(calls, ['factory'])
        recurse = False
        view = projector.view(session)
        self.assertEqual(view.count, 0)
        self.assertIs(projector.view(session), view)
        self.assertEqual(calls, ['factory', 'factory'])
        session.append('turn/start', {})
        self.assertEqual(view.count, 1)

    async def test_cursor_retry_preserves_prior_successful_progress(self):
        class Flaky(CounterView):
            fail = True
            def apply(self, event):
                if event.seq == 1 and self.fail:
                    raise ValueError('second event failed')
                super().apply(event)
        projector = self.projection.register('flaky', Flaky)
        view = projector.view(self.session)
        self.session.append('turn/start', {})
        with self.assertLogs('pydis.plugins.sessions.session', level='ERROR'):
            self.session.append('turn/end', {})
        self.assertEqual(view.applied, [0])
        view.fail = False
        self.assertEqual(projector.view(self.session).applied, [0, 1])
        self.assertEqual(projector.view(self.session).applied, [0, 1])

    async def test_factory_can_read_a_different_session(self):
        self.session.remove()
        nested = False
        def factory(source: str):
            if nested:
                projector.view(other)
            return CounterView(source)
        projector = self.projection.register('nested', factory)
        other = self.ctx.sessions.create()
        other_view = projector.view(other)
        nested = True
        session = self.ctx.sessions.create()
        self.assertIsNot(projector.view(session), other_view)
