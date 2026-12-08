"""Read-only domain APIs preserve history snapshots, identity and passive replay."""
import asyncio
from dataclasses import FrozenInstanceError
import unittest

from pydis.harness import Harness
from pydis.plugins import Sessions, MessageQueue
from pydis.plugins.llm import RequestConfig, RequestConfigEvent, LlmResponse, MockProvider
from pydis.plugins.message_queue.events import QueueAppendEvent, QueuePopEvent
from pydis.plugins.sessions import Message, MessageEvent, Turn
from tests.plugins.test_loops import harness


class SessionQueryTests(unittest.IsolatedAsyncioTestCase):
    async def test_history_is_a_stable_read_only_prefix_with_typed_queries(self):
        app = await Harness().plugin(Sessions).build()
        self.addAsyncCleanup(app.aclose)
        session = app.sessions.create('history')
        empty = session.events
        self.assertIsNone(empty.latest(type='request/config'))
        first = session.append(MessageEvent(role='system', items=(Message('system', 'first'),)))
        snapshot = session.events
        second = session.append(MessageEvent(role='system', items=(Message('system', 'second'),)))
        config = session.append(RequestConfigEvent(RequestConfig('mock', 'model'), reason='initial'))

        self.assertEqual(empty, ())
        self.assertEqual(snapshot, (first,))
        self.assertIs(snapshot.latest(type='system/message'), first)
        self.assertIs(session.events.latest(type='system/message'), second)
        self.assertIs(session.events.latest(type='request/config'), config)
        self.assertEqual(session.events.latest(type='request/config').config.model, 'model')
        self.assertIsNone(snapshot.latest(type='request/config'))
        self.assertEqual(snapshot.since(1), ())
        self.assertEqual(session.events.since(1), (second, config))
        self.assertEqual(session.events[::-1], (config, second, first))
        self.assertIs(snapshot[-1], first)
        with self.assertRaises(IndexError):
            _ = snapshot[1]
        with self.assertRaises(TypeError):
            snapshot[0] = second
        self.assertFalse(hasattr(snapshot, 'append'))
        for offset in (-1, 2, True):
            with self.subTest(offset=offset), self.assertRaises(ValueError):
                snapshot.since(offset)

    async def test_turn_is_a_replayed_snapshot_without_a_loop_plugin(self):
        app = await Harness().plugin(Sessions).build()
        self.addAsyncCleanup(app.aclose)
        session = app.sessions.create('turns')
        self.assertIsNone(session.turn)
        session.append('turn/start', {'turn': 1})
        first = session.turn
        self.assertEqual(first, Turn(1, open=True))
        with self.assertRaises(FrozenInstanceError):
            first.open = False
        session.append('turn/end', {'turn': 1, 'status': 'completed', 'steps': 1})
        self.assertTrue(first.open)
        self.assertEqual(session.turn, Turn(1, open=False))
        session.append('turn/start', {'turn': 2})
        replay = app.sessions.create('copy', events=session.events)
        self.assertEqual(replay.turn, Turn(2, open=True))

    async def test_pending_snapshots_are_typed_passive_and_keep_message_identity(self):
        app = await harness().plugin(MessageQueue).build()
        self.addAsyncCleanup(app.aclose)
        provider = MockProvider([LlmResponse((Message('assistant', 'done'),))])
        app.ctx.llm.register('mock', provider)
        session = app.sessions.create('pending', provider='mock', model='mock')
        session.append(QueueAppendEvent('discard', id='first', max_steps=2))
        queue = session.queue
        snapshot = queue.pending()
        self.assertEqual((snapshot[0].id, snapshot[0].message, snapshot[0].max_steps), ('first', 'discard', 2))
        await asyncio.sleep(0)
        self.assertEqual(provider.requests, ())
        session.append(QueuePopEvent(['first'], reason='cleared'))
        session.append(QueueAppendEvent('keep', id='second', max_steps=3))
        self.assertEqual([entry.id for entry in snapshot], ['first'])
        self.assertEqual([entry.id for entry in queue.pending()], ['second'])
        await session.idle()
        self.assertEqual(queue.pending(), ())
        message = session.events.latest(type='user/message')
        self.assertEqual(message.id, 'second')
        self.assertEqual(message.items, (Message('user', 'keep'),))
