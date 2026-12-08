"""Generic log ordering and snapshots, independent of session semantics."""
from dataclasses import dataclass
import unittest

from pydis.core.utils import Log


@dataclass(frozen=True)
class Record:
    seq: int
    value: str = ''


class LogTests(unittest.TestCase):
    def test_append_preserves_order_identity_and_snapshots(self):
        log: Log[Record] = Log()
        self.assertEqual((log.seq, log.events), (0, ()))
        first, second = Record(0, 'first'), Record(1, 'second')
        log.append(first)
        snapshot = log.events
        log.append(second)
        self.assertEqual(log.seq, 2)
        self.assertEqual(log.events, (first, second))
        self.assertIs(log.events[0], first)
        self.assertEqual(snapshot, (first,))

    def test_rejected_sequences_leave_log_unchanged(self):
        log: Log[Record] = Log()
        for seq in (-1, 1, 100):
            with self.subTest(seq=seq), self.assertRaises(ValueError):
                log.append(Record(seq))
        for seq in (True, False, 0.0, '0', None):
            with self.subTest(seq=seq), self.assertRaises(TypeError):
                log.append(Record(seq))
        self.assertEqual((log.seq, log.events), (0, ()))
        first = Record(0)
        log.append(first)
        with self.assertRaises(ValueError):
            log.append(first)
        self.assertEqual(log.events, (first,))
        log.append(Record(1))
        self.assertEqual(log.seq, 2)

    def test_logs_have_independent_sequences(self):
        first, second = Log[Record](), Log[Record]()
        first.append(Record(0))
        self.assertEqual(second.seq, 0)
        second.append(Record(0, 'different'))
        self.assertNotEqual(first.events, second.events)
