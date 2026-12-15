import unittest

from backfill import CUTOFF, UNIT, Block, Report
from demo import transfer


class TestBackfill(unittest.TestCase):
    def setUp(self):
        self.db = Report()
        self.addCleanup(self.db.close)
        self.first = CUTOFF - 6
        self.live = Block(CUTOFF + 1, 1, "test", (transfer(70), transfer(30)))

    def test_late_row_and_neighbour(self):
        b = Block(self.first, 1, "test", self.live.transfers)
        old = self.first - 10
        for h in range(old, CUTOFF + 1):
            if h != self.first:
                self.db.write(Block(h, 1, "test", (transfer(55),) if h == old else ()))
        self.db.rebuild(old)
        self.db.write(b, stop=1)
        with self.assertRaises(ValueError):
            self.db.rebuild(self.first)
        self.assertEqual(self.db.read(CUTOFF), [(old, "1", 1, 55 * UNIT)])
        for _ in range(3):
            self.db.write(b, start=1)
            self.db.rebuild(self.first)
            self.assertEqual(
                self.db.read(CUTOFF),
                [(old, "1", 1, 55 * UNIT), (self.first, "1", 2, 100 * UNIT)],
            )

    def test_same_payload_split_and_retried(self):
        h = self.live.height
        self.db.write(self.live, stop=1)
        self.db.write(Block(h + 1, 2, "test", (transfer(10),)))
        self.assertEqual(self.db.last_complete(h, h + 1), h - 1)
        for _ in range(3):
            self.db.write(self.live, start=1)
            self.assertEqual(self.db.last_complete(h, h + 1), h + 1)
            self.assertEqual(self.db.read(h), [(h, "1", 2, 100 * UNIT)])

    def test_input_change_rejected_before_write(self):
        self.db.write(self.live)
        h = self.live.height
        with self.assertRaises(ValueError):
            self.db.write(Block(h, 1, "test", (transfer(5), transfer(30))))
        self.assertEqual(self.db.read(h), [(h, "1", 2, 100 * UNIT)])

    def test_real_identical_rows(self):
        h = self.live.height
        b = Block(h, 1, "test", (transfer(30), transfer(30)))
        self.db.write(b)
        self.db.write(b)
        self.assertEqual(self.db.read(h), [(h, "1", 2, 60 * UNIT)])

    def test_missing_vs_empty(self):
        for h in range(self.first + 1, CUTOFF + 1):
            self.db.write(Block(h, 1, "test", ()))
        with self.assertRaises(ValueError):
            self.db.rebuild(self.first)
        self.db.write(Block(self.first, 1, "test", ()))
        self.db.rebuild(self.first)
        self.assertEqual(self.db.read(CUTOFF), [])

    def test_misaligned_start(self):
        with self.assertRaises(ValueError):
            self.db.rebuild(self.first + 1)


if __name__ == "__main__":
    unittest.main()
