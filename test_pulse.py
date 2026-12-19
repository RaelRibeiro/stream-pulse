import unittest
import sqlite3
from pathlib import Path
from pulse import Store


class ReplayTest(unittest.TestCase):
    def test_replay(self):
        db = sqlite3.connect(":memory:")
        self.addCleanup(db.close)
        store = Store(db)
        lines = Path("sales.jsonl").read_text().splitlines()
        self.assertEqual([store.write(line) for line in lines], ["accepted","accepted","duplicate","conflict","invalid"])
        for line in lines:
            store.write(line)
        self.assertEqual(store.totals(), [("east","2026-01-01T12",2,499)])
        self.assertEqual(db.execute("SELECT count(*) FROM rejects").fetchone()[0], 2)

    def test_database_rollback(self):
        db = sqlite3.connect(":memory:")
        self.addCleanup(db.close)
        store = Store(db)
        store.write(Path("sales.jsonl").read_text().splitlines()[0])
        db.rollback()
        self.assertEqual(store.totals(), [])
