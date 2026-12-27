"""Regression scenarios for the release controls."""
import sqlite3
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent

import json
from unittest.mock import Mock
from events import dispatch
from publication import promote, redrive
from checked_load import replace


class Controls(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(":memory:")
        self.addCleanup(self.db.close)
        self.rows = [("C1", "Retail", "2026-01-01", "INR", 1, 6000000)]

    def test_lock_and_retry(self):
        args = self.db, "one", None, self.rows, self.rows
        promote(*args)
        self.assertEqual(promote(*args), "replay")
        with self.assertRaisesRegex(ValueError, "stale"):
            promote(self.db, "two", None, self.rows, self.rows)
        with self.assertRaises(RuntimeError):
            promote(self.db, "two", "one", self.rows, self.rows, True)
        self.assertEqual(self.db.execute("SELECT run FROM published").fetchone()[0], "one")
        self.assertEqual(promote(self.db, "two", "one", self.rows, self.rows), "published")

    def test_reject_before_replace(self):
        con = Mock()
        con.cursor.return_value.fetchall.return_value = self.rows * 2
        with self.assertRaises(ValueError):
            replace(con, self.rows)
        con.rollback.assert_called_once()
        self.assertEqual(con.cursor.return_value.execute.call_count, 2)
        con.cursor.return_value.fetchall.return_value = self.rows
        replace(con, self.rows)
        con.commit.assert_called_once()

    def test_dead_letter_redrive(self):
        event = {"eventName":"ObjectCreated:Put","s3":{"bucket":{"name":"demo"},
                 "object":{"key":"landing/a.csv","versionId":"v1"}}}
        body = json.dumps({"Message":json.dumps({"Records":[event]})})
        client = Mock()
        client.exceptions.ExecutionAlreadyExists = FileExistsError
        client.start_execution.side_effect = [None, FileExistsError()]
        records = [{"body": b, "messageId": str(i)} for i,b in enumerate([body,body,"bad"])]
        self.assertEqual(redrive(records, dispatch, client, "demo", "arn"), ["2"])
        self.assertEqual(client.start_execution.call_args_list[0], client.start_execution.call_args_list[1])

    def test_approval_route(self):
        states = json.loads((ROOT / "workflow.asl.json").read_text())["States"]
        self.assertEqual(states["Approved"]["Default"], "Review")
        self.assertEqual(states["Review"]["Type"], "Fail")
        self.assertEqual(states["Publish"]["Next"], "Release")
        for item in states.values():
            for ref in [item] + item.get("Catch", []) + item.get("Choices", []):
                if "Next" in ref:
                    self.assertIn(ref["Next"], states)

if __name__ == "__main__":
    unittest.main(verbosity=2)
