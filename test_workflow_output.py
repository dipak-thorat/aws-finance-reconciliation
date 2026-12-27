"""Rebuild the sample and compare the documented queries with SQLite."""
import re
import unittest
from contextlib import closing
from pathlib import Path
import sqlite3
from pipeline import ingest, setup

ROOT = Path(__file__).resolve().parent


def load():
    db = sqlite3.connect(":memory:")
    setup(db)
    for name in ("full.csv", "changes.csv"):
        ingest(db, ROOT / "data" / name)
    return db


def render(db, sql):
    cursor = db.execute(sql)
    header = " | ".join(col[0] for col in cursor.description)
    rows = [" | ".join(map(str, row)) for row in cursor]
    return "\n".join([header] + (rows or ["(0 rows)"]))


class WorkflowOutput(unittest.TestCase):
    def test_project_flow(self):
        guide = (ROOT / "PROJECT_FLOW.md").read_text(encoding="utf-8")
        examples = re.findall(
            r"```sql\n(.*?)\n```\n\n\*\*Observed SQLite output\*\*\n\n```text\n(.*?)\n```",
            guide, re.DOTALL
        )
        self.assertEqual(len(examples), 1)
        with closing(load()) as db:
            db.execute("PRAGMA query_only=ON")
            for query, expected in examples:
                with self.subTest(query=query):
                    self.assertEqual(render(db, query), expected)
            self.assertEqual(render(db, GOLD), EXPECTED)


GOLD = "SELECT * FROM gold ORDER BY customer_id, segment, business_date, currency;"
EXPECTED = """customer_id | segment | business_date | currency | transactions | spending_cents
C1 | Retail | 2026-01-01 | INR | 1 | 6000000
C1 | Retail | 2026-01-01 | USD | 1 | 1025"""


if __name__ == "__main__":
    with closing(load()) as connection:
        print(render(connection, GOLD))
    unittest.main()
