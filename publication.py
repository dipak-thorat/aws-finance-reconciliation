"""Local model of serialized snapshot promotion and Redshift preflight."""


def compare(incoming, expected):
    def ledger(rows):
        result = {}
        for customer, segment, day, currency, count, cents in rows:
            key = customer, day, currency
            if key in result or not all((customer, segment, day, currency)) or count < 1 or cents < 0:
                raise ValueError("invalid or duplicate row")
            result[key] = (segment, count, cents)
        if not result:
            raise ValueError("empty report")
        return result
    if ledger(incoming) != ledger(expected):
        raise ValueError("report mismatch")


def promote(db, run, expected_previous, incoming, expected, interrupt=False):
    db.execute("CREATE TABLE IF NOT EXISTS published (id INTEGER PRIMARY KEY, run TEXT, report TEXT)")
    import json
    with db:
        db.execute("BEGIN IMMEDIATE")
        row = db.execute("SELECT run,report FROM published WHERE id=1").fetchone()
        payload = json.dumps(sorted(incoming))
        if row and row[0] == run:
            if row[1] != payload:
                raise ValueError("changed replay")
            return "replay"
        if (row[0] if row else None) != expected_previous:
            raise ValueError("stale publisher")
        compare(incoming, expected)
        db.execute("INSERT OR REPLACE INTO published VALUES(1,?,?)", (run, payload))
        if interrupt:
            raise RuntimeError("interrupted promotion")
    return "published"


def redrive(records, dispatch, client, bucket, arn):
    """Use the original SNS envelope. Return only unresolved dead-letter IDs."""
    failures = []
    for record in records:
        try:
            dispatch(record["body"], client, bucket, arn)
        except Exception:
            failures.append(record["messageId"])
    return failures
