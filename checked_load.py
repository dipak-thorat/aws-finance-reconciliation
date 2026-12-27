"""Use a single DB-API session with autocommit off after COPY into incoming."""
from publication import compare


def replace(connection, expected):
    try:
        cursor = connection.cursor()
        cursor.execute("LOCK TABLE daily_spending")
        cursor.execute("SELECT customer_id,segment,business_date,currency,transactions,spending_cents FROM incoming")
        compare(cursor.fetchall(), expected)
        cursor.execute("DELETE FROM daily_spending")
        cursor.execute("INSERT INTO daily_spending SELECT * FROM incoming")
        connection.commit()
    except Exception:
        connection.rollback()
        raise
