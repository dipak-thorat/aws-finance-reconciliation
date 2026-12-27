-- Redshift. Supply the validated full Gold snapshot as a nonempty staging load.
-- Export unpartitioned Parquet in the column order below before COPY.
CREATE TABLE IF NOT EXISTS daily_spending (
    customer_id VARCHAR(64), segment VARCHAR(64), business_date VARCHAR(10),
    currency VARCHAR(3), transactions BIGINT, spending_cents BIGINT
);
CREATE TEMP TABLE incoming (LIKE daily_spending);
COPY incoming FROM '${snapshot_uri}' IAM_ROLE '${role_arn}' FORMAT AS PARQUET;
-- Stop if the following query returns any rows. Compare totals to the run audit.
SELECT customer_id, business_date, currency, COUNT(*) AS copies
FROM incoming GROUP BY 1,2,3 HAVING COUNT(*) > 1;
-- Finish with checked_load.replace(connection, independent_rows) in this same session.
