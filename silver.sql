WITH ranked AS (
    SELECT *, ROW_NUMBER() OVER (
        PARTITION BY transaction_id ORDER BY modified DESC, seq DESC
    ) AS version_rank
    FROM versions
)
SELECT transaction_id,account_id,business_date,currency,amount,status,kind,modified,seq
FROM ranked
WHERE version_rank = 1
