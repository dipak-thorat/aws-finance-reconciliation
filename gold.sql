SELECT a.customer_id, c.segment, s.business_date, s.currency,
       COUNT(*) AS transactions, SUM(s.amount) AS spending_cents
FROM silver s
JOIN accounts a ON s.account_id = a.account_id
JOIN customers c ON a.customer_id = c.customer_id
WHERE s.status = 'SUCCESS' AND s.kind = 'DEBIT'
GROUP BY a.customer_id, c.segment, s.business_date, s.currency
