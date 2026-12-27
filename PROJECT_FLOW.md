# AWS finance | From a repeated S3 event to one reconciled report

[Overview](README.md) · [Event handler](events.py) · [Spark job](spark_job.py) · [Warehouse SQL](warehouse.sql)

**Scenario.** A versioned transaction file arrives in S3. The queue delivers its notification twice, then the source uploads a correction under the same key. The pipeline needs to distinguish a delivery retry from new financial data.

**Design boundary.** The repository includes the dispatcher, transformations and warehouse SQL. A deployed workflow would still need to coordinate the input manifest, locking, EMR submission and publication. The examples below are synthetic.

## 1. Route one object version

```mermaid
flowchart TD
    A["Versioned S3 landing file"] --> B["SNS notification in SQS"]
    B --> C{"Lambda validates event"}
    C -->|Invalid| D["Report failed SQS message"]
    C -->|Valid| E["Name execution by object version"]
    E -->|Already exists| F["Inspect existing execution"]
    E -->|New| G["Standard Step Functions workflow"]
    G --> H["Plan a complete immutable snapshot"]
    H --> I["EMR Spark validates and joins"]
    I --> J{"Reconciliation passes?"}
    J -->|No| K["Retain last published snapshot"]
    J -->|Yes| L["Promote Athena location"]
    J -->|Yes| M["Stage separate Redshift export"]
```

[events.py](events.py) unwraps the SNS message, decodes the S3 key, checks the bucket and accepts object creation events under `landing/` ending in `.csv`. A missing or null version cannot identify immutable input.

This Python example follows the execution naming logic for a synthetic bucket.

```python
import hashlib
import json

def execution_name(version):
    payload = json.dumps(dict(bucket="demo-finance",
                              key="landing/payments.csv",
                              version=version), sort_keys=True)
    return hashlib.sha256(payload.encode()).hexdigest()

assert execution_name("v1") == execution_name("v1")
assert execution_name("v1") != execution_name("v2")
```

With `ReportBatchItemFailures` enabled, the handler returns the failed SQS message IDs. One message may contain multiple S3 records. If a later record fails, the earlier record may be delivered again. An existing execution name prevents another start within the service's name retention window. An existing execution can itself have failed, so check its status separately.

## 2. Build the financial snapshot

1. A workflow should serialize publication and record the exact transaction and dimension inputs. A single event identifies the trigger. [The Spark job](spark_job.py) expects the full set needed to rebuild the report.
2. Validate transaction fields and select a winner per ID using [silver.sql](silver.sql). Reject malformed amounts and stop on ambiguous versions.
3. Check uniqueness in [accounts](data/accounts.csv) and [customers](data/customers.csv). Missing reference keys must be caught before an inner join can silently drop spending. Duplicate reference keys could multiply a debit.
4. Aggregate successful debits by customer, segment, business date and currency. Write a fresh snapshot partitioned by business date.

## 3. Reconcile one customer

In the [full input](data/full.csv), A1 maps to C1 in Retail. The duplicate 1001 contributes once. The failed debit and credit do not qualify. The malformed amount goes to rejects. [The correction](data/changes.csv) changes 1001 from INR 50,000 to INR 60,000.

This Spark SQL follows [gold.sql](gold.sql) for the customer under review.

```sql
SELECT a.customer_id, c.segment, s.business_date, s.currency,
       COUNT(*) AS transactions, SUM(s.amount) AS spending_cents
FROM silver s
JOIN accounts a ON a.account_id = s.account_id
JOIN customers c ON c.customer_id = a.customer_id
WHERE s.status = 'SUCCESS' AND s.kind = 'DEBIT'
  AND a.customer_id = 'C1'
GROUP BY a.customer_id, c.segment, s.business_date, s.currency;
```

| Date | Segment | Currency | Count | Expected cents |
|---|---|---|---:|---:|
| 2026-01-01 | Retail | INR | 1 | 6000000 |
| 2026-01-01 | Retail | USD | 1 | 1025 |

Compare eligible Silver counts and amounts against Gold for each currency. Investigate any change after the joins.

## 4. Publish and recover

- **Athena.** Point readers at one validated snapshot. Scanning a parent prefix containing several runs can double totals.
- **Redshift.** Prepare unpartitioned Parquet in [the required column order](warehouse.sql). Load the temporary table, check nonempty input, uniqueness and totals in the same session. Issue the replacement transaction only after these checks. A diagnostic SELECT alone cannot stop the next statement.
- **Monitoring.** Track queue age, failed executions, unmatched accounts, Spark join skew and publication lag. The workflow must explicitly call [the outcome reporter](infra/outcome.py) for terminal metrics. [Dispatcher tests](test_events.py) illustrate partial retry.

**Recovery rule.** If validation fails, preserve the previous report, correct the input or mapping and rebuild from a recorded snapshot. Treat successful event delivery and successful publication as separate milestones.
