# AWS finance | From a repeated S3 event to one reconciled report

[Overview](README.md) · [Event handler](events.py) · [Spark job](spark_job.py) · [Warehouse SQL](warehouse.sql)

**Scenario.** A versioned transaction file arrives in S3. The queue delivers its notification twice, then the source uploads a correction under the same key. The pipeline needs to distinguish a delivery retry from new financial data.

**Design boundary.** The repository includes the dispatcher, transformations and warehouse SQL. A deployed workflow would still need to coordinate the input manifest, locking, EMR submission and publication. The examples below are synthetic.

## 1. Route one object version

[![AWS Finance Reconciliation flowchart with decisions and recovery paths](workflow.svg)](workflow.svg)

[Open the full-size flowchart](workflow.svg) · [events.py](events.py) · [spark_job.py](spark_job.py) · [warehouse.sql](warehouse.sql)

Diamonds show decisions, cylinders show storage and dashed arrows show retry paths. This design uses synthetic examples. Managed cloud services require separate validation.

Run `python test_workflow_output.py` from the repository root to check the SQL results below against fresh synthetic data.

### Storage and consumers

Spark creates the Silver view before checking lookup keys. Only after validation does it write rejected rows, Silver and date-partitioned Gold, in that order. Gold uses the view directly. The local example checks the same account and segment joins.

HISTORY and REFS are S3 input prefixes. OUTPUT is a fresh prefix such as s3://demo-bucket/finance/run42. Freezing history and switching report readers are deployment steps.

| Handoff | Writer | Location and format | Reader and purpose |
|---|---|---|---|
| Landing | Payments producer | Versioned S3 landing/*.csv · headered CSV | S3 passes object metadata through SNS and SQS to Lambda. The queue carries a reference, not payment rows. |
| Dispatch | Lambda events.py | Step Functions execution name derived from bucket, key and version | The planned workflow selects one complete history for EMR. A repeated event does not start a second execution. |
| Bronze | EMR spark_job.py reads HISTORY CSV | OUTPUT/bronze/ · Parquet with source_file | Spark rereads Bronze, validates amounts in cents, removes exact duplicates and rejects conflicting versions. |
| Lookups | Reference data owners | REFS/accounts.csv and REFS/customers.csv · CSV | Spark checks account and customer uniqueness and coverage before joining. |
| Rejects | EMR Spark | OUTPUT/rejected/ · Parquet | Data stewards can inspect invalid rows after a successful transform. |
| Silver | silver.sql | Session view silver and OUTPUT/silver/ · Parquet snapshot by transaction ID | gold.sql reads the view directly. The saved files provide a separate inspection copy. |
| Gold | EMR Spark SQL | OUTPUT/gold/business_date=YYYY-MM-DD/ · partitioned Parquet | Spark rereads the output count. Analysts can compare successful debit totals by customer, segment, day and currency. |
| Serving plan | Release operator | One approved snapshot for Athena or a separate flat Parquet export for Redshift | Athena queries date partitions. Redshift loads incoming rows, checks keys and replaces daily_spending for BI. |

<details>
<summary>Read all 15 steps as text</summary>

1. **S3 object created** — A versioned CSV lands under the landing/ prefix. *Input* — An overwritten key has a new version. A repeated event keeps the same version.
2. **SNS to SQS** — Deliver the SNS envelope to a queue consumed by Lambda. *Setup* — Enable partial batch responses so successful messages need no retry.
3. **Valid notification?** — Unwrap the body and check bucket, decoded key and version. *No • retry* — Report the failed SQS message ID. Reject null versions and unexpected sources.
4. **Identify the execution** — Hash the canonical bucket, key and version into a name. *Example* — Two deliveries of v1 share a name. Version v2 gets a new execution name.
5. **Start Step Functions** — Request a Standard workflow using that name and input. *Already exists* — Inspect the existing execution. A repeated event cannot repair a failed run.
6. **Plan the complete input** — An external workflow must lock publication and freeze history. *Design* — Record the manifest, reference files and a fresh run path. One event is a trigger.
7. **EMR Spark job** — Validate CSV headers and write raw Parquet with source paths. *Input* — Load account and customer reference tables alongside the transaction history.
8. **Clean and rank** — Reject malformed amounts, deduplicate and rank versions by ID. *Stop* — Fail on conflicting versions or an empty valid history. Keep the last good report.
9. **Valid reference keys?** — Check unique keys and use anti joins to find missing references. *No • stop* — Repair duplicate accounts or missing customers before joining any amounts.
10. **Build Gold in Spark SQL** — Join successful debits to accounts, then to customer segments. *Example* — A1 maps to C1 in Retail. Group by customer, segment, day and currency.
11. **Write the snapshot** — Store rejects, Silver and Gold under the new output prefix. *Partition* — Gold uses business_date. Keep each version separate from the published path.
12. **Read-back count equal?** — Compare persisted Gold rows with the Spark result. *No • stop* — Investigate incomplete output. Rebuild in a new path before promotion.
13. **Reconcile the snapshot** — Compare eligible debits to grouped totals by currency. *Sample result* — Retail C1 has INR 60,000.00 and USD 10.25 in separate groups.
14. **Choose a serving path** — Point Athena to one validated snapshot or stage Redshift data. *Redshift* — Export unpartitioned Parquet in column order. COPY, check keys and totals, then replace in one transaction.
15. **Report the outcome** — The workflow runner must call infra/outcome.py at completion. *Monitoring* — Emit success or failure once. Check queue age and failed executions separately.

</details>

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
print('Same version reuses the name. New version changes it.')
```

**Observed after the local load**

```text
Same version reuses the name. New version changes it.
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
GROUP BY a.customer_id, c.segment, s.business_date, s.currency
ORDER BY s.currency;
```

**Observed SQLite output**

```text
customer_id | segment | business_date | currency | transactions | spending_cents
C1 | Retail | 2026-01-01 | INR | 1 | 6000000
C1 | Retail | 2026-01-01 | USD | 1 | 1025
```


Compare eligible Silver counts and amounts against Gold for each currency. Investigate any change after the joins.

## 4. Publish and recover

- **Athena.** Point readers at one validated snapshot. Scanning a parent prefix containing several runs can double totals.
- **Redshift.** Prepare unpartitioned Parquet in [the required column order](warehouse.sql). Load the temporary table, check nonempty input, uniqueness and totals in the same session. Call checked_load.replace on the same connection with independent control rows. A diagnostic SELECT alone cannot stop the next statement.
- **Monitoring.** Track queue age, failed executions, unmatched accounts, Spark join skew and publication lag. The workflow must explicitly call [the outcome reporter](infra/outcome.py) for terminal metrics. [Dispatcher tests](test_events.py) illustrate partial retry.

**Recovery rule.** If validation fails, preserve the previous report, correct the input or mapping and rebuild from a recorded snapshot. Treat successful event delivery and successful publication as separate milestones.

<!-- controls -->
## Release controls

### What prevents two events publishing competing snapshots?

A second writer with an obsolete snapshot ID is refused. A failed replacement rolls back. Replaying the original S3 notification uses the same execution name. The test sends one duplicate and one malformed dead-letter message and retains only the unresolved ID.

[Step Functions definition](workflow.asl.json) · [Snapshot controls](publication.py) · [Redshift loader](checked_load.py)

```bash
python test_controls.py
```

**Observed local output** · Python 3.12, synthetic data. Timing varies.

```text
test_approval_route (__main__.Controls.test_approval_route) ... ok
test_dead_letter_redrive (__main__.Controls.test_dead_letter_redrive) ... ok
test_lock_and_retry (__main__.Controls.test_lock_and_retry) ... ok
test_reject_before_replace (__main__.Controls.test_reject_before_replace) ... ok

----------------------------------------------------------------------
Ran 4 tests in 0.002s

OK
```

Configure a Standard workflow with a DynamoDB table keyed by string pk and substitute LockTable, FreezeArn, ComputeArn, ReconcileArn and PublishArn. Each task ARN must invoke a synchronous Lambda adapter that accepts input and execution. Freeze returns an immutable manifest URI. Compute must wait for a complete output or delegate long EMR work to a synchronous job integration. Reconcile returns an object with boolean ok. Publish must be idempotent by execution ID. Pass references rather than report rows. Adapters, service roles and the event subscriptions must be supplied in AWS.

Failure holds the owner lock for review. Before releasing it, verify the execution is terminal and compare the manifest and published snapshot. Redrive only corrected SQS envelopes. An existing failed execution needs explicit recovery. Spark verifies debit counts and cents by date and currency. For the small Redshift demo, checked_load.replace compares every incoming key with independently supplied rows inside a locked transaction.
