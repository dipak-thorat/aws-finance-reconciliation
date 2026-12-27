# Event-driven financial reconciliation on AWS

[![CI](https://github.com/thoratdataengineer-gif/aws-finance-reconciliation/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/thoratdataengineer-gif/aws-finance-reconciliation/actions/workflows/ci.yml)

**[Project flow and worked example](PROJECT_FLOW.md)** · Trace a repeated S3 notification and reconcile the report before publication.

Reconcile transactions with account and customer lookups. A correction to transaction 1001 changes the daily INR total from 50,000.00 to 60,000.00. USD 10.25 stays separate. Failed payments and credits are excluded.

<!-- controls -->
**28 local tests passed** · [Failure and recovery example](PROJECT_FLOW.md#release-controls) · [Test code](test_controls.py)

What prevents two events publishing competing snapshots? A second writer with an obsolete snapshot ID is refused. A failed replacement rolls back. Replaying the original S3 notification uses the same execution name. The test sends one duplicate and one malformed dead-letter message and retains only the unresolved ID.

<!-- end controls -->

## Detailed workflow

[![AWS Finance Reconciliation flowchart with decisions and recovery paths](workflow.svg)](workflow.svg)

[Open the full-size flowchart](workflow.svg) · [events.py](events.py) · [spark_job.py](spark_job.py) · [warehouse.sql](warehouse.sql)

Diamonds show decisions, cylinders show storage and dashed arrows show retry paths. This design uses synthetic examples. Managed cloud services require separate validation.

[Storage and consumers](PROJECT_FLOW.md#storage-and-consumers)

## Performance and operations

[100,000-row SQL comparison](evidence/README.md) · [Query plans and raw trials](evidence/benchmark.json) · [Terraform monitoring](infra/README.md)

The CI benchmark compares the results of both query plans on each trial. Open the Spark job summary for task counts and shuffle metrics. The monitoring configuration is validated separately from a live deployment.

## Reproduce the result

Run from the repository root with Python 3.11 and synthetic data. No cloud account is required for the local runner.

### Check the Gold report

Run this command from the repository root. It loads the synthetic files into a fresh SQLite database, prints Gold and tests the [walkthrough queries](PROJECT_FLOW.md). It does not change saved data.

```bash
python -u test_workflow_output.py
```

**Observed output**

```text
customer_id | segment | business_date | currency | transactions | spending_cents
C1 | Retail | 2026-01-01 | INR | 1 | 6000000
C1 | Retail | 2026-01-01 | USD | 1 | 1025
.
----------------------------------------------------------------------
Ran 1 test in 0.004s

OK
```

<details>
<summary>Read the SQL and its result</summary>

```sql
SELECT * FROM gold ORDER BY customer_id, segment, business_date, currency;
```

```text
customer_id | segment | business_date | currency | transactions | spending_cents
C1 | Retail | 2026-01-01 | INR | 1 | 6000000
C1 | Retail | 2026-01-01 | USD | 1 | 1025
```

</details>

### Reproduce the local run

These results use a clean checkout and Python 3.12. Amounts in cents use two decimal places. Runtime varies. The cloud workflow above describes the deployment design.

Run the local suite, including the workflow output check

```bash
python -m unittest -v
```

**Observed output summary**

```text
Ran 28 tests in 0.064s

OK
```

Load both input files

```bash
python pipeline.py
```

**Observed output**

```text
data/full.csv (6, 4, 1, 1)
data/changes.csv (1, 1, 0, 0)
{"customer_id": "C1", "segment": "Retail", "business_date": "2026-01-01", "currency": "INR", "transactions": 1, "spending_cents": 6000000}
{"customer_id": "C1", "segment": "Retail", "business_date": "2026-01-01", "currency": "USD", "transactions": 1, "spending_cents": 1025}
```

Replay the same files

```bash
python pipeline.py
```

**Observed output**

```text
data/full.csv replay
data/changes.csv replay
{"customer_id": "C1", "segment": "Retail", "business_date": "2026-01-01", "currency": "INR", "transactions": 1, "spending_cents": 6000000}
{"customer_id": "C1", "segment": "Retail", "business_date": "2026-01-01", "currency": "USD", "transactions": 1, "spending_cents": 1025}
```

The second pipeline run prints replay for each input and preserves the report in report.db. Inspect the bronze, batches, versions, silver and gold objects in SQLite. The audit tuple gives input rows, newly recorded versions, rejects and repeated versions. Use `python pipeline.py data/full.csv` in a fresh checkout to inspect the initial state before processing data/changes.csv. See [sample output](example.txt).

## Correctness and recovery

* Input uses the exact CSV header in data/full.csv. Use canonical UTC timestamps and numeric sequences. Monetary columns use integer minor units internally. The sample expects two decimal places.
* A file digest protects against repeated delivery. The version ledger retains older corrections. Conflicting payloads at the same key, time and sequence stop the batch. A later valid timestamp wins, followed by numeric sequence.
* The SQLite runner commits each file atomically. Missing or extra CSV fields roll back the local file. Rows with the correct shape but invalid values are quarantined with reasons. An entirely invalid file rolls back. The Spark job checks the combined history and writes rejected rows separately.
* Both paths share contract.py, silver.sql and gold.sql. CI runs the local suite and compares Spark results to SQLite with Java 17, Python 3.11 and PySpark 3.5.6. Run `python check_spark.py` with those dependencies to reproduce the comparison.

## AWS runbook

Use versioned S3 objects with unique keys under landing/. Route ObjectCreated events through standard SNS with the envelope enabled into SQS. Enable partial batch responses and a dead-letter queue. Configure events.handler with BUCKET and WORKFLOW_ARN. The Lambda derives a stable execution name from bucket, decoded key and version. Alarm on failed Standard executions and retry failed work explicitly.

The workflow.asl.json template requires configured task ARNs and a DynamoDB lock table. Its tasks must serialize publications, collect a complete immutable history under the input prefix and supply a unique output path. Prepare accounts.csv and customers.csv under REFS. Submit from the repository on EMR with values for HISTORY, REFS and OUTPUT.

```bash
spark-submit --master yarn --deploy-mode cluster --py-files contract.py --files silver.sql,gold.sql spark_job.py --history "$HISTORY" --refs "$REFS" --output "$OUTPUT"
```

Check row counts, rejection reasons and currency totals. Point a Glue table at the validated Gold prefix for Athena. For Redshift, materialize unpartitioned Gold in the required column order and run warehouse.sql in a staging session and call checked_load.replace with independent control rows on the same connection. Record the successful input manifest only after reconciliation. A failed run leaves the previous published prefix available. The workflow, infrastructure and catalog promotion are external integration steps.

## Scope

This is an independent portfolio implementation using fictional data. Cloud adapters require separately provisioned resources and environment testing. Use isolated storage, scoped roles and encryption. Keep secrets and real records out of Git. The feed supports inserts and corrections. Source deletions require a separate tombstone contract.
