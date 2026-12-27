# Event-driven financial reconciliation on AWS

[![CI](https://github.com/thoratdataengineer-gif/aws-finance-reconciliation/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/thoratdataengineer-gif/aws-finance-reconciliation/actions/workflows/ci.yml)

**[Project flow and worked example](PROJECT_FLOW.md)** · Trace a repeated S3 notification and reconcile the report before publication.

Reconcile transactions with account and customer lookups. A correction to transaction 1001 changes the daily INR total from 50,000.00 to 60,000.00. USD 10.25 stays separate. Failed payments and credits are excluded.

## Detailed workflow

Follow the numbered steps down each panel. Side branches show controls, exceptions and recovery. The architecture describes the intended deployment. Sample results use synthetic records.

### 1. Route a versioned S3 event

[![Route a versioned S3 event, steps 1 to 5](workflow-1.svg)](workflow-1.svg)

[Open full size](workflow-1.svg) · [Read the code](events.py)

### 2. Build the EMR snapshot

[![Build the EMR snapshot, steps 6 to 10](workflow-2.svg)](workflow-2.svg)

[Open full size](workflow-2.svg) · [Read the code](spark_job.py)

### 3. Validate and release the report

[![Validate and release the report, steps 11 to 15](workflow-3.svg)](workflow-3.svg)

[Open full size](workflow-3.svg) · [Read the code](warehouse.sql)

## Performance and operations

[100,000-row SQL comparison](evidence/README.md) · [Query plans and raw trials](evidence/benchmark.json) · [Terraform monitoring](infra/README.md)

The CI benchmark compares the results of both query plans on each trial. Open the Spark job summary for task counts and shuffle metrics. The monitoring configuration is validated separately from a live deployment.

## Reproduce the result

Run from the repository root with Python 3.11 and synthetic data. No cloud account is required for the local runner.

```bash
python -m unittest -v
python pipeline.py
python pipeline.py
```

The second run prints replay for each input and preserves the report in report.db. Inspect the bronze, batches, versions, silver and gold objects in SQLite. The audit tuple gives input rows, newly recorded versions, rejects and repeated versions. Use `python pipeline.py data/full.csv` in a fresh checkout to inspect the initial state before processing data/changes.csv. See [sample output](example.txt).

## Correctness and recovery

* Input uses the exact CSV header in data/full.csv. Use canonical UTC timestamps and numeric sequences. Monetary columns use integer minor units internally. The sample expects two decimal places.
* A file digest protects against repeated delivery. The version ledger retains older corrections. Conflicting payloads at the same key, time and sequence stop the batch. A later valid timestamp wins, followed by numeric sequence.
* The SQLite runner commits each file atomically. Missing or extra CSV fields roll back the local file. Rows with the correct shape but invalid values are quarantined with reasons. An entirely invalid file rolls back. The Spark job checks the combined history and writes rejected rows separately.
* Both paths share contract.py, silver.sql and gold.sql. CI runs the local suite and compares Spark results to SQLite with Java 17, Python 3.11 and PySpark 3.5.6. Run `python check_spark.py` with those dependencies to reproduce the comparison.

## AWS runbook

Use versioned S3 objects with unique keys under landing/. Route ObjectCreated events through standard SNS with the envelope enabled into SQS. Enable partial batch responses and a dead-letter queue. Configure events.handler with BUCKET and WORKFLOW_ARN. The Lambda derives a stable execution name from bucket, decoded key and version. Alarm on failed Standard executions and retry failed work explicitly.

The external workflow must serialize publications, collect a complete immutable history under the input prefix and supply a unique output path. Prepare accounts.csv and customers.csv under REFS. Submit from the repository on EMR with values for HISTORY, REFS and OUTPUT.

```bash
spark-submit --master yarn --deploy-mode cluster --py-files contract.py --files silver.sql,gold.sql spark_job.py --history "$HISTORY" --refs "$REFS" --output "$OUTPUT"
```

Check row counts, rejection reasons and currency totals. Point a Glue table at the validated Gold prefix for Athena. For Redshift, materialize unpartitioned Gold in the required column order and follow warehouse.sql in a staging session. Record the successful input manifest only after reconciliation. A failed run leaves the previous published prefix available. The workflow, infrastructure and catalog promotion are external integration steps.

## Scope

This is an independent portfolio implementation using fictional data. Cloud adapters require separately provisioned resources and environment testing. Use isolated storage, scoped roles and encryption. Keep secrets and real records out of Git. The feed supports inserts and corrections. Source deletions require a separate tombstone contract.
