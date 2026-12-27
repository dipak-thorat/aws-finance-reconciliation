"""Use SQS partial batch responses and a Standard Step Functions workflow."""
import hashlib
import json
import os
from urllib.parse import unquote_plus


def dispatch(body, client, bucket, arn):
    records = json.loads(json.loads(body)["Message"])["Records"]
    if not records:
        raise ValueError("empty notification")
    for event in records:
        item = event["s3"]["object"]
        key = unquote_plus(item["key"])
        if (event["s3"]["bucket"]["name"] != bucket or not key.startswith("landing/")
                or not key.endswith(".csv") or not event["eventName"].startswith("ObjectCreated:")):
            raise ValueError("unexpected source")
        if not item.get("versionId") or item["versionId"] == "null":
            raise ValueError("versioned input required")
        payload = json.dumps(dict(bucket=bucket, key=key, version=item["versionId"]), sort_keys=True)
        name = hashlib.sha256(payload.encode()).hexdigest()
        try:
            client.start_execution(stateMachineArn=arn, name=name, input=payload)
        except client.exceptions.ExecutionAlreadyExists:
            # Existing execution owns recovery. Monitor failed executions separately.
            continue


def handler(event, context):
    import boto3
    client = boto3.client("stepfunctions")
    failed = []
    for message in event["Records"]:
        try:
            dispatch(message["body"], client, os.environ["BUCKET"], os.environ["WORKFLOW_ARN"])
        except Exception:
            failed.append({"itemIdentifier": message["messageId"]})
    return {"batchItemFailures": failed}
