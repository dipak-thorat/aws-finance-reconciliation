import json
import unittest
from unittest.mock import Mock
from events import dispatch


class EventTest(unittest.TestCase):
    def setUp(self):
        self.client = Mock()
        self.client.exceptions.ExecutionAlreadyExists = FileExistsError
        s3 = {"bucket": {"name": "demo"}, "object": {"key": "landing/a+b.csv", "versionId": "v1"}}
        record = {"eventName": "ObjectCreated:Put", "s3": s3}
        self.body = json.dumps({"Message": json.dumps({"Records": [record]})})

    def test_retry(self):
        self.client.start_execution.side_effect = [None, FileExistsError()]
        for _ in range(2):
            dispatch(self.body, self.client, "demo", "arn")
        a, b = self.client.start_execution.call_args_list
        self.assertEqual(a, b)
        self.assertEqual(json.loads(a.kwargs["input"])["key"], "landing/a b.csv")

    def test_wrong_bucket(self):
        with self.assertRaises(ValueError):
            dispatch(self.body, self.client, "other", "arn")
        self.client.start_execution.assert_not_called()

    def test_unversioned_source(self):
        with self.assertRaisesRegex(ValueError, "versioned"):
            dispatch(self.body.replace("v1", "null"), self.client, "demo", "arn")
        self.client.start_execution.assert_not_called()

    def test_partial_retry(self):
        import sys
        from events import handler
        from unittest.mock import patch
        sdk = Mock()
        sdk.client.return_value = self.client
        with patch.dict(sys.modules, boto3=sdk), patch.dict("os.environ", BUCKET="demo", WORKFLOW_ARN="arn"):
            result = handler({"Records": [
                {"messageId": "ok", "body": self.body},
                {"messageId": "bad", "body": "malformed"}]}, None)
        self.assertEqual(result, {"batchItemFailures": [{"itemIdentifier": "bad"}]})
        self.client.start_execution.assert_called_once()
