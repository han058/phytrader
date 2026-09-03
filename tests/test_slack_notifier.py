from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

from slack_notifier import send_slack


class SlackNotifierTest(unittest.TestCase):
    def test_successful_delivery_is_recorded_with_exact_message(self) -> None:
        response = Mock(status_code=200, text="ok")
        with tempfile.TemporaryDirectory() as directory:
            audit_path = Path(directory) / "slack_outbox.jsonl"
            with patch.dict(
                "os.environ", {"SLACK_AUDIT_PATH": str(audit_path), "SLACK_WEBHOOK_URL": "https://example.invalid"}
            ), patch("slack_notifier.requests.post", return_value=response):
                result = send_slack("title", add="body", color="#123456")

            rows = [
                json.loads(line)
                for line in audit_path.read_text(encoding="utf-8").splitlines()
            ]

        self.assertTrue(result)
        self.assertEqual([row["event"] for row in rows], ["prepared", "delivery_attempt"])
        self.assertEqual(rows[0]["message"], "title")
        self.assertEqual(rows[0]["add"], "body")
        self.assertEqual(rows[0]["delivery_id"], rows[1]["delivery_id"])
        self.assertTrue(rows[1]["ok"])
        self.assertNotIn("webhook_url", rows[0])

    def test_failed_delivery_attempt_is_also_recorded(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            audit_path = Path(directory) / "slack_outbox.jsonl"
            with patch.dict(
                "os.environ", {"SLACK_AUDIT_PATH": str(audit_path), "SLACK_WEBHOOK_URL": "https://example.invalid"}
            ), patch(
                "slack_notifier.requests.post",
                side_effect=RuntimeError("network unavailable"),
            ):
                result = send_slack("failed title", add="failed body", max_retries=1)

            rows = [
                json.loads(line)
                for line in audit_path.read_text(encoding="utf-8").splitlines()
            ]

        self.assertFalse(result)
        self.assertEqual(len(rows), 2)
        self.assertEqual(rows[1]["exception_type"], "RuntimeError")
        self.assertFalse(rows[1]["ok"])


if __name__ == "__main__":
    unittest.main()
