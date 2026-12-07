"""OpenAI bio batch terminal / reconcile helpers."""

from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

from openai_image_batch import (
    harvest_openai_image_jobs,
    load_openai_jobs_list,
    mark_openai_job_harvested,
    openai_batch_is_inflight,
    openai_batch_is_terminal,
    poll_image_batch,
    reconcile_openai_bio_jobs,
    refresh_openai_job_sidecars,
)


class OpenAiBioReconcileTests(unittest.TestCase):
    def test_terminal_status_helpers(self):
        self.assertTrue(openai_batch_is_terminal("completed"))
        self.assertTrue(openai_batch_is_terminal("failed"))
        self.assertFalse(openai_batch_is_terminal("in_progress"))
        self.assertTrue(openai_batch_is_inflight("finalizing"))
        self.assertFalse(openai_batch_is_inflight("completed"))

    def test_poll_image_batch_returns_immediately_when_terminal(self):
        client = MagicMock()
        batch = SimpleNamespace(id="batch_x", status="completed")
        client.batches.retrieve.return_value = batch
        with patch("openai_image_batch.write_openai_job_sidecar"):
            out = poll_image_batch(client, "batch_x", interval_s=0.01, timeout_s=5.0)
        self.assertEqual(out.status, "completed")
        self.assertEqual(client.batches.retrieve.call_count, 1)

    def test_mark_openai_job_harvested(self):
        with tempfile.TemporaryDirectory() as td:
            stage = Path(td)
            jobs_path = stage / "openai_jobs.json"
            jobs_path.write_text(
                json.dumps([{"batch_id": "batch_a", "status": "completed", "jsonl": "x.jsonl"}]),
                encoding="utf-8",
            )
            mark_openai_job_harvested(stage, "batch_a")
            jobs = load_openai_jobs_list(stage)
            self.assertTrue(jobs[0].get("local_harvested"))

    def test_reconcile_clears_when_no_inflight_at_api(self):
        with tempfile.TemporaryDirectory() as td:
            stage = Path(td)
            wdir = stage.parent
            jobs_path = stage / "openai_jobs.json"
            jobs_path.write_text(
                json.dumps(
                    [
                        {
                            "batch_id": "batch_done",
                            "status": "completed",
                            "jsonl": "shard.jsonl",
                            "custom_ids": ["id1"],
                            "local_harvested": True,
                        }
                    ]
                ),
                encoding="utf-8",
            )
            client = MagicMock()
            with patch("openai_image_batch.refresh_openai_job_sidecars", return_value=(set(), {"batch_done"})):
                saved, errors, still = reconcile_openai_bio_jobs(
                    client, stage, stage / "png", wdir, done_ids={"id1"}
                )
            self.assertEqual(saved, {})
            self.assertEqual(still, set())

    def test_refresh_marks_completed_sidecar_as_done(self):
        with tempfile.TemporaryDirectory() as td:
            stage = Path(td)
            jobs_path = stage / "openai_jobs.json"
            jobs_path.write_text(
                json.dumps([{"batch_id": "batch_z", "status": "in_progress", "jsonl": "z.jsonl"}]),
                encoding="utf-8",
            )
            client = MagicMock()
            client.batches.retrieve.return_value = SimpleNamespace(
                id="batch_z", status="completed", request_counts=SimpleNamespace(completed=1, failed=0, total=1)
            )
            with patch("openai_image_batch.write_openai_job_sidecar"):
                inflight, done = refresh_openai_job_sidecars(client, stage)
            self.assertNotIn("batch_z", inflight)
            self.assertIn("batch_z", done)

    def test_harvest_skips_local_harvested_when_parquet_has_ids(self):
        with tempfile.TemporaryDirectory() as td:
            stage = Path(td)
            wdir = Path(td) / "w001"
            wdir.mkdir()
            (stage / "shard.jsonl").write_text(
                '{"custom_id":"line_a","method":"POST","url":"/v1/images/edits","body":{}}\n',
                encoding="utf-8",
            )
            jobs_path = stage / "openai_jobs.json"
            jobs_path.write_text(
                json.dumps(
                    [
                        {
                            "batch_id": "batch_h",
                            "status": "completed",
                            "jsonl": "shard.jsonl",
                            "custom_ids": ["line_a"],
                            "local_harvested": True,
                        }
                    ]
                ),
                encoding="utf-8",
            )
            client = MagicMock()
            saved, errors, inflight, _ = harvest_openai_image_jobs(
                client, stage, stage / "out", wdir, done_ids={"line_a"}
            )
            self.assertEqual(saved, {})
            self.assertEqual(inflight, set())
            client.batches.retrieve.assert_not_called()


if __name__ == "__main__":
    unittest.main()
