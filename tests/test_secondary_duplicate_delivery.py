"""Tests for primary → secondary Eng_final solution copy."""

import os
import tempfile
import unittest
from pathlib import Path

import pandas as pd

from secondary_duplicate_delivery import (
    apply_secondary_copies_to_frames,
    build_campaign_primary_delivery_index,
    copy_secondary_solutions_for_wave,
    lookup_primary_delivery,
    plan_secondary_copies_for_wave,
    solution_fingerprint,
    split_mapping_key,
    sync_secondaries_into_working,
)
from wave_delivery_export import DELIVERY_COLUMNS


class SplitMappingKeyTests(unittest.TestCase):
    def test_split(self):
        q, v = split_mapping_key("aaa::111")
        self.assertEqual((q, v), ("aaa", "111"))


class SecondaryCopyLogicTests(unittest.TestCase):
    def test_insert_when_secondary_missing(self):
        primary_sol = "### answer\n![](https://lmm-bucket-public/x/y.png)"
        frames = {
            "STREAM_A": pd.DataFrame(
                [
                    {
                        "question_id": "primary-q",
                        "version_id": "1",
                        "stream": "STREAM_A",
                        "llm_solution_text_with_images": primary_sol,
                        "inline_image_content_ids": "{}",
                    }
                ]
            )
        }
        from secondary_duplicate_delivery import PlannedChange, PrimaryDeliveryRow

        index = {
            "primary-q::1": PrimaryDeliveryRow(
                question_id="primary-q",
                version_id="1",
                stream="STREAM_A",
                llm_solution_text_with_images=primary_sol,
                inline_image_content_ids='{"0":{"content_id":"c","url":"https://lmm-bucket-public/x/y.png"}}',
                source_wave="w099",
                source_file="/tmp/f.csv",
            )
        }
        plans = [
            PlannedChange(
                action="insert",
                secondary_key="sec-q::2",
                primary_key="primary-q::1",
                stream="STREAM_A",
                target_file="/tmp/f.csv",
                new_solution_fp=solution_fingerprint(primary_sol),
            )
        ]
        out, stats = apply_secondary_copies_to_frames(plans, frames, index, dry_run=False)
        self.assertEqual(stats.inserted, 1)
        row = out["STREAM_A"].iloc[-1]
        self.assertEqual(row["question_id"], "sec-q")
        self.assertEqual(row["version_id"], "2")
        self.assertEqual(row["llm_solution_text_with_images"], primary_sol)

    def test_replace_wrong_secondary_solution(self):
        primary_sol = "PRIMARY_TEXT"
        wrong = "OLD_SECONDARY"
        frames = {
            "STREAM_A": pd.DataFrame(
                [
                    {
                        "question_id": "sec-q",
                        "version_id": "2",
                        "stream": "STREAM_A",
                        "llm_solution_text_with_images": wrong,
                        "inline_image_content_ids": "{}",
                    }
                ]
            )
        }
        from secondary_duplicate_delivery import PlannedChange, PrimaryDeliveryRow

        index = {
            "primary-q::1": PrimaryDeliveryRow(
                question_id="primary-q",
                version_id="1",
                stream="STREAM_A",
                llm_solution_text_with_images=primary_sol,
                inline_image_content_ids="{}",
                source_wave="w099",
                source_file="/tmp/f.csv",
            )
        }
        plans = [
            PlannedChange(
                action="replace",
                secondary_key="sec-q::2",
                primary_key="primary-q::1",
                stream="STREAM_A",
                target_file="/tmp/f.csv",
                old_solution_fp=solution_fingerprint(wrong),
                new_solution_fp=solution_fingerprint(primary_sol),
            )
        ]
        out, stats = apply_secondary_copies_to_frames(plans, frames, index, dry_run=False)
        self.assertEqual(stats.replaced, 1)
        self.assertEqual(out["STREAM_A"].iloc[0]["llm_solution_text_with_images"], primary_sol)

    def test_skip_when_already_matches(self):
        sol = "SAME"
        frames = {
            "STREAM_A": pd.DataFrame(
                [
                    {
                        "question_id": "sec-q",
                        "version_id": "2",
                        "stream": "STREAM_A",
                        "llm_solution_text_with_images": sol,
                        "inline_image_content_ids": "{}",
                    }
                ]
            )
        }
        from secondary_duplicate_delivery import PlannedChange, PrimaryDeliveryRow

        index = {
            "p::1": PrimaryDeliveryRow(
                question_id="p",
                version_id="1",
                stream="STREAM_A",
                llm_solution_text_with_images=sol,
                inline_image_content_ids="{}",
                source_wave="w099",
                source_file="/tmp/f.csv",
            )
        }
        plans = [
            PlannedChange(
                action="skip_ok",
                secondary_key="sec-q::2",
                primary_key="p::1",
                stream="STREAM_A",
                target_file="/tmp/f.csv",
            )
        ]
        out, stats = apply_secondary_copies_to_frames(plans, frames, index, dry_run=False)
        self.assertEqual(stats.already_ok, 1)
        self.assertEqual(len(out["STREAM_A"]), 1)


class WorkingSecondarySyncTests(unittest.TestCase):
    def test_sync_skips_when_primary_not_in_eng_final(self):
        import tempfile
        from pathlib import Path

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            wdir = waves_root_dir(root) / "w001"
            wdir.mkdir(parents=True)
            (wdir / "secondary_mapping_skipped.csv").write_text(
                "wave_id,identity_key,primary_key,question_id,version_id,batch_line_id,dropped_at\n"
                "w001,sec-q::2,pri-q::1,sec-q,2,sec-q__2,2026-01-01\n",
                encoding="utf-8",
            )
            pd.DataFrame(
                [
                    {
                        "question_id": "pri-q",
                        "version_id": "1",
                        "diagram_required": "yes",
                        "pipeline_status": "verified",
                        "tech_judge_overall_verdict": "pass",
                        "lmm_upload_status": "uploaded",
                        "solution_final": "PRIMARY",
                    }
                ]
            ).to_parquet(wdir / "working.parquet")
            st = sync_secondaries_into_working(wdir, root, dry_run=True)
            self.assertEqual(st.working_inserted, 0)
            self.assertEqual(st.primary_not_shippable, 1)


class W001ExampleDryRunTests(unittest.TestCase):
    """Uses real campaign files when present (read-only dry-run)."""

    @classmethod
    def setUpClass(cls):
        cls.root = Path(__file__).resolve().parent.parent
        cls.w001 = cls.waves_root_dir(root) / "w001"
        cls.example_primary = "3f52b12f-afed-11ee-8d4d-86c3d2487f1d::1729175830857"
        cls.example_secondary_q = "00080e96-b006-11ee-8d4d-86c3d2487f1d"
        cls.example_secondary_v = "1730288543072"

    def test_primary_exists_in_campaign_index(self):
        if not (self.waves_root_dir(root)).is_dir():
            self.skipTest("no waves dir")
        index = build_campaign_primary_delivery_index(self.root)
        row = lookup_primary_delivery(self.example_primary, index)
        if row is None:
            self.skipTest("primary not in any Eng_final yet")
        self.assertTrue(row.llm_solution_text_with_images)
        self.assertEqual(row.question_id, "3f52b12f-afed-11ee-8d4d-86c3d2487f1d")

    def test_dry_run_w001_plans_insert_for_example(self):
        if not (self.w001 / "secondary_mapping_skipped.csv").is_file():
            self.skipTest("no w001 secondary list")
        if not list(self.w001.glob("Eng_final_image_*.csv")):
            self.skipTest("no w001 Eng_final")
        index = build_campaign_primary_delivery_index(self.root)
        if lookup_primary_delivery(self.example_primary, index) is None:
            self.skipTest("primary not shipped")
        plans, stats, _ = plan_secondary_copies_for_wave(self.w001, self.root, primary_index=index)
        example = [
            p
            for p in plans
            if p.secondary_key.endswith(f"{self.example_secondary_q}::{self.example_secondary_v}")
            or self.example_secondary_q in p.secondary_key
        ]
        self.assertTrue(example, "expected example secondary in plan list")
        self.assertIn(example[0].action, ("insert", "replace", "skip_ok", "primary_missing"))

    def test_copy_secondary_solutions_dry_run_w001(self):
        if not (self.w001 / "secondary_mapping_skipped.csv").is_file():
            self.skipTest("no w001 secondary list")
        rep = copy_secondary_solutions_for_wave(self.root, "w001", dry_run=True)
        self.assertEqual(rep["wave_id"], "w001")
        self.assertTrue(rep["dry_run"])
        st = rep["stats"]
        self.assertGreater(st["secondaries_in_wave"], 0)


if __name__ == "__main__":
    unittest.main()
