"""Pure-function tests: no network, no Vertex, no OpenAI."""

from __future__ import annotations

import json
import os
import re
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import pandas as pd

from judge_parse import parse_judge_response, pipeline_status, salvage_judge_dataframe
from gds_schema import batch_line_id, is_diagram_yes, normalize_field
from jsonl_pack import pack_record_sizes
from skip_ok import skip_mask
from subject_map import canonicalize_subject
from wave_campaign import waves_root_dir
from wave_io import validate_wave_id


class ValidateWaveIdTests(unittest.TestCase):
    def test_canonical_three_digit(self):
        self.assertEqual(validate_wave_id("w010"), "w010")
        self.assertEqual(validate_wave_id("W001"), "w001")

    def test_typo_extra_zero_normalized(self):
        self.assertEqual(validate_wave_id("w0010"), "w010")
        self.assertEqual(validate_wave_id("w0016"), "w016")


class NormalizeFieldTests(unittest.TestCase):
    def test_na_tokens(self):
        self.assertEqual(normalize_field("n/a"), "")
        self.assertEqual(normalize_field("None"), "")
        self.assertEqual(normalize_field("  Physics  "), "Physics")

    def test_is_diagram_yes(self):
        self.assertTrue(is_diagram_yes("Yes"))
        self.assertTrue(is_diagram_yes("y"))
        self.assertFalse(is_diagram_yes("No"))
        self.assertFalse(is_diagram_yes("error"))


class BatchLineIdTests(unittest.TestCase):
    def test_qid_vid(self):
        row = pd.Series({"question_id": "Q1", "version_id": "v2"})
        self.assertEqual(batch_line_id(row, 3), "Q1__v2")

    def test_fallback_row_index(self):
        row = pd.Series({"question_id": "", "version_id": ""})
        self.assertEqual(batch_line_id(row, 4), "row_0004")


class CanonicalizeSubjectTests(unittest.TestCase):
    def test_served(self):
        self.assertEqual(canonicalize_subject("biology/zoology"), "Biology")
        self.assertEqual(canonicalize_subject("Mental Ability"), "Maths")
        self.assertEqual(canonicalize_subject("chemistry/pc"), "Chemistry")

    def test_ignored(self):
        self.assertEqual(canonicalize_subject("English"), "")
        self.assertEqual(canonicalize_subject("None"), "")
        self.assertEqual(canonicalize_subject(""), "")


class ParseJudgeTests(unittest.TestCase):
    def test_clean_json(self):
        payload = parse_judge_response('{"overall_verdict": "Fail", "x": 1}')
        self.assertEqual(payload["overall_verdict"], "Fail")

    def test_fenced(self):
        payload = parse_judge_response("```json\n{\"overall_verdict\": \"Pass\"}\n```")
        self.assertEqual(payload["overall_verdict"], "Pass")

    def test_trailing_junk(self):
        payload = parse_judge_response('{"overall_verdict": "Fail"} extra')
        self.assertEqual(payload["overall_verdict"], "Fail")

    def test_broken_json_with_pi(self):
        blob = '{"overall_verdict": "Fail", "note": "circumference 2\\pi r"}'
        payload = parse_judge_response(blob)
        self.assertEqual(payload["overall_verdict"], "Fail")

    def test_unparseable(self):
        payload = parse_judge_response("not json at all")
        self.assertEqual(payload["overall_verdict"], "ERROR")

    def test_spaced_overall_verdict_key_recovers_pass(self):
        blob = '{\n "correctness": {},\n "over all_verdict": "Pass "\n}'
        payload = parse_judge_response(blob)
        self.assertEqual(payload["overall_verdict"], "Pass")


class PipelineStatusTests(unittest.TestCase):
    def test_classifier_error_not_judge(self):
        row = pd.Series({"diagram_required": "error", "tech_judge_overall_verdict": ""})
        self.assertEqual(pipeline_status(row), "classifier_error")

    def test_no_diagram(self):
        row = pd.Series({"diagram_required": "No"})
        self.assertEqual(pipeline_status(row), "no_diagram")

    def test_verified(self):
        row = pd.Series(
            {
                "diagram_required": "Yes",
                "tech_judge_overall_verdict": "Pass",
                "tech_judge_overall_verdict_after_retry": "",
            }
        )
        self.assertEqual(pipeline_status(row), "verified")

    def test_judge_parse_error_not_api_error(self):
        row = pd.Series(
            {
                "diagram_required": "Yes",
                "subject": "Physics",
                "tech_judge_overall_verdict": "ERROR",
                "tech_judge_overall_verdict_after_retry": "",
                "svg_code": "<svg/>",
            }
        )
        self.assertEqual(pipeline_status(row), "judge_parse_error")

    def test_bio_without_image_is_pending_during_overlap(self):
        row = pd.Series(
            {
                "diagram_required": "Yes",
                "subject": "Biology",
                "tech_judge_overall_verdict": "",
                "gpt_image_path": "",
                "gpt_image_gcs_uri": "",
                "bio_image_batch_status": "",
            }
        )
        self.assertEqual(pipeline_status(row), "pending")

    def test_bio_batch_error_is_generation_error(self):
        row = pd.Series(
            {
                "diagram_required": "Yes",
                "subject": "Biology",
                "tech_judge_overall_verdict": "",
                "gpt_image_path": "",
                "gpt_image_gcs_uri": "",
                "bio_image_batch_status": "error",
            }
        )
        self.assertEqual(pipeline_status(row), "generation_error")


class SalvageJudgeTests(unittest.TestCase):
    def test_recovers_from_error_wrapper(self):
        raw = '{"overall_verdict": "Fail", "note": "2\\pi r"}'
        df = pd.DataFrame(
            [
                {
                    "tech_judge_json": json.dumps({"overall_verdict": "ERROR", "raw": raw}),
                    "tech_judge_overall_verdict": "ERROR",
                    "tech_judge_json_after_retry": "",
                    "tech_judge_overall_verdict_after_retry": "",
                }
            ]
        )
        out, summary = salvage_judge_dataframe(df)
        self.assertEqual(out.loc[0, "tech_judge_overall_verdict"], "Fail")
        self.assertGreaterEqual(summary["repaired"], 1)


class SkipMaskTests(unittest.TestCase):
    def test_classifier_skip_ok(self):
        df = pd.DataFrame(
            [
                {
                    "diagram_required": "Yes",
                    "classifier_batch_status": "ok",
                    "subject": "Physics",
                },
                {
                    "diagram_required": "",
                    "classifier_batch_status": "error",
                    "subject": "Physics",
                },
            ]
        )
        mask = skip_mask(df, "classifier")
        self.assertTrue(bool(mask.iloc[0]))
        self.assertFalse(bool(mask.iloc[1]))


class JsonlPackTests(unittest.TestCase):
    def test_bytes_and_hard_cap(self):
        packed = pack_record_sizes([50, 250, 40], max_lines=10, pack_bytes=100, hard_bytes=200)
        self.assertEqual(packed.oversized, [1])
        self.assertEqual(packed.shards, [[0, 2]])

    def test_line_cap(self):
        packed = pack_record_sizes([10, 10, 10], max_lines=2, pack_bytes=1000, hard_bytes=2000)
        self.assertEqual(packed.shards, [[0, 1], [2]])


class OpenAIEnqueueTokenPackTests(unittest.TestCase):
    def test_default_cap_band(self):
        from jsonl_pack import OPENAI_IMAGE_MAX_ENQUEUE_TOKENS_DEFAULT, openai_image_enqueue_token_limit

        self.assertGreaterEqual(OPENAI_IMAGE_MAX_ENQUEUE_TOKENS_DEFAULT, 100_000)
        self.assertLessEqual(OPENAI_IMAGE_MAX_ENQUEUE_TOKENS_DEFAULT, 900_000)
        with patch.dict(os.environ, {}, clear=False):
            os.environ.pop("OPENAI_IMAGE_MAX_ENQUEUE_TOKENS", None)
            self.assertEqual(openai_image_enqueue_token_limit(), OPENAI_IMAGE_MAX_ENQUEUE_TOKENS_DEFAULT)

    def test_split_stays_under_cap(self):
        from jsonl_pack import estimated_jsonl_line_enqueue_tokens, split_records_by_estimated_enqueue_tokens

        recs = [(i, b"x" * 8000, str(i)) for i in range(20)]
        cap = 10_000
        shards = split_records_by_estimated_enqueue_tokens(recs, max_tokens=cap)
        for shard in shards:
            total = sum(estimated_jsonl_line_enqueue_tokens(raw) for _, raw, _ in shard)
            if len(shard) == 1:
                continue
            self.assertLessEqual(total, cap)


class OpenAIJsonlIdTests(unittest.TestCase):
    def test_jsonl_custom_ids(self):
        import tempfile
        from pathlib import Path

        from jsonl_pack import jsonl_custom_ids

        p = Path(tempfile.mkdtemp()) / "t.jsonl"
        p.write_text('{"custom_id": "a"}\n{"custom_id": "b"}\n\n', encoding="utf-8")
        self.assertEqual(jsonl_custom_ids(p), ["a", "b"])


class OpenAIEditSourceTests(unittest.TestCase):
    def test_never_returns_gs(self):
        from jsonl_pack import resolve_openai_edit_source

        local, http = resolve_openai_edit_source(
            local_path="",
            gcs_uri="gs://bucket/x.png",
            http_url="https://example.com/q.png",
        )
        self.assertEqual(local, "")
        self.assertEqual(http, "https://example.com/q.png")
        local2, http2 = resolve_openai_edit_source(
            local_path="",
            gcs_uri="gs://bucket/x.png",
            http_url="",
        )
        self.assertEqual((local2, http2), ("", ""))


class OpenAIVendorFailNoteTests(unittest.TestCase):
    def test_keeps_token_limit_when_later_error(self):
        from jsonl_pack import note_openai_vendor_fail

        s = note_openai_vendor_fail("token_limit_exceeded", "download failed")
        self.assertIn("token_limit", s.lower())
        self.assertIn("download", s.lower())


class BatchLiveCountTests(unittest.TestCase):
    def test_vertex_completion_stats(self):
        from batch_live import extract_vertex_line_counts, format_live_counts

        job = {
            "state": "JOB_STATE_RUNNING",
            "completion_stats": {
                "successful_count": 2442,
                "failed_count": 40,
                "incomplete_count": 331,
            },
        }
        counts = extract_vertex_line_counts(job)
        self.assertEqual(counts["succeeded"], 2442)
        self.assertEqual(counts["failed"], 40)
        self.assertEqual(counts["incomplete"], 331)
        self.assertEqual(counts["total"], 2813)
        self.assertIn("40 fail", format_live_counts("JOB_STATE_RUNNING", counts))

    def test_vertex_camel_case(self):
        from batch_live import extract_vertex_line_counts

        job = {"completionStats": {"successfulCount": "10", "failedCount": "2", "incompleteCount": "3"}}
        counts = extract_vertex_line_counts(job)
        self.assertEqual(counts["failed"], 2)
        self.assertEqual(counts["total"], 15)

    def test_openai_request_counts(self):
        from batch_live import extract_openai_line_counts

        batch = {"status": "in_progress", "request_counts": {"completed": 8, "failed": 1, "total": 20}}
        counts = extract_openai_line_counts(batch)
        self.assertEqual(counts["succeeded"], 8)
        self.assertEqual(counts["failed"], 1)
        self.assertEqual(counts["incomplete"], 11)


class MaterializeWorkerCountTests(unittest.TestCase):
    def test_clamp(self):
        from batch_stages import materialize_worker_count

        with patch.dict(os.environ, {"MATERIALIZE_WORKERS": "8"}, clear=False):
            self.assertEqual(materialize_worker_count(), 8)
        with patch.dict(os.environ, {"MATERIALIZE_WORKERS": "99"}, clear=False):
            self.assertEqual(materialize_worker_count(), 32)
        with patch.dict(os.environ, {"MATERIALIZE_WORKERS": "0"}, clear=False):
            self.assertEqual(materialize_worker_count(), 1)


class SvgDimensionSanitizeTests(unittest.TestCase):
    def test_newline_inside_number(self):
        from solution_png_export import parse_dimension

        self.assertEqual(parse_dimension("15\n8"), 158.0)
        self.assertEqual(parse_dimension(" 12.5px "), 12.5)

    def test_split_attribute_and_newline_in_tag(self):
        from solution_png_export import sanitize_svg_for_materialize

        raw = (
            '<svg viewBox="0 0 100 80" width="100%" height="auto">\n'
            '<marker markerWidth="6" marker\nHeight="6"/>\n'
            '<text x="15\n8" y="20">A</text>\n'
            "</svg>"
        )
        cleaned = sanitize_svg_for_materialize(raw)
        self.assertIn("markerHeight=", cleaned)
        self.assertNotIn("marker Height", cleaned)
        self.assertIn('x="158"', cleaned)
        self.assertNotIn("15\n8", cleaned)

    def test_combining_vector_arrow_becomes_bmp_arrow(self):
        from solution_png_export import flatten_export_missing_math_marks

        raw = '<text>B&#8407;</text><text>B\u20d7</text>'
        cleaned = flatten_export_missing_math_marks(raw)
        self.assertIn("B\u2192", cleaned)
        self.assertNotIn("\u20d7", cleaned)
        self.assertNotIn("8407", cleaned)

    def test_viewbox_expand_is_capped_per_side(self):
        from solution_png_export import (
            VIEWBOX_EXPAND_MAX_SIDE,
            expand_svg_viewbox_for_export,
            normalize_svg_for_export,
            _parse_viewbox_tuple,
        )

        svg = (
            '<svg viewBox="0 0 520 300" width="520" height="300">'
            '<text x="500" y="20" text-anchor="start" font-size="14">'
            + ("LONG" * 40)
            + "</text></svg>"
        )
        expanded = expand_svg_viewbox_for_export(normalize_svg_for_export(svg), padding=16)
        vx, vy, vw, vh = _parse_viewbox_tuple(expanded)
        self.assertGreaterEqual(vx, -VIEWBOX_EXPAND_MAX_SIDE - 0.1)
        self.assertLessEqual(vw, 520 + VIEWBOX_EXPAND_MAX_SIDE + 16 + 0.1)

    def test_newline_inside_hex_color(self):
        from solution_png_export import sanitize_svg_for_materialize

        raw = '<rect width="480" height="340" fill="#\nffffff"/>'
        cleaned = sanitize_svg_for_materialize(raw)
        self.assertIn('fill="#ffffff"', cleaned)
        self.assertNotIn('fill="#\n', cleaned)

    def test_viewbox_newline_parse_no_crash(self):
        from solution_png_export import _parse_viewbox_tuple, normalize_svg_for_export

        svg = '<svg viewBox="0 0 15\n8 200" width="100%" height="auto"></svg>'
        vx, vy, vw, vh = _parse_viewbox_tuple(normalize_svg_for_export(svg))
        self.assertEqual((vx, vy, vw, vh), (0.0, 0.0, 158.0, 200.0))

    def test_percent_auto_viewport_equals_viewbox(self):
        from solution_png_export import extract_svg_dimensions, normalize_svg_for_export

        svg = '<svg viewBox="0 0 640 480" width="100%" height="auto"><rect width="10" height="10"/></svg>'
        width, height = extract_svg_dimensions(normalize_svg_for_export(svg))
        self.assertEqual(width, 640.0)
        self.assertEqual(height, 480.0)
        tag = re.search(r"<svg[^>]*>", normalize_svg_for_export(svg)).group(0)
        self.assertIn('width="640"', tag)
        self.assertIn('height="480"', tag)
        self.assertNotIn("%", tag)
        self.assertNotIn("auto", tag.lower())

    def test_white_png_sanity_code(self):
        from io import BytesIO

        from PIL import Image

        from solution_png_export import classify_png_sanity_failure, validate_png_render_sanity

        buf = BytesIO()
        Image.new("RGB", (240, 180), (255, 255, 255)).save(buf, format="PNG")
        ok, msg = validate_png_render_sanity(buf.getvalue())
        self.assertFalse(ok)
        self.assertEqual(classify_png_sanity_failure(msg), "png_blank_white")

    def test_sparse_line_diagram_not_blank(self):
        from io import BytesIO

        from PIL import Image, ImageDraw

        from solution_png_export import validate_png_render_sanity

        img = Image.new("RGB", (1000, 880), (255, 255, 255))
        draw = ImageDraw.Draw(img)
        draw.line((80, 440, 920, 440), fill=(20, 20, 20), width=2)
        draw.ellipse((490, 420, 530, 460), fill=(30, 80, 200))
        buf = BytesIO()
        img.save(buf, format="PNG")
        ok, msg = validate_png_render_sanity(buf.getvalue())
        self.assertTrue(ok, msg)

    def test_fitz_only_when_chromium_missing(self):
        from solution_png_export import is_chromium_launch_error

        self.assertTrue(
            is_chromium_launch_error(
                RuntimeError("Executable doesn't exist at /missing/chrome")
            )
        )
        self.assertFalse(is_chromium_launch_error(RuntimeError("Failed to open stream")))
        self.assertFalse(is_chromium_launch_error(RuntimeError("XML parse error")))

    def test_padded_does_not_preflight_fitz(self):
        import inspect

        from solution_png_export import render_svg_png_judge_pixels, svg_to_png_bytes_padded

        src = inspect.getsource(svg_to_png_bytes_padded) + inspect.getsource(
            render_svg_png_judge_pixels
        )
        self.assertNotIn("preflight_svg_export", src)


class VertexCostLabelTests(unittest.TestCase):
    def test_wave_and_stage_tokens(self):
        from vertex_batch import vertex_cost_labels

        with patch.dict(os.environ, {"WAVE_ID": "w003", "WAVE_CURRENT_STEP": "pcm-svg"}, clear=False):
            labels = vertex_cost_labels(stage="pcm_retry", model="gemini-3.7-flash")
        self.assertEqual(labels["svg_pipeline"], "inline-solution-images")
        self.assertEqual(labels["wave"], "w003")
        self.assertEqual(labels["stage"], "pcm_retry")
        self.assertEqual(labels["model"], "gemini-3-7-flash")

    def test_create_body_puts_labels_on_batch_prediction_job(self):
        from vertex_batch import vertex_batch_create_body, vertex_publisher_model

        self.assertEqual(
            vertex_publisher_model("gemini-3.7-flash"),
            "publishers/google/models/gemini-3.7-flash",
        )
        body = vertex_batch_create_body(
            model="gemini-3.7-flash",
            src_uri="gs://b/in.jsonl",
            dest_uri="gs://b/out/",
            display_name="w003-pcm-svg",
            labels={"wave": "w003", "stage": "pcm-svg"},
        )
        self.assertEqual(body["labels"]["wave"], "w003")
        self.assertEqual(body["model"], "publishers/google/models/gemini-3.7-flash")
        self.assertEqual(body["inputConfig"]["instancesFormat"], "jsonl")
        self.assertEqual(body["outputConfig"]["predictionsFormat"], "jsonl")


class RetryJudgeFrameTests(unittest.TestCase):
    def test_uses_live_retry_paths_not_stale_copy(self):
        from batch_stages import retry_judge_frame

        data = pd.DataFrame(
            [
                {
                    "pcm_diagram_paths": "/tmp/old.png",
                    "pcm_diagram_paths_retry": "/tmp/new.png",
                },
                {
                    "pcm_diagram_paths": "/tmp/pass.png",
                    "pcm_diagram_paths_retry": "",
                },
            ]
        )
        work = data.iloc[[0]].copy()
        work.loc[0, "pcm_diagram_paths_retry"] = ""
        frame = retry_judge_frame(data, work)
        self.assertEqual(list(frame.index), [0])
        self.assertEqual(frame.loc[0, "pcm_diagram_paths_retry"], "/tmp/new.png")


class DiagramGcsMapMergeTests(unittest.TestCase):
    def test_retry_uri_overwrites_first_pass(self):
        import tempfile
        from pathlib import Path

        from wave_io import load_diagram_gcs_map, merge_diagram_gcs_map, save_diagram_gcs_map

        path = Path(tempfile.mkdtemp()) / "diagram_gcs_map.json"
        save_diagram_gcs_map(path, {"/tmp/q_diagram_1.png": "gs://bucket/pcm_diagrams/q_diagram_1.png"})
        merged = merge_diagram_gcs_map(
            path,
            {"/tmp/q_diagram_1.png": "gs://bucket/pcm_diagrams_retry/q_diagram_1.png"},
        )
        self.assertEqual(merged["/tmp/q_diagram_1.png"], "gs://bucket/pcm_diagrams_retry/q_diagram_1.png")
        self.assertEqual(load_diagram_gcs_map(path)["/tmp/q_diagram_1.png"], merged["/tmp/q_diagram_1.png"])

    def test_lookup_prefers_map_then_gs(self):
        from batch_stages import lookup_diagram_gcs_uri

        mapping = {"/tmp/old.png": "gs://bucket/retry/new.png"}
        self.assertEqual(lookup_diagram_gcs_uri(mapping, "/tmp/old.png"), "gs://bucket/retry/new.png")
        self.assertEqual(lookup_diagram_gcs_uri({}, "gs://bucket/direct.png"), "gs://bucket/direct.png")
        self.assertEqual(lookup_diagram_gcs_uri({}, "/tmp/missing.png"), "")

    def test_bio_judge_falls_back_to_gcs_when_local_deleted(self):
        from batch_stages import bio_diagram_gcs_uri, build_judge_requests

        row = {
            "diagram_required": "Yes",
            "subject": "Biology",
            "question_id": "q1",
            "version_id": "v1",
            "gpt_image_path": "/tmp/deleted_bio.png",
            "gpt_image_gcs_uri": "gs://b/w001/biology/q1__v1.png",
            "current_input_text": "q",
            "bot_response_solution": "s",
            "solution_with_image": "s",
            "question_image_gcs_uri": "",
        }
        self.assertEqual(bio_diagram_gcs_uri(pd.Series(row), {}), "gs://b/w001/biology/q1__v1.png")
        self.assertEqual(bio_diagram_gcs_uri(pd.Series({**row, "gpt_image_gcs_uri": ""}), {}), "")
        reqs = build_judge_requests(pd.DataFrame([row]), {})
        self.assertEqual(len(reqs), 1)

    def test_hydrate_map_from_parquet_no_upload(self):
        from batch_stages import hydrate_diagram_gcs_map

        df = pd.DataFrame(
            [
                {
                    "pcm_diagram_paths": json.dumps(["gs://b/pcm/a.png"]),
                    "gpt_image_path": "/tmp/gone.png",
                    "gpt_image_gcs_uri": "gs://b/bio/a.png",
                    "gpt_image_path_retry": "",
                    "gpt_image_gcs_uri_retry": "gs://b/bio/a_retry.png",
                }
            ]
        )
        mapping = hydrate_diagram_gcs_map(df, {})
        self.assertEqual(mapping["gs://b/pcm/a.png"], "gs://b/pcm/a.png")
        self.assertEqual(mapping["/tmp/gone.png"], "gs://b/bio/a.png")
        self.assertEqual(mapping["gs://b/bio/a_retry.png"], "gs://b/bio/a_retry.png")

    def test_bio_retry_uri_does_not_clobber_first_pass(self):
        from batch_stages import bio_diagram_gcs_uri

        row = pd.Series(
            {
                "gpt_image_path": "/tmp/gone.png",
                "gpt_image_gcs_uri": "gs://b/bio/first.png",
                "gpt_image_path_retry": "/tmp/gone_retry.png",
                "gpt_image_gcs_uri_retry": "gs://b/bio/retry.png",
            }
        )
        self.assertEqual(bio_diagram_gcs_uri(row, {}, retry=False), "gs://b/bio/first.png")
        self.assertEqual(bio_diagram_gcs_uri(row, {}, retry=True), "gs://b/bio/retry.png")


class OpenAIInflightTokenEstimateTests(unittest.TestCase):
    def test_validating_zero_total_is_full_shard_not_one_line(self):
        from openai_image_batch import estimate_inflight_job_enqueue_tokens

        tok = estimate_inflight_job_enqueue_tokens(
            "validating", 0, per_line=2200, unknown_job_tokens=150_000
        )
        self.assertEqual(tok, 150_000)
        self.assertGreater(tok, 2200)

    def test_default_unknown_is_one_shard_not_org_cap(self):
        from openai_image_batch import estimate_inflight_job_enqueue_tokens, openai_unknown_job_tokens

        with patch.dict(os.environ, {}, clear=False):
            os.environ.pop("OPENAI_IMAGE_UNKNOWN_JOB_TOKENS", None)
            self.assertEqual(openai_unknown_job_tokens(), 150_000)
            self.assertEqual(estimate_inflight_job_enqueue_tokens("validating", 0, per_line=2200), 150_000)
            self.assertLess(estimate_inflight_job_enqueue_tokens("validating", 0, per_line=2200), 1_000_000)

    def test_known_total_uses_line_count(self):
        from openai_image_batch import estimate_inflight_job_enqueue_tokens

        self.assertEqual(
            estimate_inflight_job_enqueue_tokens("in_progress", 10, per_line=2200, unknown_job_tokens=150_000),
            22_000,
        )
        self.assertEqual(
            estimate_inflight_job_enqueue_tokens("completed", 10, per_line=2200, unknown_job_tokens=150_000),
            0,
        )


class OpenAIEnqueueWaitTests(unittest.TestCase):
    def test_block_reason_full_and_other_wave(self):
        from openai_image_batch import enqueue_block_reason

        self.assertEqual(
            enqueue_block_reason(queued=100, shard_tok=50, cap=200, n_jobs=1),
            "",
        )
        held = enqueue_block_reason(
            queued=900_000, shard_tok=150_000, cap=1_000_000, n_jobs=6, shard_name="s.jsonl"
        )
        self.assertIn("token_limit_held", held)
        self.assertIn("s.jsonl", held)
        other = enqueue_block_reason(
            queued=0,
            shard_tok=10,
            cap=1_000_000,
            n_jobs=0,
            other_wave_jobs=2,
            wait_other=True,
            shard_name="s.jsonl",
        )
        self.assertIn("other_wave_inflight", other)
        self.assertTrue(
            enqueue_block_reason(queued=0, shard_tok=10, cap=1_000_000, n_jobs=0, list_error="timeout")
        )

    def test_iter_listed_batches_paginates(self):
        from openai_image_batch import iter_listed_batches

        class _Page:
            def __init__(self, data, nxt=None):
                self.data = data
                self._nxt = nxt

            def has_next_page(self):
                return self._nxt is not None

            def get_next_page(self):
                return self._nxt

        p2 = _Page(["b"])
        p1 = _Page(["a"], p2)
        self.assertEqual(list(iter_listed_batches(p1)), ["a", "b"])

        class _Auto:
            def auto_paging_iter(self):
                yield "x"
                yield "y"

        self.assertEqual(list(iter_listed_batches(_Auto())), ["x", "y"])

    def test_unsubmitted_roundtrip_and_other_wave_count(self):
        import tempfile
        from pathlib import Path

        from openai_image_batch import (
            count_local_inflight_openai_jobs,
            load_unsubmitted_shards,
            save_unsubmitted_shards,
        )

        root = Path(tempfile.mkdtemp())
        other = root / "w002" / "batch_jobs" / "bio_image"
        other.mkdir(parents=True)
        (other / "openai_jobs.json").write_text(
            json.dumps([{"status": "in_progress", "batch_id": "b1"}]),
            encoding="utf-8",
        )
        mine = root / "w001" / "batch_jobs" / "bio_image"
        mine.mkdir(parents=True)
        (mine / "openai_jobs.json").write_text(
            json.dumps([{"status": "in_progress", "batch_id": "b0"}]),
            encoding="utf-8",
        )
        self.assertEqual(count_local_inflight_openai_jobs(root, exclude_wave="w001"), 1)
        self.assertEqual(
            count_local_inflight_openai_jobs(root, exclude_wave="w001", live_batch_ids=set()),
            0,
        )
        self.assertEqual(
            count_local_inflight_openai_jobs(root, exclude_wave="w001", live_batch_ids={"b1"}),
            1,
        )
        save_unsubmitted_shards(mine, [("/v1/images/generations", "/tmp/a.jsonl")])
        self.assertEqual(load_unsubmitted_shards(mine)[0][1], "/tmp/a.jsonl")
        save_unsubmitted_shards(mine, [])
        self.assertEqual(load_unsubmitted_shards(mine), [])


class ApplyPcmGcsUriTests(unittest.TestCase):
    def test_rewrites_local_paths(self):
        from vertex_batch import apply_pcm_gcs_uris

        df = pd.DataFrame([{"pcm_diagram_paths": json.dumps(["/tmp/q_diagram_1.png"])}])
        n = apply_pcm_gcs_uris(df, {"/tmp/q_diagram_1.png": "gs://b/pcm/q_diagram_1.png"}, "pcm_diagram_paths")
        self.assertEqual(n, 1)
        self.assertEqual(json.loads(df.loc[0, "pcm_diagram_paths"]), ["gs://b/pcm/q_diagram_1.png"])

    def test_keeps_existing_gs(self):
        from vertex_batch import apply_pcm_gcs_uris

        df = pd.DataFrame([{"pcm_diagram_paths": json.dumps(["gs://b/already.png"])}])
        apply_pcm_gcs_uris(df, {}, "pcm_diagram_paths")
        self.assertEqual(json.loads(df.loc[0, "pcm_diagram_paths"]), ["gs://b/already.png"])

    def test_keeps_unmapped_local_when_sibling_uploaded(self):
        from vertex_batch import apply_pcm_gcs_uris

        df = pd.DataFrame(
            [{"pcm_diagram_paths": json.dumps(["/tmp/a.png", "/tmp/b.png"])}]
        )
        apply_pcm_gcs_uris(df, {"/tmp/a.png": "gs://b/a.png"}, "pcm_diagram_paths")
        self.assertEqual(json.loads(df.loc[0, "pcm_diagram_paths"]), ["gs://b/a.png", "/tmp/b.png"])


class OverlapStateAndRunDefaultsTests(unittest.TestCase):
    def test_overlap_state_roundtrip(self):
        import tempfile
        from pathlib import Path

        from wave_io import load_overlap_state, write_overlap_state

        wdir = Path(tempfile.mkdtemp())
        write_overlap_state(wdir, pending_bio=True)
        self.assertTrue(load_overlap_state(wdir).get("pending_bio"))
        write_overlap_state(wdir, pending_bio=False)
        self.assertFalse(load_overlap_state(wdir).get("pending_bio"))

    def test_run_default_to_is_lmm(self):
        from wave_runner import build_parser

        p = build_parser()
        args = p.parse_args(["status", "--wave", "w001"])
        self.assertEqual(args.step_to, "lmm")


class RunStatusInterruptTests(unittest.TestCase):
    def test_marks_running_without_end(self):
        import tempfile
        from pathlib import Path

        from wave_io import mark_open_run_status

        wdir = Path(tempfile.mkdtemp())
        (wdir / "run_status.csv").write_text(
            "run_id,wave_id,step,t_start,t_end,status\n"
            "r1,w001,retry,2026-09-23T14:00:00+00:00,,running\n"
            "r1,w001,retry,2026-09-23T14:00:00+00:00,2026-09-23T15:00:00+00:00,ok\n",
            encoding="utf-8",
        )
        n = mark_open_run_status(wdir)
        self.assertEqual(n, 1)
        out = pd.read_csv(wdir / "run_status.csv")
        self.assertEqual(out.loc[0, "status"], "interrupted")
        self.assertTrue(str(out.loc[0, "t_end"]).strip())
        self.assertEqual(out.loc[1, "status"], "ok")


class OpenAIImageQualityTests(unittest.TestCase):
    def test_reads_env(self):
        from openai_image_batch import openai_image_quality

        with patch.dict(os.environ, {"OPENAI_IMAGE_QUALITY": "medium"}, clear=False):
            self.assertEqual(openai_image_quality(), "medium")
        with patch.dict(os.environ, {"OPENAI_IMAGE_QUALITY": "nope"}, clear=False):
            self.assertEqual(openai_image_quality(), "low")


class SkipMaskMaterializeTests(unittest.TestCase):
    def test_gs_paths_are_ok(self):
        df = pd.DataFrame(
            [
                {
                    "diagram_required": "Yes",
                    "subject": "Physics",
                    "pcm_diagram_paths": json.dumps(["gs://b/pcm/a.png"]),
                    "gpt_image_gcs_uri": "",
                }
            ]
        )
        mask = skip_mask(df, "materialize")
        self.assertTrue(bool(mask.iloc[0]))

    def test_force_does_not_skip_existing_gs_or_local(self):
        from batch_stages import skip_pcm_materialize_row

        row = pd.Series(
            {
                "diagram_required": "Yes",
                "subject": "Physics",
                "pcm_diagram_paths": json.dumps(["gs://b/pcm/a.png"]),
            }
        )
        self.assertTrue(skip_pcm_materialize_row(row, path_col="pcm_diagram_paths"))
        self.assertFalse(skip_pcm_materialize_row(row, path_col="pcm_diagram_paths", force=True))
        self.assertFalse(skip_pcm_materialize_row(row, path_col="pcm_diagram_paths_retry", retry=True))


class PcmSvgParsePreflightTests(unittest.TestCase):
    def test_broken_open_tag_repairs_for_materialize_check(self):
        from batch_stages import pcm_materialize_svg_error
        from solution_png_export import prepare_pcm_svg_code_for_parse

        broken = '< svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 10 10"><rect width="10" height="10"/></svg>'
        self.assertEqual(pcm_materialize_svg_error(broken), "")
        self.assertTrue(prepare_pcm_svg_code_for_parse(broken).startswith("<svg"))

    def test_unparseable_svg_code_error(self):
        from batch_stages import pcm_materialize_svg_error

        self.assertEqual(pcm_materialize_svg_error("not svg at all"), "unparseable_svg_code")


class MaterializeFailedIdsReportTests(unittest.TestCase):
    def test_write_materialize_batch_reports(self):
        import tempfile
        from batch_stages import write_materialize_batch_reports

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            df = pd.DataFrame(
                [
                    {
                        "diagram_required": "Yes",
                        "subject": "Physics",
                        "question_id": "q1",
                        "version_id": "v1",
                        "pcm_diagram_paths": json.dumps(["gs://b/pcm/q1__v1_diagram_1.png"]),
                        "pcm_materialize_error": "",
                    },
                    {
                        "diagram_required": "Yes",
                        "subject": "Maths",
                        "question_id": "q2",
                        "version_id": "v2",
                        "pcm_diagram_paths": json.dumps([]),
                        "pcm_materialize_error": "",
                    },
                    {
                        "diagram_required": "No",
                        "subject": "Physics",
                        "question_id": "q3",
                        "version_id": "v3",
                    },
                ]
            )
            write_materialize_batch_reports(root, df)
            failed = pd.read_csv(root / "batch_jobs" / "materialize" / "failed_ids.csv")
            status = pd.read_csv(root / "batch_jobs" / "materialize" / "batch_line_status.csv")
            self.assertEqual(len(status), 2)
            self.assertEqual(len(failed), 1)
            self.assertEqual(failed.iloc[0]["error"], "missing_png_paths")
            self.assertIn("q2__v2", str(failed.iloc[0]["batch_line_id"]))


class OverlapRunPlanTests(unittest.TestCase):
    def test_default_ingest_to_judge_submits_bio_before_pcm_path(self):
        from wave_runner import build_overlap_run_actions, should_overlap_pcm_bio

        self.assertTrue(should_overlap_pcm_bio("ingest", "judge"))
        steps = [(a.step, a.label) for a in build_overlap_run_actions("ingest", "judge")]
        self.assertEqual(
            steps,
            [
                ("ingest", "prefix"),
                ("images", "prefix"),
                ("classifier", "prefix"),
                ("bio-image", "bio_submit"),
                ("pcm-svg", "pcm_generate"),
                ("materialize", "pcm_track"),
                ("placement", "pcm_track"),
                ("judge", "pcm_track"),
                ("bio-image", "bio_catchup"),
            ],
        )
        submit = build_overlap_run_actions("ingest", "judge")[3]
        self.assertTrue(submit.no_poll)
        self.assertTrue(submit.continue_on_nonzero)
        self.assertTrue(submit.continue_on_partial)
        catch = [a for a in build_overlap_run_actions("ingest", "judge") if a.label == "bio_catchup"][0]
        self.assertFalse(catch.no_poll)
        self.assertIs(catch.force, False)

    def test_overlap_to_finalize_does_pcm_tail_not_bio_place_judge(self):
        from wave_runner import build_overlap_run_actions

        actions = build_overlap_run_actions("pcm-svg", "finalize")
        self.assertNotIn("bio_track", [a.label for a in actions])
        self.assertEqual(
            [a.step for a in actions if a.label == "pcm_tail"],
            ["retry", "finalize", "lmm"],
        )
        self.assertEqual((actions[-1].step, actions[-1].label), ("bio-image", "bio_catchup"))
        self.assertTrue(actions[-1].continue_on_nonzero)
        self.assertEqual(
            [a.step for a in actions],
            [
                "bio-image",
                "pcm-svg",
                "materialize",
                "placement",
                "judge",
                "retry",
                "finalize",
                "lmm",
                "bio-image",
            ],
        )

    def test_no_poll_skips_bio_wait_and_finalize(self):
        from wave_runner import build_overlap_run_actions

        actions = build_overlap_run_actions("ingest", "finalize", no_poll=True)
        self.assertNotIn("bio_catchup", [a.label for a in actions])
        self.assertNotIn("after_both", [a.label for a in actions])
        self.assertEqual(actions[-1].label, "pcm_track")

    def test_serial_bio_and_narrow_ranges_stay_linear(self):
        from wave_runner import should_overlap_pcm_bio

        self.assertFalse(should_overlap_pcm_bio("ingest", "judge", serial_bio=True))
        self.assertFalse(should_overlap_pcm_bio("ingest", "classifier"))
        self.assertFalse(should_overlap_pcm_bio("bio-image", "judge"))
        self.assertFalse(should_overlap_pcm_bio("materialize", "finalize"))

    def test_bio_command_plan_is_named_bio_track(self):
        from wave_runner import build_bio_run_actions, resolve_pipeline_step

        self.assertEqual(resolve_pipeline_step("bio-placement"), "placement")
        self.assertEqual(resolve_pipeline_step("bio-lmm"), "lmm")
        actions = build_bio_run_actions("bio-placement", "bio-judge")
        self.assertEqual([(a.step, a.label) for a in actions], [("placement", "bio_track"), ("judge", "bio_track")])
        full = build_bio_run_actions("bio-placement", "bio-lmm")
        self.assertEqual([a.step for a in full], ["placement", "judge", "retry", "finalize", "lmm"])
        self.assertTrue(all(a.label == "bio_track" for a in full))
        with self.assertRaises(ValueError):
            build_bio_run_actions("pcm-svg", "judge")


class OverlapBoardCopyTests(unittest.TestCase):
    def test_bio_next_commands(self):
        from wave_board import _bio_after_pcm_lmm_commands, _overlap_bio_awaiting_placement
        from wave_io import write_overlap_state

        text = _bio_after_pcm_lmm_commands("w002")
        self.assertIn("wave_runner.py bio --wave w002 --from bio-placement --to bio-judge", text)
        self.assertIn("--from bio-retry --to bio-finalize", text)
        self.assertIn("--from bio-lmm --to bio-lmm", text)
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            write_overlap_state(root, pending_bio=False, bio_awaiting_placement=True)
            self.assertTrue(_overlap_bio_awaiting_placement(root))
            write_overlap_state(root, pending_bio=True, bio_awaiting_placement=True)
            self.assertFalse(_overlap_bio_awaiting_placement(root))

    def test_stage_view_splits_pcm_and_bio_boxes(self):
        import pandas as pd
        from wave_board import render_stage_view
        from wave_io import write_overlap_state

        empty = pd.DataFrame(columns=["step", "status", "t_start", "t_end"])
        html = render_stage_view(empty, empty, {}, None)
        self.assertIn("sv-track-pcm", html)
        self.assertIn("sv-track-bio", html)
        self.assertIn("Bio image", html)
        self.assertIn("Bio Place", html)

        with tempfile.TemporaryDirectory() as td:
            wdir = Path(td)
            write_overlap_state(wdir, pending_bio=False, bio_awaiting_placement=True)
            run = pd.DataFrame(
                [
                    {"step": "placement", "status": "ok", "t_start": "2026-09-28T01:00:00+00:00", "t_end": "2026-09-28T01:10:00+00:00"},
                    {"step": "lmm", "status": "ok", "t_start": "2026-09-28T02:00:00+00:00", "t_end": "2026-09-28T02:05:00+00:00"},
                    {"step": "bio-image", "status": "ok", "t_start": "2026-09-28T00:00:00+00:00", "t_end": "2026-09-28T00:30:00+00:00"},
                ]
            )
            html = render_stage_view(run, empty, {}, wdir)
            self.assertIn("HOLD — run later", html)
            pcm_lmm = html.split("sv-track-pcm", 1)[1].split("sv-track-bio", 1)[0]
            self.assertIn(">ok<", pcm_lmm)


def _fake_batch(bid: str, status: str = "validating"):
    from types import SimpleNamespace

    return SimpleNamespace(
        id=bid, status=status, endpoint="/v1/images/edits", request_counts=None, metadata={}, errors=None
    )


class BioBackgroundSenderTests(unittest.TestCase):
    def _setup(self, root: Path, n_shards: int = 2) -> Path:
        from openai_image_batch import save_unsubmitted_shards

        stage = waves_root_dir(root) / "w002" / "batch_jobs" / "bio_image"
        stage.mkdir(parents=True)
        shards = []
        for i in range(n_shards):
            p = stage / f"w002_input_edits_shard_00{i}.jsonl"
            p.write_text(json.dumps({"custom_id": f"q{i}__v", "url": "/v1/images/edits"}) + "\n", encoding="utf-8")
            shards.append(("/v1/images/edits", str(p)))
        save_unsubmitted_shards(stage, shards)
        return stage

    def _run(self, stage: Path, live_seq, *, max_inflight: int = 6, other_live=None):
        from unittest.mock import patch
        from bio_background import BioBackgroundSender

        made = []

        def fake_submit(client, path, *, endpoint=None, step=None):
            made.append((Path(path).name, step))
            return _fake_batch(f"b_w002_{len(made)}")

        calls = iter(live_seq)
        sender = BioBackgroundSender(
            stage_dir=stage, wave_id="w002", client=object(), max_inflight=max_inflight,
            wait_other=True, log=lambda m: None,
        )
        with patch("bio_background.inflight_enqueue_tokens_from_openai", side_effect=lambda c: next(calls)), \
             patch("bio_background.submit_image_batch", side_effect=fake_submit), \
             patch("bio_background.refresh_openai_job_sidecars", return_value=(set(), set())), \
             patch("bio_background.requeue_empty_enqueue_token_limit_shards", return_value=0), \
             patch.dict(os.environ, {
                 "OPENAI_SUBMIT_LOCK": str(stage / ".lock"),
                 "WAVE_CURRENT_STEP": "pcm-svg",
                 "OPENAI_BIO_POST_CREATE_SETTLE_S": "0",
             }):
            done = sender.tick()
        return sender, made, done

    def test_holds_while_other_wave_bio_is_live_then_sends(self):
        from openai_image_batch import load_openai_jobs_list, load_unsubmitted_shards

        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            stage = self._setup(root)
            other = waves_root_dir(root) / "w003" / "batch_jobs" / "bio_image"
            other.mkdir(parents=True)
            (other / "openai_jobs.json").write_text(
                json.dumps([{"batch_id": "b3", "status": "in_progress"}]), encoding="utf-8"
            )
            sender, made, done = self._run(stage, [(150_000, 1, "", ["b3"])])
            self.assertEqual(made, [])
            self.assertFalse(done)
            self.assertIn("other_wave_inflight", sender._last_hold)
            self.assertEqual(len(load_unsubmitted_shards(stage)), 2)

            sender, made, _ = self._run(stage, [(0, 0, "", []), (0, 0, "", [])])
            self.assertEqual([m[0] for m in made], ["w002_input_edits_shard_000.jsonl", "w002_input_edits_shard_001.jsonl"])
            self.assertTrue(all(step == "bio-image" for _, step in made))
            self.assertEqual(load_unsubmitted_shards(stage), [])
            jobs = load_openai_jobs_list(stage)
            self.assertEqual([j["batch_id"] for j in jobs], ["b_w002_1", "b_w002_2"])
            self.assertEqual(jobs[0]["custom_ids"], ["q0__v"])
            self.assertFalse((waves_root_dir(root) / "w002" / "batch_jobs" / "pcm_svg").exists())

    def test_token_cap_and_wave_inflight_cap_hold(self):
        with tempfile.TemporaryDirectory() as td:
            stage = self._setup(Path(td))
            sender, made, _ = self._run(stage, [(2_000_000, 3, "", ["x1", "x2", "x3"])])
            self.assertEqual(made, [])
            self.assertIn("token_limit_held", sender._last_hold)

            sender, made, _ = self._run(stage, [(0, 0, "", []), (0, 1, "", ["b_w002_1"])], max_inflight=1)
            self.assertEqual(len(made), 1)
            self.assertIn("wave_inflight_cap", sender._last_hold)

    def test_empty_held_stays_alive_until_stop(self):
        from bio_background import BioBackgroundSender

        with tempfile.TemporaryDirectory() as td:
            stage = Path(td) / "waves_jee_mains" / "w002" / "batch_jobs" / "bio_image"
            stage.mkdir(parents=True)
            sender = BioBackgroundSender(
                stage_dir=stage, wave_id="w002", client=object(), log=lambda m: None,
            )
            with patch("bio_background.refresh_openai_job_sidecars", return_value=(set(), set())), \
                 patch("bio_background.requeue_empty_enqueue_token_limit_shards", return_value=0):
                self.assertFalse(sender.tick())
                sender._stop.set()
                self.assertTrue(sender.tick())

    def test_requeues_failed_zero_token_limit_then_sends(self):
        from bio_background import BioBackgroundSender
        from openai_image_batch import load_unsubmitted_shards, save_unsubmitted_shards

        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            stage = self._setup(root, n_shards=1)
            save_unsubmitted_shards(stage, [])
            shard = stage / "w002_input_edits_shard_000.jsonl"
            (stage / "openai_jobs.json").write_text(
                json.dumps([{
                    "batch_id": "b_fail",
                    "status": "failed",
                    "total": 0,
                    "failed": 0,
                    "completed": 0,
                    "endpoint": "/v1/images/edits",
                    "jsonl": str(shard.resolve()),
                    "error": "Enqueued token limit reached for gpt-image-2. Limit: 1,000,000 enqueued tokens.",
                    "custom_ids": ["q0__v"],
                }]),
                encoding="utf-8",
            )
            made = []

            def fake_submit(client, path, *, endpoint=None, step=None):
                made.append(Path(path).name)
                return _fake_batch("b_retry")

            sender = BioBackgroundSender(
                stage_dir=stage, wave_id="w002", client=object(), wait_other=False, log=lambda m: None,
            )
            with patch("bio_background.inflight_enqueue_tokens_from_openai", return_value=(0, 0, "", [])), \
                 patch("bio_background.submit_image_batch", side_effect=fake_submit), \
                 patch("bio_background.refresh_openai_job_sidecars", return_value=(set(), set())), \
                 patch.dict(os.environ, {
                     "OPENAI_SUBMIT_LOCK": str(stage / ".lock"),
                     "OPENAI_BIO_POST_CREATE_SETTLE_S": "0",
                 }):
                done = sender.tick()
            self.assertEqual(made, ["w002_input_edits_shard_000.jsonl"])
            self.assertFalse(done)
            self.assertEqual(load_unsubmitted_shards(stage), [])

    def test_starts_even_when_nothing_held(self):
        from unittest.mock import MagicMock
        import bio_background
        import openai_image_batch
        import wave_runner as wr

        with tempfile.TemporaryDirectory() as td:
            wdir = Path(td) / "w009"
            (wdir / "batch_jobs" / "bio_image").mkdir(parents=True)
            args = wr.build_parser().parse_args(["run", "--wave", "w009"])
            fake = MagicMock()
            with patch.object(bio_background, "BioBackgroundSender", fake), \
                 patch.object(bio_background, "bio_background_enabled", return_value=True), \
                 patch.object(openai_image_batch, "openai_client", return_value=object()):
                out = wr._start_bio_background(args, wdir)
            self.assertIs(out, fake.return_value)
            fake.return_value.start.assert_called_once()


class BioEmptyTokenLimitRequeueTests(unittest.TestCase):
    def test_requeue_adds_failed_zero_shard(self):
        from openai_image_batch import load_unsubmitted_shards, requeue_empty_enqueue_token_limit_shards

        with tempfile.TemporaryDirectory() as td:
            stage = Path(td) / "bio_image"
            stage.mkdir(parents=True)
            shard = stage / "w003_input_edits_shard_012.jsonl"
            shard.write_text('{"custom_id":"q1__v"}\n', encoding="utf-8")
            (stage / "openai_jobs.json").write_text(
                json.dumps([{
                    "batch_id": "batch_fail",
                    "status": "failed",
                    "total": 0,
                    "endpoint": "/v1/images/edits",
                    "jsonl": str(shard),
                    "error": "Enqueued token limit reached for gpt-image-2 in organization org-x. Limit: 1,000,000.",
                }]),
                encoding="utf-8",
            )
            n = requeue_empty_enqueue_token_limit_shards(stage)
            self.assertEqual(n, 1)
            held = load_unsubmitted_shards(stage)
            self.assertEqual(len(held), 1)
            self.assertEqual(Path(held[0][1]).name, "w003_input_edits_shard_012.jsonl")
            self.assertEqual(requeue_empty_enqueue_token_limit_shards(stage), 0)

    def test_harvest_skips_error_for_empty_token_limit_fail(self):
        import openai_image_batch as oib
        from types import SimpleNamespace

        err = SimpleNamespace(data=[SimpleNamespace(message="Enqueued token limit reached for gpt-image-2")])
        batch = SimpleNamespace(
            id="b1", status="failed", output_file_id=None, error_file_id=None, errors=err,
            request_counts=SimpleNamespace(total=0, completed=0, failed=0),
        )
        jobs = [{"batch_id": "b1", "custom_ids": ["a", "b"], "jsonl": ""}]
        client = _FakeClient({"b1": batch})
        with tempfile.TemporaryDirectory() as tmp, \
                patch.object(oib, "load_openai_jobs_list", return_value=jobs), \
                patch.object(oib, "write_openai_job_sidecar"):
            saved, errors, inflight, _ = oib.harvest_openai_image_jobs(
                client, Path(tmp), Path(tmp), Path(tmp)
            )
        self.assertEqual(saved, {})
        self.assertEqual(errors, {})
        self.assertEqual(inflight, set())


class BioCollectWaitTests(unittest.TestCase):
    def test_waits_until_running_batches_finish(self):
        from types import SimpleNamespace
        from unittest.mock import patch
        from openai_image_batch import load_openai_jobs_list, wait_openai_jobs_terminal

        with tempfile.TemporaryDirectory() as td:
            stage = Path(td) / "w002" / "batch_jobs" / "bio_image"
            stage.mkdir(parents=True)
            (stage / "openai_jobs.json").write_text(
                json.dumps(
                    [
                        {"batch_id": "b1", "status": "in_progress", "custom_ids": ["a"]},
                        {"batch_id": "b0", "status": "completed", "custom_ids": ["z"]},
                    ]
                ),
                encoding="utf-8",
            )
            seq = iter(["in_progress", "finalizing", "completed"])
            client = SimpleNamespace(batches=SimpleNamespace(retrieve=lambda bid: _fake_batch(bid, next(seq))))
            with patch("openai_image_batch.time.sleep"):
                waited = wait_openai_jobs_terminal(client, stage, interval_s=5)
            self.assertEqual(waited, {"b1"})
            by_id = {j["batch_id"]: j for j in load_openai_jobs_list(stage)}
            self.assertEqual(by_id["b1"]["status"], "completed")
            self.assertEqual(by_id["b1"]["custom_ids"], ["a"])


class OverlapRunFlowTests(unittest.TestCase):
    def _run(self, fail_step: str = ""):
        from unittest.mock import patch
        import wave_runner
        from wave_io import load_overlap_state

        seen = []

        def fake_exec(args, action):
            seen.append((action.step, action.label))
            return 1 if action.step == fail_step and action.label != "bio_catchup" else 0

        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            args = wave_runner.build_parser().parse_args(["run", "--wave", "w009", "--from", "pcm-svg"])
            with patch.object(wave_runner, "PROD_ROOT", root), \
                 patch.object(wave_runner, "_execute_run_action", side_effect=fake_exec), \
                 patch.object(wave_runner, "_start_bio_background", return_value=None), \
                 patch.dict(os.environ, {"WAVE_HEARTBEAT": str(root / "hb.json")}):
                code = wave_runner.cmd_run(args)
                state = load_overlap_state(waves_root_dir(root) / "w009")
        return code, seen, state

    def test_bio_collect_is_last_after_pcm_lmm(self):
        code, seen, state = self._run()
        self.assertEqual(code, 0)
        self.assertEqual(seen[-2:], [("lmm", "pcm_tail"), ("bio-image", "bio_catchup")])
        self.assertTrue(state.get("bio_awaiting_placement"))
        self.assertFalse(state.get("pending_bio"))

    def test_pcm_stop_still_collects_bio(self):
        code, seen, state = self._run(fail_step="judge")
        self.assertEqual(code, 1)
        self.assertNotIn(("retry", "pcm_tail"), seen)
        self.assertEqual(seen[-1], ("bio-image", "bio_catchup"))
        self.assertTrue(state.get("bio_awaiting_placement"))


class BioWaitingTurnTests(unittest.TestCase):
    def test_hold_text_detected(self):
        from wave_io import is_bio_turn_hold

        self.assertTrue(is_bio_turn_hold("other_wave_inflight: 4 job(s) on another wave."))
        self.assertTrue(is_bio_turn_hold("token_limit_held: org queue ~900,000 + shard"))
        self.assertFalse(is_bio_turn_hold("OpenAI batch failed: invalid_request"))

    def test_board_treats_old_failed_hold_row_as_waiting(self):
        import pandas as pd
        from wave_board import bio_row_waiting_turn, render_stage_view

        row = {
            "step": "bio-image",
            "status": "failed",
            "error": "other_wave_inflight: 4 job(s) on another wave. | OpenAI Bio incomplete: saved 0 PNGs",
            "t_start": "2026-09-28T02:00:00+00:00",
            "t_end": "2026-09-28T02:00:03+00:00",
        }
        self.assertTrue(bio_row_waiting_turn(row))
        self.assertTrue(bio_row_waiting_turn({"step": "bio-image", "status": "held"}))
        self.assertFalse(bio_row_waiting_turn({"step": "bio-image", "status": "failed", "error": "invalid_request"}))
        self.assertFalse(bio_row_waiting_turn({"step": "judge", "status": "held"}))

        empty = pd.DataFrame(columns=["step", "status", "t_start", "t_end"])
        html = render_stage_view(pd.DataFrame([row]), empty, {}, None)
        bio = html.split("sv-track-bio", 1)[1]
        self.assertIn("WAITING TURN", bio)
        self.assertNotIn(">FAILED<", bio)
        self.assertNotIn(">failed<", bio.split("sv-legend", 1)[0])


class UniqueOpenAIBatchLinesTests(unittest.TestCase):
    def test_keeps_first_drops_second(self):
        from jsonl_pack import unique_openai_batch_lines

        lines = [
            {"custom_id": "a", "url": "/v1/images/edits"},
            {"custom_id": "a", "url": "/v1/images/edits"},
            {"custom_id": "b", "url": "/v1/images/edits"},
        ]
        out = unique_openai_batch_lines(lines)
        self.assertEqual([x["custom_id"] for x in out], ["a", "b"])


class OpenAIStillQueuedIdsTests(unittest.TestCase):
    def test_no_poll_keeps_created(self):
        from wave_runner import openai_still_queued_ids

        q = openai_still_queued_ids(poll=False, created_ids=["a", "b"], saved={"a": "x.png"})
        self.assertEqual(q, {"b"})

    def test_poll_clears_even_if_png_missing(self):
        from wave_runner import openai_still_queued_ids

        q = openai_still_queued_ids(poll=True, created_ids=["a", "b"], saved={"a": "x.png"})
        self.assertEqual(q, set())


class PlacementReadyAfterCleanupTests(unittest.TestCase):
    def test_pcm_gs_uri_is_ready(self):
        from solution_placement import row_ready_for_placement

        row = pd.Series(
            {
                "subject": "Physics",
                "diagram_required": "Yes",
                "pcm_diagram_paths": '["gs://bucket/w001/q__v_diagram_1.png"]',
            }
        )
        self.assertTrue(row_ready_for_placement(row))

    def test_bio_gcs_column_when_local_unlinked(self):
        from solution_placement import row_ready_for_placement

        row = pd.Series(
            {
                "subject": "Biology",
                "diagram_required": "Yes",
                "gpt_image_path": "/tmp/gone.png",
                "gpt_image_gcs_uri": "gs://bucket/w001/q__v.png",
            }
        )
        self.assertTrue(row_ready_for_placement(row))


class WaveBoardLogTests(unittest.TestCase):
    def test_vendor_for_bio_is_openai(self):
        from wave_board import _vendor_for_stage

        self.assertEqual(_vendor_for_stage("bio-image"), "OpenAI")
        self.assertEqual(_vendor_for_stage("classifier"), "Vertex")
        self.assertEqual(_vendor_for_stage("pcm-svg"), "Vertex")

    def test_list_waves_skips_underscore_dirs(self):
        import tempfile
        from pathlib import Path

        from wave_board import list_waves

        root = Path(tempfile.mkdtemp())
        (waves_root_dir(root) / "w001").mkdir(parents=True)
        (waves_root_dir(root) / "_materialize_final").mkdir(parents=True)
        self.assertEqual(list_waves(root), ["w001"])

    def test_partial_is_done_status(self):
        from wave_board import DONE_STATUSES

        self.assertIn("partial", DONE_STATUSES)


class SubjectFromMetaTests(unittest.TestCase):
    def _meta(self, *, classification="", stc="", language=""):
        return {
            "results": [
                {
                    "classification_response": {
                        "subject_name": classification,
                        "language": language,
                    },
                    "stc_response": {"subject_name": stc},
                }
            ]
        }

    def test_stc_wins_when_both_present(self):
        from ch_row_unpack import subject_from_meta

        self.assertEqual(
            subject_from_meta(self._meta(classification="biology/zoology", stc="chemistry/oc")),
            "chemistry/oc",
        )

    def test_classification_when_stc_empty(self):
        from ch_row_unpack import subject_from_meta

        self.assertEqual(
            subject_from_meta(self._meta(classification="physics", stc="")),
            "physics",
        )

    def test_language_is_not_used(self):
        from ch_row_unpack import subject_from_meta

        self.assertEqual(
            subject_from_meta(self._meta(classification="", stc="", language="biology")),
            "",
        )


class UsageLogTests(unittest.TestCase):
    def test_vertex_usage_metadata(self):
        from usage_log import extract_usage_from_mapping

        obj = {
            "id": "Q1__v1",
            "response": {
                "usageMetadata": {
                    "promptTokenCount": 100,
                    "candidatesTokenCount": 40,
                    "thoughtsTokenCount": 10,
                    "totalTokenCount": 150,
                }
            },
        }
        u = extract_usage_from_mapping(obj)
        self.assertEqual(u.input_tokens, 100)
        self.assertEqual(u.output_tokens, 40)
        self.assertEqual(u.thinking_tokens, 10)
        self.assertEqual(u.total_tokens, 150)
        self.assertEqual(u.n_usage_lines, 1)

    def test_scale_linear(self):
        import tempfile
        from pathlib import Path

        from usage_log import append_usage_event, build_scale_estimate

        root = Path(tempfile.mkdtemp())
        wdir = root / "w001"
        wdir.mkdir()
        append_usage_event(
            wdir,
            {
                "wave_id": "w001",
                "stage": "classifier",
                "vendor": "vertex",
                "n_rows": 3000,
                "n_ok": 3000,
                "elapsed_s": 300,
                "input_tokens": 300_000,
                "output_tokens": 30_000,
                "total_tokens": 330_000,
                "n_usage_lines": 3000,
            },
        )
        report = build_scale_estimate([wdir], target_n=600_000)
        cls = next(s for s in report["stages"] if s["stage"] == "classifier")
        self.assertEqual(cls["target_tokens"], 66_000_000)
        self.assertAlmostEqual(cls["target_elapsed_h"], 16.67, places=1)

    def test_sum_vertex_files(self):
        import tempfile
        from pathlib import Path

        from usage_log import sum_vertex_prediction_usage

        folder = Path(tempfile.mkdtemp())
        path = folder / "pred.jsonl"
        path.write_text(
            json.dumps({"id": "a", "usageMetadata": {"promptTokenCount": 5, "candidatesTokenCount": 2}})
            + "\n"
            + json.dumps({"id": "b", "usage_metadata": {"prompt_token_count": 7, "candidates_token_count": 3}})
            + "\n",
            encoding="utf-8",
        )
        tot = sum_vertex_prediction_usage([path])
        self.assertEqual(tot.input_tokens, 12)
        self.assertEqual(tot.output_tokens, 5)
        self.assertEqual(tot.n_usage_lines, 2)


class LmmEnsureLocalTests(unittest.TestCase):
    def test_local_file(self):
        import tempfile
        from pathlib import Path

        from lmm_uploader import _ensure_local_png

        folder = Path(tempfile.mkdtemp())
        png = folder / "x.png"
        png.write_bytes(b"png")
        self.assertEqual(_ensure_local_png(str(png), folder), str(png))
        self.assertEqual(_ensure_local_png("", folder), "")


class BlackFillAutofixTests(unittest.TestCase):
    STYLE = "<defs><style>.geom-circle { stroke: #64748b; fill: none; } .dot { fill: #111; }</style></defs>"

    def test_rejoins_class_split_across_lines(self):
        from svg_autofix import fix_unfilled_black_shapes

        svg = f'<svg>{self.STYLE}<circle cx="5" cy="5" r="150" class="geom-\ncircle" /></svg>'
        fixed, stats = fix_unfilled_black_shapes(svg)
        self.assertIn('class="geom-circle"', fixed)
        self.assertNotIn('fill="none"', fixed)
        self.assertEqual(stats, {"class_repaired": 1, "fill_none": 0})

    def test_adds_fill_none_only_to_shapes_without_any_fill(self):
        from svg_autofix import fix_unfilled_black_shapes

        svg = (
            f"<svg>{self.STYLE}"
            '<circle r="50" stroke="red"/>'
            '<rect width="9" height="9" fill="#fff"/>'
            '<path d="M0 0L9 9" style="stroke:red;fill:blue"/>'
            '<polygon points="0,0 1,1 2,0" class="dot"/>'
            '<g fill="green"><ellipse rx="9" ry="4"/></g>'
            '<clipPath id="c"><rect width="9" height="9"/></clipPath>'
            '<circle r="3"/>'
            '<path d="M0 0 A 5 5 0 0 1 9 9" stroke="#000"></path>'
            "</svg>"
        )
        fixed, stats = fix_unfilled_black_shapes(svg)
        self.assertEqual(stats["fill_none"], 2)
        self.assertIn('<circle r="50" stroke="red" fill="none"/>', fixed)
        self.assertIn('stroke="#000" fill="none">', fixed)
        self.assertIn('<ellipse rx="9" ry="4"/>', fixed)
        self.assertIn('<clipPath id="c"><rect width="9" height="9"/></clipPath>', fixed)
        self.assertIn('<circle r="3"/>', fixed)

    def test_clean_svg_is_untouched(self):
        from svg_autofix import fix_unfilled_black_shapes

        svg = f'<svg>{self.STYLE}<circle r="50" class="geom-circle"/></svg>'
        fixed, stats = fix_unfilled_black_shapes(svg)
        self.assertEqual(fixed, svg)
        self.assertFalse(any(stats.values()))

    def _run_materialize(self, root: Path, svg: str, fixed_ok: bool, on_pngs=None):
        import batch_stages
        from solution_png_export import MaterializePngError

        calls: list[str] = []

        def fake_render(svg_text, out_dir, row_index, *, skip_existing, file_stem, browser):
            calls.append(svg_text)
            if "geom-\n" in svg_text or not fixed_ok:
                raise MaterializePngError("png_all_black", "center dark 88%", png_bytes=b"black")
            out = Path(out_dir) / f"{file_stem}.png"
            out.write_bytes(b"fixed-png")
            return [str(out)]

        df = pd.DataFrame(
            [{"diagram_required": "Yes", "subject": "Maths", "batch_line_id": "row1", "svg_code": svg}]
        )
        fake_pw = type("PW", (), {"start": lambda self: self, "stop": lambda self: None})()
        with patch.object(batch_stages, "require_unicode_font"), patch.object(
            batch_stages, "materialize_pcm_diagram_pngs_padded", side_effect=fake_render
        ), patch.object(batch_stages, "_playwright_chromium_launch", return_value=type("B", (), {"close": lambda s: None})()), patch(
            "playwright.sync_api.sync_playwright", return_value=fake_pw
        ):
            out = batch_stages.materialize_pcm(df, root / "images" / "pcm_diagrams", on_pngs=on_pngs)
        return out, calls

    def test_materialize_uses_fixed_png_and_keeps_both_for_review(self):
        root = Path(tempfile.mkdtemp())
        svg = f'<svg>{self.STYLE}<circle r="150" class="geom-\ncircle"/></svg>'
        out, calls = self._run_materialize(root, svg, fixed_ok=True)
        self.assertEqual(len(calls), 2)
        self.assertEqual(out.at[0, "pcm_materialize_error"], "")
        self.assertIn("class_repaired=1", out.at[0, "pcm_materialize_autofix"])
        self.assertEqual(out.at[0, "svg_code"], svg)
        (review,) = list((root / "materialize_autofix").iterdir())
        for name in ("original.svg", "original_rejected.png", "fixed.svg", "fixed.png", "fix.txt"):
            self.assertTrue((review / name).is_file(), name)
        self.assertIn("FIXED", (review / "fix.txt").read_text())
        self.assertFalse((root / "materialize_fail").exists())

    def test_materialize_parks_failure_when_fix_does_not_help(self):
        root = Path(tempfile.mkdtemp())
        svg = f'<svg>{self.STYLE}<circle r="150" class="geom-\ncircle"/></svg>'
        out, _ = self._run_materialize(root, svg, fixed_ok=False)
        self.assertIn("png_all_black", out.at[0, "pcm_materialize_error"])
        (parked,) = list((root / "materialize_fail").iterdir())
        self.assertTrue((parked / "source.svg").is_file())
        self.assertIn("STILL FAILED", (root / "materialize_autofix" / parked.name / "fix.txt").read_text())

    def test_upload_runs_in_worker_thread_and_uses_its_uris(self):
        import threading

        root = Path(tempfile.mkdtemp())
        seen: list[str] = []

        def upload(_idx, ident, paths):
            seen.append(threading.current_thread().name)
            return [f"gs://b/pcm/{ident}.png"]

        out, _ = self._run_materialize(root, f"<svg>{self.STYLE}<circle r='1'/></svg>", True, on_pngs=upload)
        self.assertEqual(len(seen), 1)
        self.assertNotEqual(seen[0], threading.main_thread().name)
        self.assertTrue(json.loads(out.at[0, "pcm_diagram_paths"])[0].startswith("gs://b/pcm/"))

    def test_upload_error_is_recorded_as_gcs_flush(self):
        root = Path(tempfile.mkdtemp())

        def upload(_idx, _ident, _paths):
            raise RuntimeError("boom")

        out, _ = self._run_materialize(root, f"<svg>{self.STYLE}<circle r='1'/></svg>", True, on_pngs=upload)
        self.assertTrue(out.at[0, "pcm_materialize_error"].startswith("gcs_flush: boom"))
        self.assertEqual(str(out.at[0, "pcm_diagram_paths"]) in ("", "nan", "None"), True)


class BioNoRedrawTests(unittest.TestCase):
    def test_harvested_image_without_status_is_not_redrawn(self):
        df = pd.DataFrame(
            [
                {"diagram_required": "Yes", "subject": "Biology", "bio_image_batch_status": "",
                 "gpt_image_path": "", "gpt_image_gcs_uri": "gs://b/biology/a.png"},
                {"diagram_required": "Yes", "subject": "Biology", "bio_image_batch_status": "error",
                 "gpt_image_path": "", "gpt_image_gcs_uri": ""},
            ]
        )
        self.assertEqual(skip_mask(df, "bio_image").tolist(), [True, False])

    def test_harvest_marks_status_ok(self):
        from batch_stages import apply_openai_image_batch_status

        df = pd.DataFrame([{"batch_line_id": "q1__v1", "question_id": "q1", "version_id": "v1"}])
        apply_openai_image_batch_status(df, ["q1__v1"], {"q1__v1": Path("/tmp/x.png")}, {}, stage="bio_image")
        self.assertEqual(df.at[0, "bio_image_batch_status"], "ok")


class _FakeBatch:
    def __init__(self, bid, status, output_file_id=None):
        self.id = bid
        self.status = status
        self.output_file_id = output_file_id
        self.error_file_id = None
        self.errors = None


class _FakeBatches:
    def __init__(self, by_id):
        self.by_id = by_id
        self.retrieved = []

    def retrieve(self, bid):
        self.retrieved.append(bid)
        return self.by_id[bid]


class _FakeClient:
    def __init__(self, by_id):
        self.batches = _FakeBatches(by_id)


class BioHarvestTests(unittest.TestCase):
    def _run(self, jobs, by_id, downloads, done_ids=None):
        import openai_image_batch as oib

        client = _FakeClient(by_id)
        with tempfile.TemporaryDirectory() as tmp, \
                patch.object(oib, "load_openai_jobs_list", return_value=jobs), \
                patch.object(oib, "write_openai_job_sidecar"), \
                patch.object(oib, "download_batch_images", side_effect=lambda c, b, d: (downloads[b.id], {})):
            out = oib.harvest_openai_image_jobs(client, Path(tmp), Path(tmp), Path(tmp), done_ids=done_ids)
        return out, client

    def test_cancelling_is_in_flight_and_cancelled_partial_is_kept(self):
        jobs = [
            {"batch_id": "b1", "custom_ids": ["a", "b"]},
            {"batch_id": "b2", "custom_ids": ["c", "d"]},
        ]
        by_id = {"b1": _FakeBatch("b1", "cancelling"), "b2": _FakeBatch("b2", "cancelled", "file-x")}
        (saved, errors, inflight, _), _ = self._run(jobs, by_id, {"b2": {"c": Path("/tmp/c.png")}})
        self.assertEqual(inflight, {"a", "b"})
        self.assertEqual(set(saved), {"c"})
        self.assertEqual(set(errors), {"d"})

    def test_rows_with_an_image_keep_the_first_one(self):
        jobs = [
            {"batch_id": "old", "custom_ids": ["a"]},
            {"batch_id": "dup", "custom_ids": ["a", "b"]},
        ]
        by_id = {"old": _FakeBatch("old", "completed", "f1"), "dup": _FakeBatch("dup", "cancelled", "f2")}
        downloads = {"old": {"a": Path("/tmp/a1.png")}, "dup": {"a": Path("/tmp/a2.png"), "b": Path("/tmp/b.png")}}
        (saved, _, _, _), client = self._run(jobs, by_id, downloads, done_ids={"a"})
        self.assertEqual(saved, {"b": Path("/tmp/b.png")})
        self.assertNotIn("old", client.batches.retrieved)


    def test_download_failure_holds_ids_instead_of_redraw(self):
        import openai_image_batch as oib

        jobs = [{"batch_id": "b1", "custom_ids": ["a", "b"]}]
        client = _FakeClient({"b1": _FakeBatch("b1", "completed", "f1")})
        with tempfile.TemporaryDirectory() as tmp, \
                patch.object(oib, "load_openai_jobs_list", return_value=jobs), \
                patch.object(oib, "write_openai_job_sidecar"), \
                patch.object(oib, "download_batch_images", side_effect=RuntimeError("net")):
            saved, errors, inflight, _ = oib.harvest_openai_image_jobs(client, Path(tmp), Path(tmp), Path(tmp))
        self.assertEqual((saved, errors, inflight), ({}, {}, {"a", "b"}))

    def test_paid_but_not_downloaded_ids(self):
        from wave_runner import DOWNLOAD_FAILED_PREFIX, paid_but_not_downloaded

        errs = {"a": f"{DOWNLOAD_FAILED_PREFIX} b1: net", "b": "content_policy"}
        self.assertEqual(paid_but_not_downloaded(errs), {"a"})


class BioRetryHarvestTests(unittest.TestCase):
    def test_retry_skips_rows_with_retry_image_or_in_flight(self):
        import wave_runner as wr

        data = pd.DataFrame(
            [
                {"question_id": "a", "version_id": "1", "gpt_image_path_retry": "",
                 "gpt_image_gcs_uri_retry": "gs://b/biology_retry/a.png"},
                {"question_id": "b", "version_id": "1", "gpt_image_path_retry": "", "gpt_image_gcs_uri_retry": ""},
                {"question_id": "c", "version_id": "1", "gpt_image_path_retry": "", "gpt_image_gcs_uri_retry": ""},
            ]
        )
        in_flight = {batch_line_id(data.iloc[1], 1)}
        harvest = lambda *a, **k: ({}, {}, in_flight, [])
        with tempfile.TemporaryDirectory() as tmp:
            left = wr._harvest_bio_retry({"wdir": Path(tmp)}, data, data, None, Path(tmp), Path(tmp), harvest)
        self.assertEqual(left["question_id"].tolist(), ["c"])


class RetryJudgeNeedsRetryImageTests(unittest.TestCase):
    def test_bio_row_with_only_gcs_image_is_pending_not_error(self):
        row = pd.Series({"diagram_required": "Yes", "subject": "Biology", "gpt_image_path": "",
                         "gpt_image_gcs_uri": "gs://b/biology/a.png"})
        self.assertEqual(pipeline_status(row), "pending")


class BioLmmImageTests(unittest.TestCase):
    def test_retry_gcs_image_beats_original_after_cleanup(self):
        import lmm_uploader as lu

        row = pd.Series(
            {
                "subject": "Biology",
                "artifact_path": "/gone/a_retry.png",
                "gpt_image_path_retry": "/gone/a_retry.png",
                "gpt_image_gcs_uri_retry": "gs://bk/w/biology_retry/a.png",
                "gpt_image_path": "/gone/a.png",
                "gpt_image_gcs_uri": "gs://bk/w/biology/a.png",
            }
        )
        pulled = []

        def fake_pull(uri, dest):
            pulled.append(uri)
            Path(dest).write_bytes(b"png")

        with tempfile.TemporaryDirectory() as tmp, patch("vertex_batch.download_gcs_file", side_effect=fake_pull):
            orig = lu._ensure_local_png("gs://bk/w/biology/a.png", Path(tmp))
            got = lu.resolve_diagram_png_path(row, dest_dir=Path(tmp))
            self.assertNotEqual(got, orig)
            self.assertEqual(Path(got).name, "a.png")
        self.assertEqual(pulled, ["gs://bk/w/biology/a.png", "gs://bk/w/biology_retry/a.png"])


class LmmRetryFailureTests(unittest.TestCase):
    def test_summarize_lmm_retry_work_counts_upload_failed(self):
        import lmm_uploader as lu

        ck = pd.DataFrame(
            [
                {"gds_id": "a", "material_id": "m1", "lmm_upload_status": "upload_failed"},
                {"gds_id": "b", "material_id": "m2", "lmm_upload_status": "uploaded"},
                {"gds_id": "c", "material_id": "m3", "lmm_upload_status": "pending_upload"},
            ]
        )
        s = lu.summarize_lmm_retry_work(ck)
        self.assertEqual(s["upload_failed"], 1)
        self.assertEqual(s["pending_upload"], 1)
        self.assertEqual(s["total"], 2)

    def test_write_lmm_failure_report_skips_ok_rows(self):
        import lmm_uploader as lu

        ck = pd.DataFrame(
            [
                {"gds_id": "a", "lmm_upload_status": "upload_failed", "lmm_upload_error": "timeout"},
                {"gds_id": "b", "lmm_upload_status": "uploaded_png_only"},
            ]
        )
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "failures.csv"
            n = lu.write_lmm_failure_report(ck, path)
            self.assertEqual(n, 1)
            out = pd.read_csv(path)
            self.assertEqual(out["gds_id"].tolist(), ["a"])


class EnsureGdsIdTests(unittest.TestCase):
    def test_fills_missing_gds_id_from_batch_line_id(self):
        from gds_schema import ensure_gds_id_column

        df = pd.DataFrame(
            [
                {"question_id": "q1", "version_id": "v1", "batch_line_id": "q1__v1", "gds_id": "q1__v1"},
                {"question_id": "q2", "version_id": "v2", "batch_line_id": "q2__v2", "gds_id": float("nan")},
            ]
        )
        out = ensure_gds_id_column(df)
        self.assertEqual(out.loc[1, "gds_id"], "q2__v2")


class LmmCheckpointDedupeTests(unittest.TestCase):
    def test_recreated_row_replaces_failed_row(self):
        import lmm_uploader as lu

        class Cfg:
            bulk_create_workers = 1

        class Client:
            config = Cfg()

            def bulk_create_batch(self, batch):
                return ["m-new" for _ in batch]

        with tempfile.TemporaryDirectory() as tmp:
            ck = Path(tmp) / "ck.csv"
            pd.DataFrame(
                [
                    {"gds_id": "a", "material_id": "", "lmm_upload_status": "bulk_create_failed"},
                    {"gds_id": "b", "material_id": "m-b", "lmm_upload_status": "uploaded"},
                ]
            ).to_csv(ck, index=False)
            pending = pd.DataFrame([{"gds_id": "a"}, {"gds_id": "b"}])
            out = lu.run_bulk_create_phase(Client(), pending, ck, parallel=False)
        self.assertEqual(sorted(out["gds_id"].tolist()), ["a", "b"])
        self.assertEqual(out.set_index("gds_id").at["a", "material_id"], "m-new")

    def test_publish_merge_keeps_one_row_per_id(self):
        from wave_runner import dedupe_lmm_checkpoint

        ck = pd.DataFrame(
            [
                {"gds_id": "a", "material_id": "m1"},
                {"gds_id": "a", "material_id": ""},
                {"gds_id": "b", "material_id": ""},
            ]
        )
        out = dedupe_lmm_checkpoint(ck)
        self.assertEqual(out["gds_id"].tolist(), ["a", "b"])
        self.assertEqual(out.set_index("gds_id").at["a", "material_id"], "m1")

    def test_completed_identities_only_lmm_ok_rows(self):
        from wave_runner import write_completed_identities

        with tempfile.TemporaryDirectory() as tmp:
            wdir = Path(tmp)
            merged = pd.DataFrame(
                [
                    {
                        "question_id": "q1",
                        "version_id": "v1",
                        "vtag_id": "vt-a",
                        "lmm_upload_status": "uploaded",
                    },
                    {
                        "question_id": "q2",
                        "version_id": "v2",
                        "vtag_id": "vt-b",
                        "lmm_upload_status": "upload_failed",
                    },
                    {
                        "id": "q3",
                        "version_id": "v3",
                        "vtag_id": " vt-c ",
                        "lmm_upload_status": "uploaded_png_only",
                    },
                ]
            )
            n = write_completed_identities(wdir, merged)
            self.assertEqual(n, 2)
            out = pd.read_csv(wdir / "completed_identities.csv")
            self.assertEqual(len(out), 2)
            self.assertEqual(set(out["question_id"]), {"q1", "q3"})
            self.assertIn("stream", out.columns)
            self.assertIn("subject", out.columns)
            self.assertEqual(out.loc[out["question_id"] == "q3", "vtag_id"].iloc[0], "vt-c")


class BoardTrackSplitTests(unittest.TestCase):
    def test_bio_pass_lines_do_not_light_up_pcm_boxes(self):
        import wave_board as wb

        rs = pd.DataFrame(
            [
                {"step": "retry", "status": "ok", "t_start": "2026-09-28T06:00:00+00:00", "track": ""},
                {"step": "bio-image", "status": "ok", "t_start": "2026-09-28T06:10:00+00:00",
                 "t_end": "2026-09-28T06:20:00+00:00", "track": ""},
                {"step": "retry", "status": "running", "t_start": "2026-09-28T07:00:00+00:00", "track": ""},
                {"step": "judge", "status": "ok", "t_start": "2026-09-28T07:30:00+00:00", "track": "pcm"},
            ]
        )
        latest = wb.latest_by_step(rs)
        pcm, bio = wb.split_latest_by_track(rs, bio_end=wb._bio_image_ended_at(latest), overlap_pending=False)
        self.assertEqual(pcm["retry"]["status"], "ok")
        self.assertEqual(bio["retry"]["status"], "running")
        self.assertIn("judge", pcm)
        self.assertNotIn("judge", bio)

    def test_noop_rerun_does_not_hide_substantive_step(self):
        import wave_board as wb

        rs = pd.DataFrame(
            [
                {
                    "step": "judge",
                    "status": "ok",
                    "n_ok": 10521,
                    "t_start": "2026-10-10T17:29:05+00:00",
                    "t_end": "2026-10-10T17:43:39+00:00",
                    "track": "pcm",
                },
                {
                    "step": "judge",
                    "status": "skipped_all_ok",
                    "n_ok": 0,
                    "t_start": "2026-10-10T17:59:08+00:00",
                    "t_end": "2026-10-10T17:59:12+00:00",
                    "track": "pcm",
                },
            ]
        )
        latest = wb.latest_by_step(rs)
        self.assertEqual(latest["judge"]["status"], "ok")
        self.assertEqual(int(float(latest["judge"]["n_ok"])), 10521)

    def test_running_start_row_superseded_by_ok(self):
        import wave_board as wb

        rs = pd.DataFrame(
            [
                {"step": "ingest", "status": "running", "t_start": "2026-10-09T17:03:35+00:00"},
                {
                    "step": "ingest",
                    "status": "ok",
                    "t_start": "2026-10-09T17:03:35+00:00",
                    "t_end": "2026-10-09T17:04:06+00:00",
                },
            ]
        )
        latest = wb.latest_by_step(rs)
        self.assertEqual(latest["ingest"]["status"], "ok")

    def test_overlap_run_keeps_untracked_lines_on_pcm(self):
        import wave_board as wb

        row = {"step": "retry", "status": "running", "t_start": "2026-09-28T07:00:00+00:00", "track": ""}
        from datetime import datetime, timezone

        end = datetime(2026, 9, 28, 6, 0, tzinfo=timezone.utc)
        self.assertFalse(wb.is_bio_pass_row(row, bio_end=end, overlap_pending=True))
        self.assertTrue(wb.is_bio_pass_row(row, bio_end=end, overlap_pending=False))


class IngestPerTrackQuotaTests(unittest.TestCase):
    def test_takes_first_n_per_track_in_order(self):
        from gds_schema import take_per_track

        df = pd.DataFrame({"subject": ["Biology", "Physics", "Biology", "Maths", "Chemistry", "Biology"],
                           "k": range(6)})
        out = take_per_track(df, bio_n=2, pcm_n=2)
        self.assertEqual(out["k"].tolist(), [0, 1, 2, 3])

    def test_short_track_keeps_what_exists(self):
        from gds_schema import take_per_track

        df = pd.DataFrame({"subject": ["Physics", "Maths"], "k": [0, 1]})
        out = take_per_track(df, bio_n=500, pcm_n=500)
        self.assertEqual(out["k"].tolist(), [0, 1])


class IngestPostFilterLimitTests(unittest.TestCase):
    def test_scan_stops_after_kept_target_skipping_secondaries(self):
        from unittest.mock import patch

        import wave_runner as wr

        df = pd.DataFrame(
            [
                {"question_id": "p1", "version_id": "1", "bot_response_solution": "ok", "subject": "Physics"},
                {"question_id": "sec", "version_id": "2", "bot_response_solution": "ok", "subject": "Chemistry"},
                {"question_id": "p2", "version_id": "3", "bot_response_solution": "ok", "subject": "Maths"},
            ]
        )
        dead: list = []
        skipped: list = []

        def _is_sec(qid, _vid):
            return qid == "sec"

        import ingest_gates as ig

        rejections: list = []
        with patch.object(ig, "is_secondary_mapping_id", side_effect=_is_sec), patch.object(
            ig, "primary_key_for_secondary", return_value="p1::1"
        ):
            keep_idx, cursor, n = wr._ingest_scan_frame(
                df,
                wave_id="wtest",
                dead=dead,
                secondary_skipped=skipped,
                rejections=rejections,
                keep_target=2,
                already_kept=0,
            )
        self.assertEqual(len(rejections), 1)
        self.assertEqual(rejections[0]["error_class"], "secondary_duplicate_mapping")
        self.assertEqual(n, 3)
        self.assertEqual(len(keep_idx), 2)
        self.assertEqual(df.loc[keep_idx[0], "question_id"], "p1")
        self.assertEqual(df.loc[keep_idx[1], "question_id"], "p2")
        self.assertEqual(len(skipped), 1)
        self.assertEqual(cursor, "p2__3")


class WaveCampaignGcsTests(unittest.TestCase):
    def test_batch_gcs_campaign_root_by_product(self):
        import os

        from wave_campaign import ENV_GCS_CAMPAIGN_ROOT, batch_gcs_campaign_root

        os.environ.pop(ENV_GCS_CAMPAIGN_ROOT, None)
        self.assertEqual(batch_gcs_campaign_root("jee_mains"), "Waves_Jee_Mains_20261130")
        self.assertEqual(batch_gcs_campaign_root("pre_medical"), "Waves_Pre_Medical_20261130")
        self.assertEqual(batch_gcs_campaign_root("pncf"), "Waves_Pncf_20261130")
        self.assertEqual(batch_gcs_campaign_root("qa_rag_10k"), "svg_batch_778k/qa_rag_10k")
        self.assertEqual(batch_gcs_campaign_root("pncf_bio"), "svg_batch_778k/pncf_bio_40k")

    def test_pncf_bio_rejects_pre_medical_gcs_override(self):
        import os

        from wave_campaign import ENV_GCS_CAMPAIGN_ROOT, batch_gcs_campaign_root

        os.environ[ENV_GCS_CAMPAIGN_ROOT] = "svg_batch_778k/pre_medical_bio_264k"
        try:
            with self.assertRaises(SystemExit):
                batch_gcs_campaign_root("pncf_bio")
        finally:
            os.environ.pop(ENV_GCS_CAMPAIGN_ROOT, None)

    def test_trial_bio_allows_264k_gcs_override(self):
        import os

        from wave_campaign import ENV_GCS_CAMPAIGN_ROOT, batch_gcs_campaign_root

        os.environ[ENV_GCS_CAMPAIGN_ROOT] = "svg_batch_778k/pre_medical_bio_264k"
        try:
            self.assertEqual(
                batch_gcs_campaign_root("trial_pre_medical_bio"),
                "svg_batch_778k/pre_medical_bio_264k",
            )
        finally:
            os.environ.pop(ENV_GCS_CAMPAIGN_ROOT, None)

    def test_set_wave_gcs_prefix_pre_medical(self):
        import os

        from wave_io import set_wave_gcs_prefix

        os.environ["SVG_PIPELINE_PRODUCT"] = "pre_medical"
        prefix = set_wave_gcs_prefix("w001", product="pre_medical")
        self.assertEqual(prefix, "svg_batch_778k/pre_medical_3.5L/w001")
        self.assertEqual(os.environ["BATCH_GCS_PREFIX"], prefix)


class CampaignStatusBoardTests(unittest.TestCase):
    def test_stream_bucket(self):
        from campaign_status_board import stream_bucket

        self.assertEqual(stream_bucket("STREAM_JEE_MAINS"), "JEE Mains")
        self.assertEqual(stream_bucket("STREAM_NEET_PREMED"), "NEET Premedical")
        self.assertEqual(stream_bucket("STREAM_PNCF"), "PNCF")

    def test_pipeline_pending_by_subject(self):
        from campaign_status_board import summarize_pipeline_pending_by_subject

        rows = [
            {
                "_wave": "w001",
                "diagram_required": "Yes",
                "subject": "Biology",
                "stream": "STREAM_JEE_MAINS",
            },
            {
                "_wave": "w001",
                "diagram_required": "Yes",
                "subject": "Biology",
                "stream": "STREAM_JEE_MAINS",
            },
            {
                "_wave": "w002",
                "diagram_required": "Yes",
                "subject": "Physics",
                "stream": "STREAM_JEE_MAINS",
                "judge_batch_status": "",
                "pcm_diagram_paths": "",
                "svg_code": "<svg/>",
            },
        ]
        tbl = summarize_pipeline_pending_by_subject(pd.DataFrame(rows))
        self.assertEqual(int(tbl["pipeline_pending"].sum()), 3)
        bio = tbl[tbl["subject"] == "Biology"]
        self.assertEqual(int(bio.iloc[0]["pipeline_pending"]), 2)
        self.assertEqual(int(bio.iloc[0]["biology_rows"]), 2)

    def test_pipeline_blockers_include_message(self):
        from campaign_status_board import summarize_pipeline_blockers
        from pipeline_failure_export import pipeline_blocker_message

        row = {
            "_wave": "w011",
            "diagram_required": "Yes",
            "subject": "Physics",
            "stream": "STREAM_JEE_MAINS",
            "question_id": "b51f00de-afd7-11ee-8d4d-86c3d2487f1d",
            "version_id": "1728545630345",
            "judge_batch_status": "",
            "pcm_diagram_paths": "",
            "svg_code": "<svg/>",
        }
        blk = summarize_pipeline_blockers(pd.DataFrame([row]))
        self.assertEqual(len(blk), 1)
        self.assertEqual(blk.iloc[0]["pipeline_failure_reason"], "materialize_missing_png")
        self.assertEqual(
            blk.iloc[0]["blocker_message"],
            pipeline_blocker_message("materialize_missing_png"),
        )
        self.assertEqual(blk.iloc[0]["wave"], "w011")


class WaveDeliveryExportTests(unittest.TestCase):
    def test_bare_lmm_url_becomes_markdown_image(self):
        from wave_delivery_export import solution_with_markdown_images

        url = "https://lmm-bucket-public.allen-live.in/1dae22f7-72c8-453d-bce0-d655f23113bc/original.png"
        text = f"See diagram:\n{url}\nDone."
        out = solution_with_markdown_images(text)
        self.assertIn(f"![]({url})", out)
        self.assertNotIn(f"\n{url}\n", out)

    def test_lmm_urls_document_order_bare_before_markdown(self):
        from wave_delivery_export import lmm_urls_in_solution_text

        u1 = "https://lmm-bucket-public.allen-live.in/11111111-1111-1111-1111-111111111111/original.png"
        u2 = "https://lmm-bucket-public.allen-live.in/22222222-2222-2222-2222-222222222222/original.png"
        text = f"First:\n{u1}\nLater:\n![]({u2})\n"
        self.assertEqual(lmm_urls_in_solution_text(text), [u1, u2])

    def test_inline_content_ids_from_url_uuid(self):
        from wave_delivery_export import build_inline_image_content_ids

        url = "https://lmm-bucket-public.allen-live.in/1dae22f7-72c8-453d-bce0-d655f23113bc/original.png"
        payload = json.loads(build_inline_image_content_ids([url], "fallback-mat"))
        self.assertEqual(
            payload["0"],
            {
                "content_id": "1dae22f7-72c8-453d-bce0-d655f23113bc",
                "url": url,
            },
        )

    def test_complete_eng_final_merges_census_and_shipped(self):
        from complete_eng_final_export import build_complete_eng_final

        census = pd.DataFrame(
            [
                {"question_id": "q1", "version_id": "v1", "stream": "stream_a"},
                {"question_id": "q2", "version_id": "v2", "stream": "stream_b"},
            ]
        )
        shipped = pd.DataFrame(
            [
                {
                    "question_id": "q1",
                    "version_id": "v1",
                    "stream": "stream_a",
                    "llm_solution_text_with_images": "hello",
                    "inline_image_content_ids": "{}",
                }
            ]
        )
        out = build_complete_eng_final(census, shipped)
        self.assertEqual(len(out), 2)
        r1 = out[out["question_id"] == "q1"].iloc[0]
        r2 = out[out["question_id"] == "q2"].iloc[0]
        self.assertEqual(r1["llm_solution_text_with_images"], "hello")
        self.assertEqual(r2["llm_solution_text_with_images"], "")
        self.assertEqual(r2["inline_image_content_ids"], "")

    def test_placement_prose_audit_flags_drift(self):
        import tempfile
        from pathlib import Path
        from placement_prose_audit import audit_placement_prose_drift
        from wave_io import working_path

        with tempfile.TemporaryDirectory() as tmp:
            wdir = Path(tmp)
            df = pd.DataFrame(
                [
                    {
                        "question_id": "q1",
                        "version_id": "v1",
                        "diagram_required": "Yes",
                        "subject": "Chemistry",
                        "placement_batch_status": "ok",
                        "bot_response_solution": "Same intro.\n\nFinal line.",
                        "solution_with_image": "Same intro.\n\n<diagram_1>\n\nEdited final line.",
                        "pcm_diagram_paths": '["gs://x/d.png"]',
                    }
                ]
            )
            df.to_parquet(working_path(wdir), index=False)
            drift = audit_placement_prose_drift(wdir)
            self.assertEqual(len(drift), 1)

    def test_sanitize_lmm_cdn_url_strips_glued_leadin(self):
        from wave_delivery_export import sanitize_lmm_cdn_url

        base = "https://lmm-bucket-public.allen-live.in/486bbf1e-df2d-4139-b14e-35228d6f6578/original.png"
        self.assertEqual(sanitize_lmm_cdn_url(f"{base}Because"), base)
        self.assertEqual(sanitize_lmm_cdn_url(f"{base}While"), base)

    def test_delivery_row_inline_map_matches_markdown_after_glued_bare_url(self):
        from wave_delivery_export import delivery_row_from_merged

        base = "https://lmm-bucket-public.allen-live.in/486bbf1e-df2d-4139-b14e-35228d6f6578/original.png"
        row = {
            "question_id": "q1",
            "version_id": "v1",
            "stream": "STREAM_JEE_MAINS",
            "solution_final": f"Intro.\n{base}Because energy is released.\n",
            "material_id": "486bbf1e-df2d-4139-b14e-35228d6f6578",
            "lmm_diagram_png_url": base,
        }
        out = delivery_row_from_merged(row)
        payload = json.loads(out["inline_image_content_ids"])
        self.assertEqual(payload["0"]["url"], base)
        self.assertIn(f"![]({base})", out["llm_solution_text_with_images"])
        self.assertIn("Because energy", out["llm_solution_text_with_images"])

    def test_inline_map_ignores_svg_column_when_not_in_solution(self):
        from wave_delivery_export import delivery_row_from_merged

        png = "https://lmm-bucket-public.allen-live.in/aaaa-bbbb-cccc-dddd-eeeeeeeeeeee/original.png"
        svg = "https://lmm-bucket-private.allen-live.in/aaaa-bbbb-cccc-dddd-eeeeeeeeeeee/sc/svg/x.svg"
        row = {
            "question_id": "q1",
            "version_id": "v1",
            "stream": "STREAM_JEE_MAINS",
            "solution_final": f"Text only.\n\n![]({png})\n",
            "material_id": "aaaa-bbbb-cccc-dddd-eeeeeeeeeeee",
            "lmm_diagram_png_url": png,
            "lmm_diagram_svg_url": svg,
        }
        out = delivery_row_from_merged(row)
        payload = json.loads(out["inline_image_content_ids"])
        self.assertEqual(list(payload.keys()), ["0"])
        self.assertEqual(payload["0"]["url"], png)

    def test_delivery_basename_shape(self):
        from wave_delivery_export import delivery_basename

        name = delivery_basename(15000, "w004", "STREAM_JEE_MAINS", "20261009_153045")
        self.assertEqual(name, "Eng_final_image_15k_w004_jee_mains_20261009_153045")

    def test_parse_eng_final_stream_from_filename(self):
        from sanity_checks_in_each_WAVE.solution_compare import parse_eng_final_stream_from_filename

        token = parse_eng_final_stream_from_filename(
            "Eng_final_image_10284_w002_jee_mains_20261012_220233.csv"
        )
        self.assertEqual(token, "jee_mains")

    def test_placement_url_count_expectation(self):
        from sanity_checks_in_each_WAVE.classifier_eng_checks import check_placement_urls_vs_eng_final
        import pandas as pd

        url = "https://lmm-bucket-public.allen-live.in/aaaa-bbbb-cccc-dddd-eeeeeeeeeeee/original.png"
        eng = pd.DataFrame(
            [
                {
                    "question_id": "q1",
                    "version_id": "v1",
                    "stream": "STREAM_JEE_MAINS",
                    "llm_solution_text_with_images": f"A\n![]({url})\nB",
                    "inline_image_content_ids": "{}",
                }
            ]
        )
        placement = pd.DataFrame(
            [
                {
                    "question_id": "q1",
                    "version_id": "v1",
                    "solution_with_image": "A\n<diagram_1>\nB",
                }
            ]
        )
        findings = check_placement_urls_vs_eng_final(eng, placement)
        codes = {f.code for f in findings}
        self.assertNotIn("placement_url_count_mismatch", codes)

    def test_wave_sanity_flags_diagram_placeholder_in_eng_final(self):
        import pandas as pd

        from sanity_checks_in_each_WAVE.wave_sanity import validate_eng_final_dataframe

        url = "https://lmm-bucket-public.allen-live.in/aaaa-bbbb-cccc-dddd-eeeeeeeeeeee/original.png"
        df = pd.DataFrame(
            [
                {
                    "question_id": "q1",
                    "version_id": "v1",
                    "stream": "STREAM_JEE_MAINS",
                    "llm_solution_text_with_images": f"Step 1\n![]({url})\nStep 2\n<diagram_2>",
                    "inline_image_content_ids": json.dumps(
                        {"0": {"content_id": "aaaa-bbbb-cccc-dddd-eeeeeeeeeeee", "url": url}}
                    ),
                }
            ]
        )
        findings = validate_eng_final_dataframe(df)
        codes = {f.code for f in findings}
        self.assertIn("diagram_placeholder_in_delivery", codes)

    def test_normalize_diagram_placeholder_newline(self):
        from solution_png_export import normalize_diagram_placeholders
        from lmm_uploader import solution_with_url

        broken = "text\n<\ndiagram_1>\nmore"
        self.assertEqual(normalize_diagram_placeholders(broken), "text\n<diagram_1>\nmore")
        url = "https://lmm-bucket-public.allen-live.in/uuid/original.png"
        fixed = solution_with_url(broken, url)
        self.assertIn(url, fixed)
        self.assertNotIn("diagram_1", fixed)

    def test_normalize_solution_prose_collapses_space_after_image_slot(self):
        from sanity_checks_in_each_WAVE.solution_compare import normalize_solution_prose

        bot = "Crystal lattices. Among the given options, pick A."
        url = "https://lmm-bucket-public.allen-live.in/uuid/original.png"
        delivered = f"Crystal lattices. \n![]({url})\nAmong the given options, pick A."
        self.assertEqual(normalize_solution_prose(bot), normalize_solution_prose(delivered))

    def test_repair_row_needs_diagram_only_for_placeholders(self):
        from repair_diagram_placeholder_delivery import (
            _row_needs_working_repair,
            _text_needs_diagram_repair,
        )

        prose = "Step 1: Use $\\text{KMnO}_4$ oxidation. No diagram here."
        self.assertFalse(_text_needs_diagram_repair(prose))
        row_ok = {
            "lmm_diagram_png_url": "https://lmm-bucket-public.allen-live.in/uuid/original.png",
            "lmm_upload_status": "uploaded",
            "solution_final": prose,
            "solution_with_image": prose,
        }
        self.assertFalse(_row_needs_working_repair(row_ok))
        broken = "Done.\n\n<\ndiagram_1>\n\nNext"
        self.assertTrue(_text_needs_diagram_repair(broken))
        eng_ok = f"Done.\n\n![](https://lmm-bucket-public.allen-live.in/uuid/original.png)\n\nNext"
        row_stale_working = {
            **row_ok,
            "solution_final": broken,
            "solution_with_image": broken,
        }
        self.assertFalse(_row_needs_working_repair(row_stale_working, eng_text=eng_ok))

    def test_solution_with_diagram_urls_replaces_both_slots(self):
        from lmm_uploader import solution_with_diagram_urls

        u1 = "https://lmm-bucket-public.allen-live.in/aaaa/original.png"
        u2 = "https://lmm-bucket-public.allen-live.in/bbbb/original.png"
        text = "Intro\n<diagram_1>\nMiddle\n<diagram_2>\nEnd"
        out = solution_with_diagram_urls(text, [u1, u2])
        self.assertIn(u1, out)
        self.assertIn(u2, out)
        self.assertNotIn("diagram_1", out)
        self.assertNotIn("diagram_2", out)

    def test_collect_row_lmm_png_urls_three_slots(self):
        import pandas as pd

        from lmm_uploader import collect_row_lmm_png_urls

        u1 = "https://lmm-bucket-public.allen-live.in/a/original.png"
        u2 = "https://lmm-bucket-public.allen-live.in/b/original.png"
        u3 = "https://lmm-bucket-public.allen-live.in/c/original.png"
        row = pd.Series(
            {
                "lmm_diagram_png_url": u1,
                "lmm_diagram2_png_url": u2,
                "lmm_diagram3_png_url": u3,
            }
        )
        self.assertEqual(collect_row_lmm_png_urls(row), [u1, u2, u3])

    def test_duplicate_lmm_url_skips_primary_secondary_copy(self):
        import pandas as pd

        from sanity_checks_in_each_WAVE.lmm_delivery_checks import check_duplicate_urls_in_eng_final

        url = "https://lmm-bucket-public.allen-live.in/aaaa-bbbb-cccc-dddd-eeeeeeeeeeee/original.png"
        text = f"Step\n![]({url})"
        eng = pd.DataFrame(
            [
                {"question_id": "q1", "version_id": "v_primary", "llm_solution_text_with_images": text},
                {"question_id": "q2", "version_id": "v_sec", "llm_solution_text_with_images": text},
            ]
        )
        working = pd.DataFrame(
            [
                {
                    "question_id": "q1",
                    "version_id": "v_primary",
                    "duplicate_mapping_role": "",
                    "secondary_duplicate_primary_key": "",
                },
                {
                    "question_id": "q2",
                    "version_id": "v_sec",
                    "duplicate_mapping_role": "secondary_shipped",
                    "secondary_duplicate_primary_key": "q1::v_primary",
                },
            ]
        )
        findings = check_duplicate_urls_in_eng_final(eng, working)
        self.assertEqual(findings, [])

    def test_duplicate_lmm_url_flags_two_primaries(self):
        import pandas as pd

        from sanity_checks_in_each_WAVE.lmm_delivery_checks import check_duplicate_urls_in_eng_final

        url = "https://lmm-bucket-public.allen-live.in/aaaa-bbbb-cccc-dddd-eeeeeeeeeeee/original.png"
        text = f"![]({url})"
        eng = pd.DataFrame(
            [
                {"question_id": "q1", "version_id": "v1", "llm_solution_text_with_images": text},
                {"question_id": "q2", "version_id": "v2", "llm_solution_text_with_images": text},
            ]
        )
        findings = check_duplicate_urls_in_eng_final(eng, pd.DataFrame())
        codes = {f.code for f in findings}
        self.assertIn("duplicate_lmm_url_across_rows", codes)

    def test_wave_sanity_findings_csv_export(self):
        from sanity_checks_in_each_WAVE.findings import SanityFinding, WaveSanityReport
        from sanity_checks_in_each_WAVE.sanity_report_csv import build_findings_csv_rows

        report = WaveSanityReport(wave="w001", generated_at_utc="2026-01-01T00:00:00Z")
        report.add(SanityFinding("demo_error", "error", "Something broke", count=2, sample=[{"q": "1"}]))
        report.add(SanityFinding("demo_info", "info", "All good", count=1))
        rows = build_findings_csv_rows(report)
        self.assertTrue(any(r["section"] == "meta" and r["code"] == "status" for r in rows))
        finding_rows = [r for r in rows if r["section"] == "finding"]
        self.assertEqual(finding_rows[0]["severity"], "error")
        self.assertEqual(finding_rows[0]["code"], "demo_error")

    def test_wave_sanity_flags_diagram_2_placeholder_explicit(self):
        import pandas as pd

        from sanity_checks_in_each_WAVE.lmm_delivery_checks import check_diagram_2_placeholder_in_eng_final

        url = "https://lmm-bucket-public.allen-live.in/aaaa-bbbb-cccc-dddd-eeeeeeeeeeee/original.png"
        df = pd.DataFrame(
            [
                {
                    "question_id": "q1",
                    "version_id": "v1",
                    "llm_solution_text_with_images": f"![]({url})\n<diagram_2>",
                }
            ]
        )
        findings = check_diagram_2_placeholder_in_eng_final(df)
        codes = {f.code for f in findings}
        self.assertIn("diagram_2_placeholder_in_eng_final", codes)
        self.assertEqual(findings[0].severity, "error")

    def test_duplicate_lmm_url_within_row_finding(self):
        from sanity_checks_in_each_WAVE.extended_checks import check_duplicate_lmm_url_within_row
        import pandas as pd

        url = "https://lmm-bucket-public.allen-live.in/aaaa-bbbb-cccc-dddd-eeeeeeeeeeee/original.png"
        eng = pd.DataFrame(
            [
                {
                    "question_id": "q1",
                    "version_id": "v1",
                    "llm_solution_text_with_images": f"![]({url})\n\n![]({url})",
                    "inline_image_content_ids": "{}",
                }
            ]
        )
        findings = check_duplicate_lmm_url_within_row(eng)
        self.assertTrue(any(f.code == "duplicate_lmm_url_within_row" for f in findings))

    def test_repair_missing_eng_final_parquets(self):
        from wave_delivery_export import repair_missing_eng_final_parquets

        with tempfile.TemporaryDirectory() as tmp:
            wdir = Path(tmp)
            csv_path = wdir / "Eng_final_image_10073_w001_jee_mains_20261012_220205.csv"
            pd.DataFrame(
                [{"question_id": "q", "version_id": "v", "stream": "S", "llm_solution_text_with_images": "x", "inline_image_content_ids": "{}"}]
            ).to_csv(csv_path, index=False)
            pq = csv_path.with_suffix(".parquet")
            self.assertFalse(pq.is_file())
            n = repair_missing_eng_final_parquets(wdir)
            self.assertEqual(n, 1)
            self.assertTrue(pq.is_file())

    def test_prune_stale_eng_final_exports_keeps_latest_only(self):
        from wave_delivery_export import prune_stale_eng_final_exports

        with tempfile.TemporaryDirectory() as tmp:
            wdir = Path(tmp)
            old_csv = wdir / "Eng_final_image_10067_w001_jee_mains_20261012_214108.csv"
            old_pq = wdir / "Eng_final_image_10067_w001_jee_mains_20261012_214108.parquet"
            new_csv = wdir / "Eng_final_image_10073_w001_jee_mains_20261012_220205.csv"
            new_pq = wdir / "Eng_final_image_10073_w001_jee_mains_20261012_220205.parquet"
            other = wdir / "output_final.csv"
            for p in (old_csv, old_pq, new_csv, new_pq, other):
                p.write_text("x", encoding="utf-8")
            n = prune_stale_eng_final_exports(wdir, [new_csv, new_pq])
            self.assertEqual(n, 2)
            self.assertFalse(old_csv.is_file())
            self.assertTrue(new_csv.is_file())
            self.assertTrue(other.is_file())


class IngestPlanTests(unittest.TestCase):
    def test_slice_for_wave(self):
        from ingest_wave_plan import slice_for_wave

        plan = {
            "stream": "STREAM_JEE_MAINS",
            "waves": {
                "w001": {"after_id": "", "limit": 15000},
                "w002": {"after_id": "q1__v1", "limit": 15000},
            },
        }
        s1 = slice_for_wave(plan, "w001")
        self.assertEqual(s1.after_id, "")
        self.assertEqual(s1.limit, 15000)
        s2 = slice_for_wave(plan, "w002")
        self.assertEqual(s2.after_id, "q1__v1")


class IngestChainVerifyTests(unittest.TestCase):
    def test_compare_identity_keys(self):
        from ingest_chain_verify import compare_identity_keys

        self.assertEqual(compare_identity_keys("a__1", "a__1"), 0)
        self.assertEqual(compare_identity_keys("a__1", "a__2"), -1)
        self.assertEqual(compare_identity_keys("b__0", "a__9"), 1)

    def test_parse_ingest_run_extra(self):
        from ingest_chain_verify import parse_ingest_run_extra

        extra = (
            "after_id=6c2feec1-affe-11ee-8d4d-86c3d2487f1d__1766573949251; "
            "last=7eb39927-affa-11ee-8d4d-86c3d2487f1d__1788718113773; duplicates=26"
        )
        after_id, last = parse_ingest_run_extra(extra)
        self.assertTrue(after_id.startswith("6c2feec1"))
        self.assertTrue(last.startswith("7eb39927"))

    def test_cursor_overlap_detected(self):
        from ingest_chain_verify import compare_identity_keys

        prev_last = "6c6cbdbf-b005-11ee-8d4d-86c3d2487f1d__1764246403704"
        next_after = "6c2feec1-affe-11ee-8d4d-86c3d2487f1d__1766573949251"
        self.assertLess(compare_identity_keys(next_after, prev_last), 0)


class IngestGatesTests(unittest.TestCase):
    def test_classify_rejection_reasons(self):
        from ingest_gates import (
            ERROR_IGNORED_SUBJECT,
            ERROR_MISSING_IDENTITY,
            classify_ingest_rejection,
        )

        row = {"question_id": "", "version_id": "1", "subject": "Physics"}
        err, _ = classify_ingest_rejection(row, 0)
        self.assertEqual(err, ERROR_MISSING_IDENTITY)

        row = {
            "question_id": "q",
            "version_id": "v",
            "subject": "English",
            "subject_raw": "English",
            "bot_response_solution": "has text",
        }
        err, _ = classify_ingest_rejection(row, 0)
        self.assertEqual(err, ERROR_IGNORED_SUBJECT)

    def test_bot_lmm_url_audit(self):
        from ingest_gates import (
            ERROR_BOT_SOLUTION_HAS_LMM_URL,
            audit_bot_solution_lmm_urls_frame,
            bot_solution_lmm_urls,
            classify_ingest_rejection,
        )
        import pandas as pd

        url = "https://lmm-bucket-public.allen-live.in/aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee/original.png"
        row = {
            "question_id": "q1",
            "version_id": "v1",
            "subject": "Physics",
            "bot_response_solution": f"Intro.\n\n![]({url})\n\nSteps.",
        }
        self.assertEqual(bot_solution_lmm_urls(row), [url])
        err, _ = classify_ingest_rejection(row, 0)
        self.assertIsNone(err)
        audit = audit_bot_solution_lmm_urls_frame(pd.DataFrame([row]))
        self.assertEqual(len(audit), 1)
        self.assertEqual(int(audit.iloc[0]["lmm_url_count"]), 1)

        old = os.environ.get("INGEST_REJECT_BOT_LMM_URL")
        os.environ["INGEST_REJECT_BOT_LMM_URL"] = "1"
        try:
            err, detail = classify_ingest_rejection(row, 0)
            self.assertEqual(err, ERROR_BOT_SOLUTION_HAS_LMM_URL)
            self.assertIn("lmm-bucket", detail)
        finally:
            if old is None:
                os.environ.pop("INGEST_REJECT_BOT_LMM_URL", None)
            else:
                os.environ["INGEST_REJECT_BOT_LMM_URL"] = old


class DuplicateMappingTests(unittest.TestCase):
    def setUp(self):
        import duplicate_mapping as dm

        dm.reset_mapping_cache()
        self._tmpdir = tempfile.mkdtemp()
        self._path = Path(self._tmpdir) / "mapping.json"
        self._path.write_text(
            json.dumps(
                {
                    "00095225-afd1-11ee-9384-e2807b4aead7::1704902267922": [
                        "43307377-affa-11ee-8d4d-86c3d2487f1d::1708085141000",
                        "5b50080b-b000-11ee-8d4d-86c3d2487f1d::1721653098000",
                    ]
                }
            ),
            encoding="utf-8",
        )
        self._old_env = os.environ.get("PRIMARY_DUPLICATE_MAPPING_PATH")
        os.environ["PRIMARY_DUPLICATE_MAPPING_PATH"] = str(self._path)
        dm.reset_mapping_cache()

    def tearDown(self):
        import duplicate_mapping as dm

        dm.reset_mapping_cache()
        if self._old_env is None:
            os.environ.pop("PRIMARY_DUPLICATE_MAPPING_PATH", None)
        else:
            os.environ["PRIMARY_DUPLICATE_MAPPING_PATH"] = self._old_env
        dm.reset_mapping_cache()

    def test_primary_not_secondary(self):
        from duplicate_mapping import is_secondary_mapping_id, mapping_identity_key

        qid = "00095225-afd1-11ee-9384-e2807b4aead7"
        vid = "1704902267922"
        self.assertFalse(is_secondary_mapping_id(qid, vid))
        self.assertEqual(mapping_identity_key(qid, vid), f"{qid}::{vid}")

    def test_secondary_resolves_primary(self):
        from duplicate_mapping import is_secondary_mapping_id, primary_key_for_secondary

        qid = "43307377-affa-11ee-8d4d-86c3d2487f1d"
        vid = "1708085141000"
        self.assertTrue(is_secondary_mapping_id(qid, vid))
        self.assertEqual(
            primary_key_for_secondary(qid, vid),
            "00095225-afd1-11ee-9384-e2807b4aead7::1704902267922",
        )

    def test_secondary_skip_only_when_primary_in_source(self):
        import ingest_gates as ig

        primary_q, primary_v = "00095225-afd1-11ee-9384-e2807b4aead7", "1704902267922"
        sec_q, sec_v = "43307377-affa-11ee-8d4d-86c3d2487f1d", "1708085141000"
        sec_row = {
            "question_id": sec_q,
            "version_id": sec_v,
            "subject": "Physics",
            "bot_response_solution": "sol",
        }
        keys_alone = ig.source_identity_keys_from_frame(
            pd.DataFrame([{"question_id": sec_q, "version_id": sec_v}])
        )
        err, _ = ig.classify_ingest_rejection(sec_row, 0, source_identity_keys=keys_alone)
        self.assertIsNone(err)

        both = ig.source_identity_keys_from_frame(
            pd.DataFrame(
                [
                    {"question_id": primary_q, "version_id": primary_v},
                    {"question_id": sec_q, "version_id": sec_v},
                ]
            )
        )
        err, msg = ig.classify_ingest_rejection(sec_row, 0, source_identity_keys=both)
        self.assertEqual(err, ig.ERROR_SECONDARY_MAPPING)
        self.assertIn("both in ingest source", msg)


class IngestDuplicateTests(unittest.TestCase):
    def test_repeats_are_split_out_with_full_rows(self):
        from gds_schema import split_duplicate_questions

        df = pd.DataFrame(
            [
                {"question_id": "q1", "version_id": "v1", "bot_response_solution": "first"},
                {"question_id": "q2", "version_id": "v1", "bot_response_solution": "other"},
                {"question_id": "q1", "version_id": "v1", "bot_response_solution": "repeat"},
                {"question_id": "q1", "version_id": "v2", "bot_response_solution": "new version"},
                {"question_id": "", "version_id": "", "bot_response_solution": "no id"},
                {"question_id": "", "version_id": "", "bot_response_solution": "no id again"},
            ]
        )
        kept, dups = split_duplicate_questions(df)
        self.assertEqual(kept["bot_response_solution"].tolist(), ["first", "other", "new version", "no id", "no id again"])
        self.assertEqual(len(dups), 1)
        self.assertEqual(dups.iloc[0]["duplicate_of"], "q1__v1")
        self.assertEqual(dups.iloc[0]["bot_response_solution"], "repeat")
        self.assertEqual(set(df.columns) - set(dups.columns), set())

    def test_no_repeats_gives_empty_duplicates(self):
        from gds_schema import split_duplicate_questions

        df = pd.DataFrame([{"question_id": "q1", "version_id": "v1"}, {"question_id": "q2", "version_id": "v1"}])
        kept, dups = split_duplicate_questions(df)
        self.assertEqual(len(kept), 2)
        self.assertTrue(dups.empty)


class LmmContentUrlExtractTests(unittest.TestCase):
    def test_extract_primary_and_secondary_from_bulk_shape(self):
        from lmm_uploader import _extract_content_urls

        mid = "7821e397-0ffa-4993-82ab-188fb1f9cee9"
        payload = {
            "data": [
                {
                    "id": mid,
                    "primary": f"https://lmm-bucket-public.allen-live.in/{mid}/original.png",
                    "secondary": f"https://lmm-bucket-private.allen-live.in/{mid}/sc/svg/secondaryContent.svg",
                }
            ]
        }
        urls = _extract_content_urls(payload)
        self.assertIn("original.png", urls["primary"])
        self.assertIn("secondaryContent.svg", urls["secondary"])

    def test_fetch_material_urls_waits_for_secondary_when_required(self):
        import lmm_uploader
        from lmm_uploader import LMMClient, LMMConfig

        mid = "7821e397-0ffa-4993-82ab-188fb1f9cee9"
        primary_only = {
            "files": [f"https://lmm-bucket-public.allen-live.in/{mid}/original.png"]
        }
        both = {
            "files": [
                f"https://lmm-bucket-public.allen-live.in/{mid}/original.png",
                f"https://lmm-bucket-private.allen-live.in/{mid}/sc/svg/secondaryContent.svg",
            ]
        }
        replies = [primary_only, both]

        client = object.__new__(LMMClient)
        client.config = LMMConfig(bearer_token="t", max_retries=1, retry_backoff_s=0, url_poll_s=30.0, url_poll_interval_s=0.01)

        with patch.object(LMMClient, "_post", side_effect=replies) as post, patch.object(
            lmm_uploader.time, "sleep"
        ):
            out = client.fetch_material_urls(mid, require_secondary=True)
        self.assertIn("secondaryContent.svg", out["secondary"])
        self.assertEqual(post.call_count, 2)


class LmmThrottleRetryTests(unittest.TestCase):
    class _Resp:
        def __init__(self, code, text="", payload=None):
            self.status_code = code
            self.text = text
            self.content = b"{}" if payload is not None else b""
            self._payload = payload

        def json(self):
            return self._payload

    def _client(self):
        from lmm_uploader import LMMClient, LMMConfig

        client = object.__new__(LMMClient)
        client.config = LMMConfig(bearer_token="t", max_retries=3, retry_backoff_s=0)
        return client

    def test_cdn_block_waits_and_then_succeeds(self):
        import lmm_uploader

        blocked = self._Resp(403, "<H1>403 ERROR</H1>Request blocked. too much traffic")
        replies = [blocked] * 5 + [self._Resp(200, payload={"ok": 1})]
        with patch.object(lmm_uploader.requests, "post", side_effect=replies) as post, patch.object(
            lmm_uploader.time, "sleep"
        ) as sleep:
            self.assertEqual(self._client()._post("/x", {}), {"ok": 1})
        self.assertEqual(post.call_count, 6)
        self.assertEqual([c.args[0] for c in sleep.call_args_list], [10, 20, 40, 80, 90])

    def test_real_403_still_fails_fast(self):
        import lmm_uploader

        denied = self._Resp(403, '{"error":"forbidden"}')
        with patch.object(lmm_uploader.requests, "post", return_value=denied) as post, patch.object(
            lmm_uploader.time, "sleep"
        ):
            with self.assertRaises(RuntimeError):
                self._client()._post("/x", {})
        self.assertEqual(post.call_count, 3)


class LmmAutoRetryRoundsTests(unittest.TestCase):
    def _ck(self, rows):
        return pd.DataFrame(rows, columns=["gds_id", "material_id", "lmm_upload_status", "lmm_upload_error"])

    def test_failed_uploads_retried_until_ok(self):
        import lmm_uploader

        ck_path = Path(tempfile.mkdtemp()) / "ck.csv"
        start = self._ck([["a", "m1", "uploaded", ""], ["b", "m2", "upload_failed", "HTTP 403 Request blocked"]])
        rounds_seen = []

        def fake_upload(_client, checkpoint, _path):
            rounds_seen.append(int(checkpoint["lmm_upload_status"].eq("upload_failed").sum()))
            out = checkpoint.copy()
            out["lmm_upload_status"] = "uploaded"
            return out

        with patch.object(lmm_uploader, "run_upload_phase", side_effect=fake_upload), patch.object(
            lmm_uploader, "run_bulk_create_phase"
        ) as create, patch.object(lmm_uploader.time, "sleep"):
            out = lmm_uploader.retry_failed_lmm_rows(None, pd.DataFrame(), start, ck_path, rounds=2, wait_s=0)
        self.assertEqual(rounds_seen, [1])
        create.assert_not_called()
        self.assertTrue(out["lmm_upload_status"].eq("uploaded").all())

    def test_only_cdn_blocked_creates_are_recreated(self):
        import lmm_uploader

        ck_path = Path(tempfile.mkdtemp()) / "ck.csv"
        start = self._ck(
            [
                ["a", "", "bulk_create_failed", "HTTP 403: Request blocked."],
                ["b", "", "bulk_create_failed", "timeout after 120s"],
            ]
        )
        written = {}

        def fake_create(_client, _pending, path, **_kw):
            kept = pd.read_csv(path)
            written["gds"] = kept["gds_id"].tolist()
            return pd.concat([kept, self._ck([["a", "m9", "pending_upload", ""]])], ignore_index=True)

        def fake_upload(_client, checkpoint, _path):
            out = checkpoint.copy()
            out.loc[out["lmm_upload_status"].eq("pending_upload"), "lmm_upload_status"] = "uploaded"
            return out

        with patch.object(lmm_uploader, "run_bulk_create_phase", side_effect=fake_create) as create, patch.object(
            lmm_uploader, "run_upload_phase", side_effect=fake_upload
        ), patch.object(lmm_uploader.time, "sleep"):
            out = lmm_uploader.retry_failed_lmm_rows(None, pd.DataFrame(), start, ck_path, rounds=2, wait_s=0)
        self.assertEqual(create.call_count, 1)
        self.assertEqual(written["gds"], ["b"])
        self.assertEqual(dict(zip(out["gds_id"], out["lmm_upload_status"])), {"b": "bulk_create_failed", "a": "uploaded"})


class BoardLmmFailureSummaryTests(unittest.TestCase):
    def test_counts_still_failed_and_manual_checks(self):
        from wave_board import lmm_failure_summary

        ck = pd.DataFrame(
            [
                {"gds_id": "a", "lmm_upload_status": "uploaded_png_only", "lmm_upload_error": ""},
                {"gds_id": "b", "lmm_upload_status": "uploaded", "lmm_upload_error": ""},
                {"gds_id": "c", "lmm_upload_status": "upload_failed", "lmm_upload_error": "HTTP 403 x: Request blocked."},
                {"gds_id": "d", "lmm_upload_status": "bulk_create_failed", "lmm_upload_error": "read timeout"},
                {"gds_id": "e", "lmm_upload_status": "pending_upload", "lmm_upload_error": ""},
            ]
        )
        s = lmm_failure_summary(ck)
        self.assertEqual((s["ok"], s["failed"], s["manual_check"], s["pending"]), (2, 2, 1, 1))
        needs = dict(zip(s["rows"]["gds_id"], s["rows"]["needs"]))
        self.assertEqual(needs["c"], "re-run LMM")
        self.assertIn("by hand", needs["d"])
        self.assertIn("CDN blocked (too much traffic)", s["reasons"]["reason"].tolist())

    def test_empty_checkpoint(self):
        from wave_board import lmm_failure_summary

        self.assertEqual(lmm_failure_summary(pd.DataFrame())["failed"], 0)


class StorageClientCacheTests(unittest.TestCase):
    def test_client_is_built_once(self):
        import vertex_batch

        made: list[int] = []

        class FakeClient:
            def __init__(self, project=None):
                made.append(1)

        fake_storage = type("S", (), {"Client": FakeClient})
        with patch.object(vertex_batch, "_STORAGE_CLIENT", None), patch.dict(
            "sys.modules", {"google.cloud.storage": fake_storage}
        ), patch("google.cloud.storage", fake_storage, create=True):
            a = vertex_batch._use_storage_client()
            b = vertex_batch._use_storage_client()
        self.assertIs(a, b)
        self.assertEqual(len(made), 1)


class BoardVertexPollTests(unittest.TestCase):
    def test_submitted_vertex_not_worker_alarm(self):
        from pathlib import Path

        import pandas as pd

        from wave_board import live_or_inferred_step

        rs = pd.DataFrame(
            [
                {
                    "step": "classifier",
                    "status": "submitted",
                    "job_name": "projects/p/locations/global/batchPredictionJobs/999",
                    "t_start": "2026-01-01T00:00:00+00:00",
                }
            ]
        )
        step, inferred, alarm = live_or_inferred_step(rs, Path("/tmp/no_such_wave"))
        self.assertEqual(step, "classifier")
        self.assertTrue(inferred)
        self.assertEqual(alarm, "")


class BoardPipelineHealthTests(unittest.TestCase):
    def test_generation_error_ignored_before_pcm(self):
        import tempfile

        import wave_board as wb

        with tempfile.TemporaryDirectory() as tmp:
            wdir = Path(tmp)
            df = pd.DataFrame(
                [
                    {
                        "diagram_required": "Yes",
                        "subject": "Physics",
                        "svg_code": "",
                        "classifier_batch_status": "ok",
                    }
                ]
            )
            df.to_parquet(wdir / "working.parquet", index=False)
            rs = pd.DataFrame(
                [{"step": "classifier", "status": "ok", "t_end": "2026-01-01T00:00:00+00:00"}]
            )
            rs.to_csv(wdir / "run_status.csv", index=False)
            self.assertFalse(wb.pcm_downstream_started(wdir, rs))
            actionable, await_pcm = wb.pipeline_row_issue_counts_split(wdir, rs)
            self.assertEqual(await_pcm, 1)
            self.assertEqual(actionable.get("generation_error", 0), 0)

    def test_generation_error_actionable_after_pcm_step(self):
        import tempfile

        import wave_board as wb

        with tempfile.TemporaryDirectory() as tmp:
            wdir = Path(tmp)
            df = pd.DataFrame(
                [
                    {
                        "diagram_required": "Yes",
                        "subject": "Physics",
                        "svg_code": "",
                        "classifier_batch_status": "ok",
                    }
                ]
            )
            df.to_parquet(wdir / "working.parquet", index=False)
            rs = pd.DataFrame(
                [{"step": "pcm-svg", "status": "failed", "t_end": "2026-01-01T00:00:00+00:00"}]
            )
            rs.to_csv(wdir / "run_status.csv", index=False)
            self.assertTrue(wb.pcm_downstream_started(wdir, rs))
            actionable, await_pcm = wb.pipeline_row_issue_counts_split(wdir, rs)
            self.assertEqual(await_pcm, 0)
            self.assertEqual(actionable.get("generation_error"), 1)


class MaterializeAsyncioSafeTests(unittest.TestCase):
    def test_materialize_uses_safe_runner_when_asyncio_loop_running(self):
        import batch_stages

        root = Path(tempfile.mkdtemp())
        svg = "<svg><circle r='1'/></svg>"
        safe_calls: list[bool] = []

        def fake_safe(fn):
            safe_calls.append(True)
            return fn()

        with patch.object(batch_stages, "require_unicode_font"), patch.object(
            batch_stages, "playwright_event_loop_running", return_value=True
        ), patch.object(batch_stages, "_run_sync_playwright_safe", side_effect=fake_safe), patch.object(
            batch_stages, "materialize_pcm_diagram_pngs_padded", side_effect=lambda *a, **k: ["/tmp/x.png"]
        ), patch.object(
            batch_stages, "_playwright_chromium_launch", return_value=type("B", (), {"close": lambda s: None})()
        ), patch("playwright.sync_api.sync_playwright", return_value=type("PW", (), {"start": lambda s: s, "stop": lambda s: None})()):
            df = pd.DataFrame(
                [{"diagram_required": "Yes", "subject": "Maths", "batch_line_id": "row1", "svg_code": svg}]
            )
            batch_stages.materialize_pcm(df, root / "images" / "pcm_diagrams")
        self.assertEqual(safe_calls, [True])

    def test_prepare_playwright_unsets_cursor_sandbox_path(self):
        from solution_png_export import prepare_playwright_for_materialize

        old = os.environ.get("PLAYWRIGHT_BROWSERS_PATH")
        try:
            os.environ["PLAYWRIGHT_BROWSERS_PATH"] = "/tmp/cursor-sandbox-cache/foo/playwright"
            prepare_playwright_for_materialize()
            self.assertNotIn("PLAYWRIGHT_BROWSERS_PATH", os.environ)
        finally:
            if old is None:
                os.environ.pop("PLAYWRIGHT_BROWSERS_PATH", None)
            else:
                os.environ["PLAYWRIGHT_BROWSERS_PATH"] = old


class PipelineFailureExportTests(unittest.TestCase):
    def test_materialize_missing_not_quality_fail(self):
        from pipeline_failure_export import frame_pipeline_failures, pipeline_failure_reason

        row = {
            "diagram_required": "Yes",
            "subject": "Physics",
            "question_id": "b51f00de-afd7-11ee-8d4d-86c3d2487f1d",
            "version_id": "1728545630345",
            "judge_batch_status": "",
            "pcm_diagram_paths": "",
            "svg_code": "<svg/>",
        }
        self.assertEqual(pipeline_failure_reason(row), "materialize_missing_png")
        part = frame_pipeline_failures(pd.DataFrame([row]))
        self.assertEqual(len(part), 1)

    def test_judge_parse_error_included(self):
        from pipeline_failure_export import pipeline_failure_reason

        row = {
            "diagram_required": "Yes",
            "subject": "Chemistry",
            "judge_batch_status": "ok",
            "tech_judge_overall_verdict": "ERROR",
            "svg_code": "<svg/>",
            "pcm_diagram_paths": '["/tmp/x.png"]',
        }
        self.assertEqual(pipeline_failure_reason(row), "judge_parse_error")

    def test_bio_not_started_excluded_on_pcm_overlap(self):
        from pipeline_failure_export import frame_pipeline_failures

        row = {
            "diagram_required": "Yes",
            "subject": "Biology",
            "judge_batch_status": "",
        }
        self.assertTrue(frame_pipeline_failures(pd.DataFrame([row])).empty)

    def test_quality_rejudge_fail_excluded(self):
        from pipeline_failure_export import frame_pipeline_failures

        row = {
            "diagram_required": "Yes",
            "subject": "Physics",
            "judge_batch_status": "ok",
            "tech_judge_overall_verdict": "Fail",
            "tech_judge_overall_verdict_after_retry": "Fail",
            "pcm_retry_batch_status": "ok",
            "pcm_diagram_paths_retry": '["/tmp/r.png"]',
            "svg_code": "<svg/>",
            "pcm_diagram_paths": '["/tmp/x.png"]',
        }
        self.assertTrue(frame_pipeline_failures(pd.DataFrame([row])).empty)


class WaveRetryHealthTests(unittest.TestCase):
    def test_complete_when_no_fails(self):
        from wave_health import assess_retry_track

        df = pd.DataFrame(
            [
                {
                    "diagram_required": "Yes",
                    "subject": "Physics",
                    "judge_batch_status": "ok",
                    "tech_judge_overall_verdict": "Pass",
                }
            ]
        )
        s = assess_retry_track(df)
        self.assertTrue(s["complete"])

    def test_incomplete_when_fail_without_rejudge(self):
        from wave_health import assess_retry_track

        df = pd.DataFrame(
            [
                {
                    "diagram_required": "Yes",
                    "subject": "Physics",
                    "judge_batch_status": "ok",
                    "tech_judge_overall_verdict": "Fail",
                    "pcm_retry_batch_status": "ok",
                    "svg_code_retry": "<svg></svg>",
                    "pcm_diagram_paths_retry": "",
                }
            ]
        )
        s = assess_retry_track(df)
        self.assertFalse(s["complete"])
        self.assertEqual(s["rejudge_pending"], 1)
        self.assertEqual(s["retry_png_missing"], 1)


class ResolveRowIndexTests(unittest.TestCase):
    def test_prebuilt_index_does_not_rescan_the_frame(self):
        from batch_stages import line_id_index, resolve_row_index

        df = pd.DataFrame(
            [{"question_id": f"q{i}", "version_id": f"v{i}"} for i in range(40)]
        )
        index = line_id_index(df)
        with patch.object(pd.DataFrame, "iterrows", side_effect=AssertionError("rescanned")):
            self.assertEqual(resolve_row_index(df, "q39__v39", index), 39)
            self.assertIsNone(resolve_row_index(df, "missing__id", index))

    def test_merge_and_status_hit_the_last_row_once(self):
        from batch_stages import apply_openai_image_batch_status, merge_openai_image_paths

        df = pd.DataFrame(
            [{"question_id": f"q{i}", "version_id": f"v{i}", "subject": "Biology"} for i in range(30)]
        )
        saved = {f"q{i}__v{i}": Path(f"/tmp/retry_{i}.png") for i in (0, 29)}
        n = merge_openai_image_paths(df, saved, path_col="gpt_image_path_retry")
        apply_openai_image_batch_status(df, list(saved), saved, {}, stage="bio_retry")
        self.assertEqual(n, 2)
        self.assertEqual(df.at[29, "gpt_image_path_retry"], "/tmp/retry_29.png")
        self.assertEqual(df.at[0, "bio_retry_batch_status"], "ok")
        self.assertEqual(df.at[29, "bio_retry_batch_status"], "ok")
        self.assertTrue(pd.isna(df.at[1, "bio_retry_batch_status"]) or df.at[1, "bio_retry_batch_status"] in ("", None))


if __name__ == "__main__":
    unittest.main()
