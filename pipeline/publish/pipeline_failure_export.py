"""Export mid-pipeline failures (ingest → retry) before finalize/LMM.

Rows stay in ``working.parquet``; this file is the review set for infrastructure /
step failures only. Judge quality outcomes (first-judge Fail with a completed retry
and re-judge Pass or Fail) are excluded — those are expected model verdicts, not
pipeline breakage.
"""

from __future__ import annotations

import sys as _sys
from pathlib import Path as _BootPath
_boot = _BootPath(__file__).resolve().parent
while _boot.name != "pipeline" and _boot != _boot.parent:
    _boot = _boot.parent
if str(_boot) not in _sys.path:
    _sys.path.insert(0, str(_boot))
import repo_root as _repo_root
_repo_root.install()

from pathlib import Path
from typing import Any

import pandas as pd

from gds_schema import batch_line_id, is_diagram_yes, normalize_field
from judge_parse import effective_verdict, pipeline_status
from solution_placement import is_biology_row, is_pcm_row
from solution_png_export import load_pcm_diagram_png_paths

FAILURE_COLUMNS = (
    "gds_id",
    "question_id",
    "version_id",
    "subject",
    "stream",
    "diagram_required",
    "pipeline_status",
    "pipeline_failure_reason",
    "judge_batch_status",
    "tech_judge_overall_verdict",
    "tech_judge_overall_verdict_after_retry",
    "pcm_materialize_error",
    "pcm_svg_batch_status",
    "placement_batch_status",
)

PIPELINE_BLOCKER_MESSAGES: dict[str, str] = {
    "classifier_pending": "Classifier has not returned Yes/No yet.",
    "classifier_error": "Classifier returned ERROR for diagram_required.",
    "materialize_missing_png": "PCM materialize did not produce PNG paths (broken or empty SVG).",
    "materialize_unparseable_svg": "PCM SVG code failed parse preflight before materialize.",
    "materialize_error": "PCM materialize failed (see pcm_materialize_error).",
    "pcm_svg_generation_error": "PCM SVG generation returned ERROR in svg_code.",
    "generation_error": "Diagram generation failed before judge.",
    "judge_pending": "Judge batch not finished or PNG not ready for judge.",
    "judge_parse_error": "Judge batch OK but verdict text could not be parsed.",
    "judge_fail_retry_incomplete": "First judge Fail; retry and/or re-judge not complete.",
    "pipeline_pending": "Diagram Yes row still in-flight on an earlier step.",
    "pipeline_blocked": "Blocked on pipeline step (see pipeline_status).",
}


def pipeline_blocker_message(reason: str) -> str:
    key = normalize_field(reason)
    if not key:
        return ""
    return PIPELINE_BLOCKER_MESSAGES.get(key, key.replace("_", " ").capitalize())


def _verdict(value) -> str:
    return normalize_field(value).lower()


def quality_retry_lane_complete(row) -> bool:
    """First-judge Fail with retry artifacts and a finished re-judge (Pass or Fail)."""
    if _verdict(row.get("tech_judge_overall_verdict")) != "fail":
        return False
    after = _verdict(row.get("tech_judge_overall_verdict_after_retry"))
    if after not in {"pass", "fail"}:
        return False
    if is_pcm_row(row):
        if normalize_field(row.get("pcm_retry_batch_status")).lower() != "ok":
            return False
        return bool(load_pcm_diagram_png_paths(row.get("pcm_diagram_paths_retry")))
    if is_biology_row(row):
        for col in ("gpt_image_path_retry", "gpt_image_gcs_uri_retry"):
            if normalize_field(row.get(col)):
                return True
        return False
    return False


def _bio_track_not_started(row) -> bool:
    """Bio Yes rows with no draw yet — normal on PCM-first overlap, not a PCM failure."""
    if not is_biology_row(row) or not is_diagram_yes(row.get("diagram_required")):
        return False
    for col in (
        "gpt_image_path",
        "gpt_image_gcs_uri",
        "gpt_image_path_retry",
        "gpt_image_gcs_uri_retry",
    ):
        if normalize_field(row.get(col)):
            return False
    bio_st = normalize_field(row.get("bio_image_batch_status")).lower()
    return bio_st not in {"ok", "error", "failed"} and not bio_st.startswith("error")


def pipeline_failure_reason(row) -> str | None:
    """Reason string if the row is blocked on pipeline/steps; None if OK or quality-only."""
    if _bio_track_not_started(row):
        return None
    if not is_diagram_yes(row.get("diagram_required")):
        flag = _verdict(row.get("diagram_required"))
        if flag in {"no", "n"}:
            return None
        if flag == "error":
            return "classifier_error"
        return "classifier_pending"

    if quality_retry_lane_complete(row):
        return None

    st = pipeline_status(row)
    if st in {"verified", "verified_after_retry"}:
        return None
    if st == "failed":
        return "judge_fail_retry_incomplete"

    if st == "judge_parse_error":
        return "judge_parse_error"
    if st == "generation_error":
        if is_pcm_row(row):
            err = normalize_field(row.get("pcm_materialize_error"))
            if err == "unparseable_svg_code":
                return "materialize_unparseable_svg"
            if err:
                return "materialize_error"
            if not load_pcm_diagram_png_paths(row.get("pcm_diagram_paths")):
                return "materialize_missing_png"
            svg_st = normalize_field(row.get("pcm_svg_batch_status")).lower()
            if svg_st in {"error", "failed"}:
                return "pcm_svg_generation_error"
            svg = normalize_field(row.get("svg_code"))
            if svg and "ERROR" in svg.upper():
                return "pcm_svg_generation_error"
            if svg_st not in {"ok", "skipped", "skip"} and not svg:
                return "pcm_svg_generation_error"
        return "generation_error"
    if st == "classifier_error":
        return "classifier_error"

    if normalize_field(row.get("judge_batch_status")).lower() != "ok":
        if is_pcm_row(row) and not load_pcm_diagram_png_paths(row.get("pcm_diagram_paths")):
            return "materialize_missing_png"
        return "judge_pending"

    verd = _verdict(effective_verdict(row))
    if verd == "fail":
        return "judge_fail_retry_incomplete"
    if verd.startswith("error"):
        return "judge_parse_error"

    if _verdict(row.get("tech_judge_overall_verdict")) == "fail":
        return "judge_fail_retry_incomplete"

    if st == "pending":
        return "pipeline_pending"
    return st or "pipeline_blocked"


def frame_pipeline_failures(df: pd.DataFrame) -> pd.DataFrame:
    rows: list[dict[str, Any]] = []
    for idx, row in df.iterrows():
        reason = pipeline_failure_reason(row)
        if not reason:
            continue
        out = {c: normalize_field(row.get(c)) for c in FAILURE_COLUMNS if c in df.columns}
        out["gds_id"] = out.get("gds_id") or batch_line_id(row, idx)
        out["pipeline_status"] = pipeline_status(row)
        out["pipeline_failure_reason"] = reason
        rows.append(out)
    if not rows:
        return pd.DataFrame(columns=list(FAILURE_COLUMNS))
    return pd.DataFrame(rows, columns=list(FAILURE_COLUMNS))


NON_WORKING_FAILURE_PARQUET = "non_working_failure.parquet"


def write_non_working_failure_export(wdir: Path, df: pd.DataFrame) -> int:
    """Write ``non_working_failure.parquet`` under the wave dir (parquet only)."""
    wdir = Path(wdir)
    part = frame_pipeline_failures(df)
    pq = wdir / NON_WORKING_FAILURE_PARQUET
    wdir.mkdir(parents=True, exist_ok=True)
    part.to_parquet(pq, index=False)
    legacy = wdir / "non_working_failure.csv"
    if legacy.is_file():
        legacy.unlink()
    return len(part)


def load_non_working_failure_parquet(wdir: Path) -> pd.DataFrame:
    path = Path(wdir) / NON_WORKING_FAILURE_PARQUET
    if not path.is_file():
        return pd.DataFrame(columns=list(FAILURE_COLUMNS))
    try:
        return pd.read_parquet(path)
    except Exception:
        return pd.DataFrame(columns=list(FAILURE_COLUMNS))
