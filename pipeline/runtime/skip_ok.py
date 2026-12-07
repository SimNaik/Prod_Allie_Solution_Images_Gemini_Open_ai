"""Skip-if-ok predicates. See WAVE_RUNNER_SPEC.md §5."""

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

import pandas as pd

from gds_schema import is_diagram_yes, normalize_field
from solution_placement import is_biology_row, is_pcm_row
from solution_png_export import load_pcm_diagram_png_paths

YES_NO = {"yes", "no", "y", "n"}
PASS_FAIL = {"pass", "fail"}
LMM_DONE = {"uploaded", "ok", "complete", "completed"}


def _text(value) -> str:
    return normalize_field(value)


def _is_error_like(value) -> bool:
    return _text(value).upper().startswith("ERROR")


def _status_ok(value) -> bool:
    return _text(value).lower() == "ok"


def _gs(value) -> bool:
    return _text(value).startswith("gs://")


def _file(value) -> bool:
    path = _text(value)
    return bool(path) and Path(path).is_file()


def skip_mask(df: pd.DataFrame, step: str) -> pd.Series:
    """True = skip this row for `step`."""
    if df.empty:
        return pd.Series(dtype=bool)
    step = step.replace("-", "_")
    idx = df.index
    false = pd.Series(False, index=idx)

    if step == "images":
        return df.apply(lambda r: _gs(r.get("question_image_gcs_uri")), axis=1)

    if step == "classifier":
        def _ok(r):
            flag = _text(r.get("diagram_required")).lower()
            return _status_ok(r.get("classifier_batch_status")) and flag in YES_NO and not _is_error_like(r.get("diagram_required"))

        return df.apply(_ok, axis=1)

    if step in {"pcm_svg", "pcm-svg"}:
        def _ok(r):
            if not (is_diagram_yes(r.get("diagram_required")) and is_pcm_row(r)):
                return True
            svg = _text(r.get("svg_code"))
            return _status_ok(r.get("pcm_svg_batch_status")) and bool(svg) and not _is_error_like(svg)

        return df.apply(_ok, axis=1)

    if step in {"bio_image", "bio-image"}:
        def _ok(r):
            if not (is_diagram_yes(r.get("diagram_required")) and is_biology_row(r)):
                return True
            # A drawn image is paid for; never re-draw it without --force, whatever the status says.
            return _file(r.get("gpt_image_path")) or _gs(r.get("gpt_image_gcs_uri"))

        return df.apply(_ok, axis=1)

    if step == "materialize":
        def _ok(r):
            if not is_diagram_yes(r.get("diagram_required")):
                return True
            if is_biology_row(r):
                return _gs(r.get("gpt_image_gcs_uri")) or _file(r.get("gpt_image_path"))
            paths = load_pcm_diagram_png_paths(r.get("pcm_diagram_paths"))
            return bool(paths) and all(Path(p).is_file() or str(p).startswith("gs://") for p in paths)

        return df.apply(_ok, axis=1)

    if step == "placement":
        def _ok(r):
            if not is_diagram_yes(r.get("diagram_required")):
                return True
            sol = _text(r.get("solution_with_image"))
            return _status_ok(r.get("placement_batch_status")) and "<diagram_" in sol.lower()

        return df.apply(_ok, axis=1)

    if step == "judge":
        def _ok(r):
            if not is_diagram_yes(r.get("diagram_required")):
                return True
            verd = _text(r.get("tech_judge_overall_verdict")).lower()
            return _status_ok(r.get("judge_batch_status")) and verd in PASS_FAIL

        return df.apply(_ok, axis=1)

    if step == "retry":
        def _ok(r):
            verd = _text(r.get("tech_judge_overall_verdict")).lower()
            if verd == "pass" or not is_diagram_yes(r.get("diagram_required")):
                return True
            if verd != "fail":
                return True
            after = _text(r.get("tech_judge_overall_verdict_after_retry")).lower()
            return after in PASS_FAIL

        return df.apply(_ok, axis=1)

    if step == "finalize":
        return df["pipeline_status"].map(lambda v: bool(_text(v))) if "pipeline_status" in df.columns else false

    return false


def work_frame(df: pd.DataFrame, step: str, *, force: bool) -> pd.DataFrame:
    if force:
        return df
    mask = skip_mask(df, step)
    return df.loc[~mask].copy()
