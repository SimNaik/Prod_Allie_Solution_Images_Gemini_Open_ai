"""Join Eng_final to working.parquet and eligibility masks."""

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

import pandas as pd

from gds_schema import is_diagram_yes, normalize_field, question_id_of, version_id_of
from judge_parse import effective_verdict, pipeline_status as row_pipeline_status
from wave_delivery_export import LMM_UPLOAD_OK


def identity_columns(df: pd.DataFrame) -> pd.DataFrame:
    out = df.copy()
    out["_q"] = out["question_id"].map(normalize_field) if "question_id" in out.columns else ""
    out["_v"] = out["version_id"].map(normalize_field) if "version_id" in out.columns else ""
    if out["_q"].eq("").all() and len(out):
        out["_q"] = [question_id_of(row) for _, row in out.iterrows()]
        out["_v"] = [version_id_of(row) for _, row in out.iterrows()]
    return out


def merge_eng_with_working(eng: pd.DataFrame, working: pd.DataFrame) -> pd.DataFrame:
    if eng.empty or working.empty:
        return pd.DataFrame()
    e = identity_columns(eng)
    w = identity_columns(working)
    extra = [c for c in w.columns if c not in e.columns and c not in ("question_id", "version_id")]
    return e.merge(w[["_q", "_v"] + extra], on=["_q", "_v"], how="left")


def pipeline_status_series(working: pd.DataFrame) -> pd.Series:
    if "pipeline_status" in working.columns:
        return working["pipeline_status"].astype(str)
    return working.apply(row_pipeline_status, axis=1).astype(str)


def eligible_for_eng_final_mask(working: pd.DataFrame) -> pd.Series:
    """Verified diagram rows that passed judge and LMM (intended Eng_final population)."""
    ps = pipeline_status_series(working)
    diag = working.get("diagram_required", pd.Series("", index=working.index))
    lmm = working.get("lmm_upload_status", pd.Series("", index=working.index)).astype(str)
    verdict = working.apply(lambda r: effective_verdict(r).lower(), axis=1)
    return (
        ps.isin({"verified", "verified_after_retry"})
        & diag.map(is_diagram_yes)
        & lmm.isin(LMM_UPLOAD_OK)
        & verdict.eq("pass")
    )
