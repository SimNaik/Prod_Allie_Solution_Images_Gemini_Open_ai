"""Campaign-wide status tables for Streamlit wave board (disk only, no CH/LMM API)."""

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

import re
from pathlib import Path
from typing import Any

import pandas as pd

from gds_schema import batch_line_id, is_diagram_yes, normalize_field, question_id_of, version_id_of
from judge_parse import effective_verdict, pipeline_status
from pipeline_failure_export import (
    PIPELINE_BLOCKER_MESSAGES,
    frame_pipeline_failures,
    pipeline_blocker_message,
    pipeline_failure_reason,
)
from solution_placement import is_biology_row, is_pcm_row
from wave_delivery_export import LMM_UPLOAD_OK, lmm_urls_in_solution_text

__all__ = (
    "duplicate_lmm_png_urls",
    "list_wave_dirs",
    "load_campaign_working",
    "load_clickhouse_mapping_summary",
    "load_ingest_identity_summary",
    "stream_bucket",
    "summarize_pipeline_blockers",
    "summarize_pipeline_pending_by_subject",
    "summarize_stream_totals",
    "summarize_subject_block",
    "summarize_wave_totals",
    "work_remaining_summary",
)

STREAM_BUCKET_RULES: tuple[tuple[str, str], ...] = (
    ("JEE Mains", r"jee.*mains|mains.*jee"),
    ("NEET Premedical", r"neet|premed"),
    ("PNCF", r"pncf"),
)


def stream_bucket(stream: str) -> str:
    text = normalize_field(stream).lower()
    if not text:
        return "Unknown"
    for label, pattern in STREAM_BUCKET_RULES:
        if re.search(pattern, text):
            return label
    if text.startswith("stream_"):
        return text.replace("stream_", "").replace("_", " ").title()
    return text.title() or "Unknown"


# Columns needed for status tables — excludes heavy OCR / solution blobs.
CAMPAIGN_WORKING_SLIM_COLUMNS: tuple[str, ...] = (
    "question_id",
    "version_id",
    "gds_id",
    "stream",
    "subject",
    "diagram_required",
    "tech_judge_overall_verdict",
    "tech_judge_overall_verdict_after_retry",
    "lmm_upload_status",
    "solution_final",
    "lmm_diagram_png_url",
    "lmm_diagram_svg_url",
    "pipeline_status",
    "judge_batch_status",
    "pcm_materialize_error",
    "pcm_svg_batch_status",
    "placement_batch_status",
    "pcm_retry_batch_status",
    "pcm_diagram_paths",
    "pcm_diagram_paths_retry",
    "bio_image_batch_status",
    "gpt_image_path",
    "gpt_image_gcs_uri",
    "gpt_image_path_retry",
    "gpt_image_gcs_uri_retry",
)


def list_wave_dirs(root: Path) -> list[str]:
    from wave_campaign import waves_root_dir

    waves_dir = waves_root_dir(root)
    if not waves_dir.is_dir():
        return []
    out = sorted(
        p.name
        for p in waves_dir.iterdir()
        if p.is_dir() and re.match(r"^w\d{3}$", p.name) and (p / "working.parquet").is_file()
    )
    return out


def load_campaign_working(root: Path) -> pd.DataFrame:
    parts: list[pd.DataFrame] = []
    for wave in list_wave_dirs(root):
        wp = waves_root_dir(root) / wave / "working.parquet"
        try:
            import pyarrow.parquet as pq

            names = set(pq.read_schema(wp).names)
            use = [c for c in CAMPAIGN_WORKING_SLIM_COLUMNS if c in names]
            df = pd.read_parquet(wp, columns=use) if use else pd.read_parquet(wp)
        except Exception:
            df = pd.read_parquet(wp)
        df = df.copy()
        df["_wave"] = wave
        parts.append(df)
    if not parts:
        return pd.DataFrame()
    return pd.concat(parts, ignore_index=True)


def _diag_yes(row) -> bool:
    return normalize_field(row.get("diagram_required")).lower() in {"yes", "y"}


def _diag_no(row) -> bool:
    return normalize_field(row.get("diagram_required")).lower() in {"no", "n"}


def _verd(row, col: str) -> str:
    return normalize_field(row.get(col)).lower()


def summarize_subject_block(df: pd.DataFrame) -> pd.DataFrame:
    """One row per wave + subject (+ stream bucket)."""
    if df.empty:
        return pd.DataFrame()

    rows: list[dict[str, Any]] = []
    df = df.copy()
    df["_stream_bucket"] = df.get("stream", pd.Series("", index=df.index)).map(stream_bucket)
    df["_subject"] = df.get("subject", pd.Series("Unknown", index=df.index)).fillna("Unknown").astype(str)

    group_cols = ["_wave", "_stream_bucket", "_subject"]
    for keys, group in df.groupby(group_cols, dropna=False):
        wave, sbucket, subject = keys
        yes = group[group.apply(_diag_yes, axis=1)]
        no = group[group.apply(_diag_no, axis=1)]
        pcm_yes = yes[yes.apply(is_pcm_row, axis=1)]
        eff = yes.apply(lambda r: normalize_field(effective_verdict(r)).lower(), axis=1)
        first = yes.apply(lambda r: _verd(r, "tech_judge_overall_verdict"), axis=1)
        after = yes.apply(lambda r: _verd(r, "tech_judge_overall_verdict_after_retry"), axis=1)

        first_pass = int((first == "pass").sum())
        first_fail = int((first == "fail").sum())
        final_pass = int((eff == "pass").sum())
        final_fail = int((eff == "fail").sum())
        retry_pass = int(((first == "fail") & (after == "pass")).sum())
        retry_fail = int(((first == "fail") & (after == "fail")).sum())
        judged = final_pass + final_fail
        reject_rate = round(100.0 * final_fail / judged, 2) if judged else None

        lmm_st = group.get("lmm_upload_status", pd.Series("", index=group.index)).astype(str)
        lmm_ok = int(lmm_st.isin(LMM_UPLOAD_OK).sum())
        lmm_fail = int(lmm_st.str.contains("fail", case=False, na=False).sum())
        lmm_pend = int((lmm_st.eq("") | lmm_st.eq("pending_upload")).sum())

        url_primary = 0
        url_in_solution = 0
        for _, r in group.iterrows():
            sf = normalize_field(r.get("solution_final"))
            if sf:
                urls = lmm_urls_in_solution_text(sf)
                url_in_solution += len(urls)
                url_primary += sum(1 for u in urls if "lmm-bucket-public" in u.lower())
        png_col = group.get("lmm_diagram_png_url", pd.Series("", index=group.index)).fillna("").astype(str)
        svg_col = group.get("lmm_diagram_svg_url", pd.Series("", index=group.index)).fillna("").astype(str)
        lmm_png_set = int(png_col.str.startswith("http").sum())
        lmm_svg_sidecar = int(svg_col.str.startswith("http").sum())

        blockers = len(frame_pipeline_failures(group))
        pending = int(yes.apply(lambda r: pipeline_status(r) == "pending", axis=1).sum())

        rows.append(
            {
                "wave": wave,
                "stream_bucket": sbucket,
                "subject": subject,
                "questions_total": len(group),
                "classifier_yes": len(yes),
                "classifier_no": len(no),
                "diagram_yes_pcm": len(pcm_yes),
                "judge_1st_pass": first_pass,
                "judge_1st_fail": first_fail,
                "retry_then_pass": retry_pass,
                "retry_then_fail": retry_fail,
                "final_pass": final_pass,
                "final_fail": final_fail,
                "final_reject_pct": reject_rate,
                "pipeline_pending": pending,
                "pipeline_blockers": blockers,
                "lmm_ok": lmm_ok,
                "lmm_failed": lmm_fail,
                "lmm_pending": lmm_pend,
                "lmm_png_urls": lmm_png_set,
                "lmm_svg_sidecar_urls": lmm_svg_sidecar,
                "urls_in_solution": url_in_solution,
                "urls_public_in_solution": url_primary,
            }
        )
    return pd.DataFrame(rows)


def summarize_stream_totals(df: pd.DataFrame) -> pd.DataFrame:
    if df.empty:
        return pd.DataFrame()
    df = df.copy()
    df["_stream_bucket"] = df.get("stream", pd.Series("", index=df.index)).map(stream_bucket)
    rows = []
    for bucket, group in df.groupby("_stream_bucket", dropna=False):
        yes = int(group.apply(_diag_yes, axis=1).sum())
        no = int(group.apply(_diag_no, axis=1).sum())
        rows.append(
            {
                "stream_bucket": bucket,
                "questions_total": len(group),
                "classifier_yes": yes,
                "classifier_no": no,
                "classifier_yes_pct": round(100.0 * yes / len(group), 2) if len(group) else 0,
            }
        )
    return pd.DataFrame(rows).sort_values("questions_total", ascending=False)


def summarize_wave_totals(subject_df: pd.DataFrame) -> pd.DataFrame:
    if subject_df.empty:
        return pd.DataFrame()
    agg = {
        "questions_total": "sum",
        "classifier_yes": "sum",
        "classifier_no": "sum",
        "judge_1st_pass": "sum",
        "judge_1st_fail": "sum",
        "retry_then_pass": "sum",
        "retry_then_fail": "sum",
        "final_pass": "sum",
        "final_fail": "sum",
        "pipeline_pending": "sum",
        "pipeline_blockers": "sum",
        "lmm_ok": "sum",
        "lmm_failed": "sum",
        "lmm_pending": "sum",
        "lmm_png_urls": "sum",
        "lmm_svg_sidecar_urls": "sum",
        "urls_in_solution": "sum",
        "urls_public_in_solution": "sum",
    }
    out = subject_df.groupby("wave", as_index=False).agg(agg)
    out["final_reject_pct"] = [
        round(100.0 * ff / (fp + ff), 2) if (fp + ff) else None
        for fp, ff in zip(out["final_pass"], out["final_fail"])
    ]
    if "stream_bucket" in subject_df.columns:
        sb = subject_df.groupby("wave")["stream_bucket"].agg(lambda s: s.mode().iloc[0] if len(s) else "")
        out = out.merge(sb.rename("stream_bucket"), on="wave", how="left")
    return out.sort_values("wave")


def campaign_summary_csv_path(root: Path) -> Path | None:
    """``STREAM_*_campaign_summary.csv`` under the active product waves dir."""
    wroot = waves_root_dir(root)
    matches = sorted(wroot.glob("STREAM_*_campaign_summary.csv"))
    if not matches:
        return None
    if len(matches) == 1:
        return matches[0]
    # Prefer pre_medical / explicit stream file when multiple exist (shared dev trees).
    for name in ("STREAM_PRE_MEDICAL_campaign_summary.csv", "STREAM_JEE_MAINS_campaign_summary.csv"):
        p = wroot / name
        if p.is_file():
            return p
    return matches[0]


def load_clickhouse_mapping_summary(root: Path) -> pd.DataFrame:
    """Optional CH servable primary / secondary / not-in-mapping from campaign CSV."""
    path = campaign_summary_csv_path(root)
    if path is None or not path.is_file():
        return pd.DataFrame()
    raw = pd.read_csv(path)
    if "section" not in raw.columns:
        return pd.DataFrame()
    ch = raw[raw["section"].astype(str).eq("clickhouse_servable")].copy()
    return ch[["metric", "count", "pct_of_stream_total", "notes"]]


def load_ingest_identity_summary(root: Path) -> pd.DataFrame:
    path = campaign_summary_csv_path(root)
    if path is None or not path.is_file():
        return pd.DataFrame()
    raw = pd.read_csv(path)
    keep = raw[raw["section"].astype(str).isin({"campaign_ingest", "campaign_skip"})]
    return keep[["section", "metric", "count", "pct_of_stream_total", "notes"]]


def duplicate_lmm_png_urls(df: pd.DataFrame) -> pd.DataFrame:
    """Rows sharing the same lmm_diagram_png_url (possible duplicate publish)."""
    if df.empty or "lmm_diagram_png_url" not in df.columns:
        return pd.DataFrame()
    col = df["lmm_diagram_png_url"].fillna("").astype(str)
    sub = df[col.str.startswith("http")].copy()
    if sub.empty:
        return pd.DataFrame()
    sub["_url"] = col
    sub["_key"] = sub.apply(
        lambda r: normalize_field(r.get("gds_id"))
        or f"{question_id_of(r)}__{version_id_of(r)}",
        axis=1,
    )
    counts = sub["_url"].value_counts()
    dup_urls = counts[counts > 1].index.tolist()
    if not dup_urls:
        return pd.DataFrame(columns=["lmm_diagram_png_url", "n_rows", "sample_keys"])
    rows = []
    for url in dup_urls[:50]:
        hit = sub[sub["_url"] == url]
        rows.append(
            {
                "lmm_diagram_png_url": url,
                "n_rows": len(hit),
                "sample_keys": ", ".join(hit["_key"].head(5).tolist()),
            }
        )
    return pd.DataFrame(rows)


def summarize_pipeline_pending_by_subject(df: pd.DataFrame) -> pd.DataFrame:
    """Diagram Yes rows with pipeline_status == pending, grouped by stream bucket and subject."""
    if df.empty:
        return pd.DataFrame(
            columns=["stream_bucket", "subject", "pipeline_pending", "pcm_rows", "biology_rows"]
        )
    yes = df[df.apply(_diag_yes, axis=1)]
    pend = yes[yes.apply(lambda r: pipeline_status(r) == "pending", axis=1)]
    if pend.empty:
        return pd.DataFrame(
            columns=["stream_bucket", "subject", "pipeline_pending", "pcm_rows", "biology_rows"]
        )
    pend = pend.copy()
    pend["_stream_bucket"] = pend.get("stream", pd.Series("", index=pend.index)).map(stream_bucket)
    pend["_subject"] = pend.get("subject", pd.Series("Unknown", index=pend.index)).fillna("Unknown").astype(str)
    rows: list[dict[str, Any]] = []
    for (sbucket, subject), group in pend.groupby(["_stream_bucket", "_subject"], dropna=False):
        rows.append(
            {
                "stream_bucket": sbucket,
                "subject": subject,
                "pipeline_pending": len(group),
                "pcm_rows": int(group.apply(is_pcm_row, axis=1).sum()),
                "biology_rows": int(group.apply(is_biology_row, axis=1).sum()),
            }
        )
    out = pd.DataFrame(rows)
    return out.sort_values(["pipeline_pending", "subject"], ascending=[False, True]).reset_index(drop=True)


BLOCKER_TABLE_COLUMNS = (
    "wave",
    "gds_id",
    "subject",
    "stream",
    "pipeline_failure_reason",
    "blocker_message",
    "pipeline_status",
    "pcm_materialize_error",
)


def _wave_by_gds_id(df: pd.DataFrame) -> dict[str, str]:
    out: dict[str, str] = {}
    if "_wave" not in df.columns:
        return out
    for idx, row in df.iterrows():
        gid = normalize_field(row.get("gds_id")) or batch_line_id(row, idx)
        if gid:
            out[gid] = normalize_field(row.get("_wave"))
    return out


def _blocker_message(reason: str) -> str:
    try:
        return pipeline_blocker_message(reason)
    except Exception:
        key = normalize_field(reason)
        return PIPELINE_BLOCKER_MESSAGES.get(key, key.replace("_", " ").capitalize() if key else "")


def summarize_pipeline_blockers(df: pd.DataFrame) -> pd.DataFrame:
    """Campaign-wide pre-finalize blockers (same rows as non_working_failure.parquet export)."""
    empty = pd.DataFrame(columns=list(BLOCKER_TABLE_COLUMNS))
    if df.empty:
        return empty
    part = frame_pipeline_failures(df)
    if part.empty:
        return empty
    wmap = _wave_by_gds_id(df)
    rows: list[dict[str, Any]] = []
    for _, r in part.iterrows():
        reason = normalize_field(r.get("pipeline_failure_reason"))
        gid = normalize_field(r.get("gds_id"))
        rows.append(
            {
                "wave": wmap.get(gid, ""),
                "gds_id": gid,
                "subject": normalize_field(r.get("subject")),
                "stream": normalize_field(r.get("stream")),
                "pipeline_failure_reason": reason,
                "blocker_message": _blocker_message(reason),
                "pipeline_status": normalize_field(r.get("pipeline_status")),
                "pcm_materialize_error": normalize_field(r.get("pcm_materialize_error")),
            }
        )
    return pd.DataFrame(rows, columns=list(BLOCKER_TABLE_COLUMNS))


def work_remaining_summary(df: pd.DataFrame) -> dict[str, int]:
    if df.empty:
        return {}
    yes = df[df.apply(_diag_yes, axis=1)]
    pending_mask = yes.apply(lambda r: pipeline_status(r) == "pending", axis=1)
    blocker_on_yes = yes.apply(lambda r: pipeline_failure_reason(r) is not None, axis=1)
    return {
        "diagram_yes_total": len(yes),
        "pipeline_pending": int(pending_mask.sum()),
        "pipeline_pending_excl_blockers": int((pending_mask & ~blocker_on_yes).sum()),
        "pipeline_blockers": len(frame_pipeline_failures(df)),
        "final_not_judged": int(
            yes.apply(
                lambda r: effective_verdict(r).lower() not in {"pass", "fail"}
                and not str(effective_verdict(r)).lower().startswith("error"),
                axis=1,
            ).sum()
        ),
        "lmm_not_started": int(
            df.get("lmm_upload_status", pd.Series("", index=df.index)).astype(str).eq("").sum()
            if "lmm_upload_status" in df.columns
            else len(df)
        ),
        "finalize_missing": int((~df.get("solution_final", pd.Series("", index=df.index)).astype(str).str.len().gt(20)).sum())
        if "solution_final" in df.columns
        else len(df),
    }
