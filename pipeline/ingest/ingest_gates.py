"""Ingest gate classification (shared by wave_runner ingest and audit scripts)."""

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

import os
from typing import Any

import pandas as pd

from ch_row_unpack import solution_from_bot
from duplicate_mapping import is_secondary_mapping_id, mapping_identity_key, primary_key_for_secondary
from gds_schema import batch_line_id, normalize_field
from subject_map import served_subjects

# Align with dead_letter.csv error_class in wave_runner ingest.
ERROR_MISSING_IDENTITY = "missing_identity"
ERROR_SECONDARY_MAPPING = "secondary_duplicate_mapping"
ERROR_EMPTY_SOLUTION = "unpack_empty_solution"
ERROR_IGNORED_SUBJECT = "ignored_subject"
ERROR_BOT_SOLUTION_HAS_LMM_URL = "bot_solution_has_lmm_url"

REJECTION_COLUMNS = (
    "question_id",
    "version_id",
    "stream",
    "vtag_id",
    "subject",
    "subject_raw",
    "error_class",
    "error",
    "batch_line_id",
    "wave_id",
    "dropped_at",
)


def bot_column_has_payload(row) -> bool:
    raw = row.get("bot_get_solution_response") if hasattr(row, "get") else None
    if raw is None or (isinstance(raw, float) and pd.isna(raw)):
        return False
    return bool(str(raw).strip())


def unpacked_solution(row) -> str:
    sol = normalize_field(row.get("bot_response_solution"))
    if sol:
        return sol
    if bot_column_has_payload(row):
        return solution_from_bot(row.get("bot_get_solution_response"))
    return ""


def identity_key_from_row(row) -> str:
    qid = normalize_field(row.get("question_id")) or normalize_field(row.get("id"))
    vid = normalize_field(row.get("version_id"))
    if not qid or not vid:
        return ""
    return mapping_identity_key(qid, vid)


def source_identity_keys_from_frame(df: pd.DataFrame) -> frozenset[str]:
    """All ``question_id::version_id`` keys present in an ingest input frame (pre-gates)."""
    keys: set[str] = set()
    if df is None or df.empty:
        return frozenset()
    for _, row in df.iterrows():
        key = identity_key_from_row(row)
        if key:
            keys.add(key)
    return frozenset(keys)


def ingest_reject_bot_lmm_urls() -> bool:
    """When true, rows whose bot solution already embeds LMM CDN URLs are rejected at ingest."""
    raw = os.getenv("INGEST_REJECT_BOT_LMM_URL", "").strip().lower()
    return raw in ("1", "true", "yes", "on")


def ingest_verify_fail_on_bot_lmm_urls() -> bool:
    """verify-ingest fails when any kept row has LMM URLs in bot_response_solution (default on)."""
    raw = os.getenv("INGEST_VERIFY_FAIL_ON_BOT_LMM_URL", "1").strip().lower()
    return raw not in ("0", "false", "no", "off")


def bot_solution_lmm_urls(row) -> list[str]:
    """Public LMM CDN URLs embedded in unpacked bot solution prose (markdown or bare)."""
    from wave_delivery_export import lmm_urls_in_solution_text

    text = unpacked_solution(row)
    if not text:
        return []
    return lmm_urls_in_solution_text(text)


def audit_bot_solution_lmm_urls_frame(df: pd.DataFrame) -> pd.DataFrame:
    """One row per identity where bot_response_solution already contains LMM image URL(s)."""
    if df is None or df.empty:
        return pd.DataFrame(
            columns=[
                "question_id",
                "version_id",
                "batch_line_id",
                "lmm_url_count",
                "first_lmm_url",
            ]
        )
    rows: list[dict[str, Any]] = []
    for idx, row in df.iterrows():
        urls = bot_solution_lmm_urls(row)
        if not urls:
            continue
        qid = normalize_field(row.get("question_id")) or normalize_field(row.get("id"))
        vid = normalize_field(row.get("version_id"))
        rows.append(
            {
                "question_id": qid,
                "version_id": vid,
                "batch_line_id": batch_line_id(row, idx),
                "lmm_url_count": len(urls),
                "first_lmm_url": urls[0],
            }
        )
    return pd.DataFrame(rows)


def secondary_skip_requires_paired_primary_in_source() -> bool:
    """When true (default), skip a secondary at ingest only if its primary is also in the source."""
    raw = os.getenv("INGEST_SECONDARY_SKIP_REQUIRE_PAIRED_PRIMARY", "1").strip().lower()
    return raw not in ("0", "false", "no", "off")


def should_skip_secondary_at_ingest(
    question_id: str,
    version_id: str,
    *,
    source_identity_keys: frozenset[str] | None,
) -> bool:
    """True when this secondary should be diverted to secondary_mapping_skipped.csv."""
    if not is_secondary_mapping_id(question_id, version_id):
        return False
    if not secondary_skip_requires_paired_primary_in_source():
        return True
    if source_identity_keys is None:
        return False
    primary = primary_key_for_secondary(question_id, version_id)
    if not primary:
        return False
    return primary in source_identity_keys


def classify_ingest_rejection(
    row,
    idx: int,
    *,
    source_identity_keys: frozenset[str] | None = None,
    allow_secondary_mapping_rows: bool = False,
) -> tuple[str | None, str]:
    """Return (error_class, error detail) or (None, '') if the row passes ingest gates."""
    qid = normalize_field(row.get("question_id")) or normalize_field(row.get("id"))
    vid = normalize_field(row.get("version_id"))
    if not qid or not vid:
        return ERROR_MISSING_IDENTITY, f"question_id={qid!r} version_id={vid!r}"
    if not allow_secondary_mapping_rows and should_skip_secondary_at_ingest(
        qid, vid, source_identity_keys=source_identity_keys
    ):
        identity = mapping_identity_key(qid, vid)
        primary = primary_key_for_secondary(qid, vid)
        return (
            ERROR_SECONDARY_MAPPING,
            f"secondary identity {identity}; canonical primary {primary} (both in ingest source)",
        )
    if not unpacked_solution(row):
        return ERROR_EMPTY_SOLUTION, "empty bot_response_solution"
    lmm_urls = bot_solution_lmm_urls(row)
    if lmm_urls and ingest_reject_bot_lmm_urls():
        return (
            ERROR_BOT_SOLUTION_HAS_LMM_URL,
            f"bot_response_solution has {len(lmm_urls)} lmm-bucket URL(s); "
            f"first={lmm_urls[0][:160]}",
        )
    subj = normalize_field(row.get("subject"))
    if subj not in served_subjects():
        return (
            ERROR_IGNORED_SUBJECT,
            f"subject_raw={normalize_field(row.get('subject_raw'))!r} subject={subj!r}",
        )
    return None, ""


def build_rejection_record(
    row,
    idx: int,
    *,
    error_class: str,
    error: str,
    wave_id: str = "",
    dropped_at: str = "",
) -> dict[str, Any]:
    qid = normalize_field(row.get("question_id")) or normalize_field(row.get("id"))
    vid = normalize_field(row.get("version_id"))
    return {
        "question_id": qid,
        "version_id": vid,
        "stream": normalize_field(row.get("stream")),
        "vtag_id": normalize_field(row.get("vtag_id")),
        "subject": normalize_field(row.get("subject")),
        "subject_raw": normalize_field(row.get("subject_raw")),
        "error_class": error_class,
        "error": error,
        "batch_line_id": batch_line_id(row, idx),
        "wave_id": wave_id,
        "dropped_at": dropped_at,
    }
