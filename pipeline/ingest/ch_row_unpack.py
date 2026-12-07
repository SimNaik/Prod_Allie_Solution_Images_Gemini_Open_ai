"""Unpack bot_agent_qb_question_solutions JSON columns into GDS-style pipeline fields."""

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

import json
from typing import Any, Iterator

import pandas as pd

from gds_schema import normalize_field
from subject_map import canonicalize_subject


def parse_json_blob(value: Any) -> dict | list | None:
    if value is None or (isinstance(value, float) and pd.isna(value)):
        return None
    if isinstance(value, (dict, list)):
        return value
    text = str(value).strip()
    if not text or text.lower() in {"nan", "none"}:
        return None
    try:
        return json.loads(text)
    except json.JSONDecodeError:
        return None


def _iter_results(meta: dict | list | None) -> Iterator[dict]:
    if not isinstance(meta, dict):
        return
    results = meta.get("results")
    if not isinstance(results, list):
        return
    for item in results:
        if isinstance(item, dict):
            yield item


def _op_token(item: dict) -> str:
    raw = item.get("operation_type")
    if raw is None:
        return ""
    return str(raw).strip().upper()


def _is_ocr_op(item: dict) -> bool:
    op = _op_token(item)
    return op in {"OCR_OPERATION", "7"}


def _nested_subject(block: Any) -> str:
    if not isinstance(block, dict):
        return ""
    return normalize_field(block.get("subject_name"))


def ocr_from_meta(meta: Any) -> str:
    parsed = parse_json_blob(meta)
    if not isinstance(parsed, dict):
        return ""
    for item in _iter_results(parsed):
        if not _is_ocr_op(item):
            continue
        ocr = item.get("ocr_response") or {}
        if not isinstance(ocr, dict):
            continue
        text = normalize_field(ocr.get("text"))
        if text:
            return text
        lines = ocr.get("lines") or []
        if isinstance(lines, list):
            joined = "\n".join(normalize_field(x) for x in lines if normalize_field(x))
            if joined:
                return joined
    for item in _iter_results(parsed):
        acad = item.get("classification_response") or {}
        if isinstance(acad, dict):
            text = normalize_field(acad.get("ocr_text"))
            if text:
                return text
    return ""


def subject_from_meta(meta: Any) -> str:
    """stc_response.subject_name wins when both are set; else classification_response.subject_name.

    Does not use classification_response.language.
    """
    parsed = parse_json_blob(meta)
    if not isinstance(parsed, dict):
        return ""
    stc_name = ""
    classification_name = ""
    for item in _iter_results(parsed):
        if not stc_name:
            stc_name = _nested_subject(item.get("stc_response"))
        if not classification_name:
            classification_name = _nested_subject(item.get("classification_response"))
        if stc_name:
            return stc_name
    return stc_name or classification_name


def solution_from_bot(bot: Any) -> str:
    parsed = parse_json_blob(bot)
    if not isinstance(parsed, dict):
        return ""
    if parsed.get("success") is False:
        return ""
    if normalize_field(parsed.get("error_message")):
        return ""
    sol = parsed.get("solution")
    if isinstance(sol, dict):
        return normalize_field(sol.get("text"))
    return ""


def enrich_bot_agent_dataframe(df: pd.DataFrame) -> pd.DataFrame:
    """Add GDS CSV columns from meta_process_response / bot_get_solution_response."""
    out = df.copy()
    meta_col = "meta_process_response" if "meta_process_response" in out.columns else None
    bot_col = "bot_get_solution_response" if "bot_get_solution_response" in out.columns else None

    if meta_col:
        ocr = out[meta_col].map(ocr_from_meta)
        subj_raw = out[meta_col].map(subject_from_meta)
        out["subject_raw"] = subj_raw
        out["subject"] = subj_raw.map(canonicalize_subject)
        if "current_input_image_ocr" not in out.columns or out["current_input_image_ocr"].astype(str).str.strip().eq("").all():
            out["current_input_image_ocr"] = ocr
            out["mathpix_qb_image_ocr"] = ocr
        if "current_input_text" not in out.columns or out["current_input_text"].astype(str).str.strip().eq("").all():
            out["current_input_text"] = ocr

    if bot_col:
        sol = out[bot_col].map(solution_from_bot)
        if "bot_response_solution" not in out.columns or out["bot_response_solution"].astype(str).str.strip().eq("").all():
            out["bot_response_solution"] = sol
            out["qb_solution"] = sol
            out["sv_final_solution"] = sol

    return out
