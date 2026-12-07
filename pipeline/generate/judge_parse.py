"""Judge JSON parse, salvage, and pipeline_status — no Vertex/OpenAI imports."""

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
import re
from typing import Any

import pandas as pd

from gds_schema import is_diagram_yes, normalize_field
from solution_placement import is_biology_row, is_pcm_row

_JUDGE_VERDICT_RE = re.compile(
    r"\"?over\s*all\s*_?\s*verdict\"?\s*[:=]\s*[\"']?(Pass|Fail)[\"']?",
    re.IGNORECASE,
)


def _ensure_object_cols(df: pd.DataFrame, *cols: str) -> None:
    for col in cols:
        if col not in df.columns:
            df[col] = ""
        else:
            df[col] = df[col].fillna("").astype(object)


def canonicalize_judge_verdict(value: str) -> str:
    text = str(value or "").strip().strip("'\"")
    low = text.lower()
    if low == "pass":
        return "Pass"
    if low == "fail":
        return "Fail"
    return text


def extract_judge_verdict_regex(text: str) -> str:
    match = _JUDGE_VERDICT_RE.search(text or "")
    if not match:
        return ""
    return canonicalize_judge_verdict(match.group(1))


def _judge_payload_from_obj(obj: Any) -> dict:
    if isinstance(obj, list) and obj:
        obj = obj[0]
    if not isinstance(obj, dict):
        return {}
    payload = dict(obj)
    if "overall_verdict" in payload:
        payload["overall_verdict"] = canonicalize_judge_verdict(str(payload.get("overall_verdict") or ""))
    return payload


def parse_judge_response(text: str) -> dict:
    """Parse judge JSON; recover Pass/Fail from sloppy LLM text when json.loads fails."""
    if not text:
        return {}
    cleaned = text.strip()
    if cleaned.startswith("```"):
        cleaned = re.sub(r"^```(?:json)?\s*", "", cleaned, flags=re.IGNORECASE)
        cleaned = re.sub(r"\s*```$", "", cleaned)
    payload: dict = {}
    try:
        parsed, _ = json.JSONDecoder().raw_decode(cleaned)
        payload = _judge_payload_from_obj(parsed)
    except json.JSONDecodeError:
        payload = {}
    verd = str(payload.get("overall_verdict") or "")
    if verd.lower() in {"pass", "fail"}:
        return payload
    regex_v = extract_judge_verdict_regex(cleaned)
    if regex_v.lower() in {"pass", "fail"}:
        out = dict(payload)
        out["overall_verdict"] = regex_v
        out.setdefault("raw", cleaned[:2000])
        out["parse_repair"] = "regex_overall_verdict"
        return out
    if payload:
        if not verd:
            payload["overall_verdict"] = "ERROR"
            payload.setdefault("raw", cleaned[:2000])
        return payload
    return {"overall_verdict": "ERROR", "raw": cleaned[:2000]}


def _salvage_blob(stored_json: str) -> str:
    blob = normalize_field(stored_json)
    if not blob:
        return ""
    try:
        obj = json.loads(blob)
    except json.JSONDecodeError:
        return blob
    if isinstance(obj, dict) and obj.get("raw"):
        return str(obj.get("raw"))
    return blob


def salvage_judge_dataframe(df: pd.DataFrame) -> tuple[pd.DataFrame, dict[str, int]]:
    """Re-parse stored judge JSON/raw without a new Batch job. Recovers Pass/Fail from ERROR."""
    _ensure_object_cols(
        df,
        "tech_judge_json",
        "tech_judge_overall_verdict",
        "tech_judge_json_after_retry",
        "tech_judge_overall_verdict_after_retry",
    )
    summary = {"inspected": 0, "repaired": 0, "still_error": 0, "skipped_ok": 0}
    pairs = (
        ("tech_judge_json", "tech_judge_overall_verdict"),
        ("tech_judge_json_after_retry", "tech_judge_overall_verdict_after_retry"),
    )
    for idx, row in df.iterrows():
        for json_col, verd_col in pairs:
            old = canonicalize_judge_verdict(normalize_field(row.get(verd_col)))
            if old.lower() in {"pass", "fail"}:
                summary["skipped_ok"] += 1
                continue
            blob = _salvage_blob(normalize_field(row.get(json_col)))
            if not blob and not old:
                continue
            summary["inspected"] += 1
            parsed = parse_judge_response(blob) if blob else {}
            new_v = canonicalize_judge_verdict(str(parsed.get("overall_verdict") or ""))
            if new_v.lower() in {"pass", "fail"}:
                df.at[idx, verd_col] = new_v
                df.at[idx, json_col] = json.dumps(parsed, ensure_ascii=False)
                summary["repaired"] += 1
            else:
                summary["still_error"] += 1
    return df, summary


def effective_verdict(row) -> str:
    after = normalize_field(row.get("tech_judge_overall_verdict_after_retry"))
    first = normalize_field(row.get("tech_judge_overall_verdict"))
    return after or first


def pipeline_status(row) -> str:
    if not is_diagram_yes(row.get("diagram_required")):
        flag = normalize_field(row.get("diagram_required")).lower()
        if flag in {"no", "n"}:
            return "no_diagram"
        if flag == "error":
            return "classifier_error"
        return "pending"
    verdict = effective_verdict(row).lower()
    after = normalize_field(row.get("tech_judge_overall_verdict_after_retry"))
    if verdict == "pass":
        return "verified_after_retry" if after else "verified"
    if verdict == "fail":
        return "failed"
    # Judge Batch usually succeeded; our parser could not recover Pass/Fail from the model text.
    if verdict.startswith("error"):
        return "judge_parse_error"
    svg = normalize_field(row.get("svg_code"))
    if "ERROR:" in svg or (is_pcm_row(row) and svg.upper().startswith("ERROR")):
        return "generation_error"
    gpt = (
        normalize_field(row.get("gpt_image_path"))
        or normalize_field(row.get("gpt_image_gcs_uri"))
        or normalize_field(row.get("gpt_image_path_retry"))
        or normalize_field(row.get("gpt_image_gcs_uri_retry"))
    )
    if is_pcm_row(row) and not svg:
        return "generation_error"
    if is_biology_row(row) and not gpt:
        # Overlap finalize runs before Bio collect: missing PNG is still in-flight → pending.
        # Only stamp generation_error when Bio Batch marked the row as failed.
        bio_st = normalize_field(row.get("bio_image_batch_status")).lower()
        if bio_st in {"error", "failed"} or bio_st.startswith("error"):
            return "generation_error"
        return "pending"
    return "pending"
