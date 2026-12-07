"""Placement prose drift, placeholder order, diagram-no rows, length outliers."""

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

from typing import Any

import pandas as pd

from gds_schema import is_diagram_yes, normalize_field
from sanity_checks_in_each_WAVE.findings import SanityFinding
from sanity_checks_in_each_WAVE.solution_compare import normalize_solution_prose
from sanity_checks_in_each_WAVE.working_join import merge_eng_with_working
from solution_placement import diagram_placeholder_indices
from solution_png_export import DIAGRAM_PLACEHOLDER_RE
from wave_delivery_export import lmm_urls_in_solution_text


def check_placement_vs_bot_prose_drift(
    working: pd.DataFrame, *, max_samples: int = 5
) -> list[SanityFinding]:
    if working.empty:
        return []
    drift: list[dict[str, str]] = []
    for idx, row in working.iterrows():
        if not is_diagram_yes(row.get("diagram_required")):
            continue
        bot = normalize_solution_prose(row.get("bot_response_solution"))
        placed = normalize_solution_prose(row.get("solution_with_image"))
        if not bot or not placed:
            continue
        if bot != placed:
            drift.append(
                {
                    "gds_id": normalize_field(row.get("gds_id")) or str(idx),
                    "question_id": normalize_field(row.get("question_id")),
                    "version_id": normalize_field(row.get("version_id")),
                }
            )
    if not drift:
        return []
    return [
        SanityFinding(
            "placement_changed_bot_prose",
            "warn",
            "solution_with_image normalized prose differs from bot_response_solution (placement may have edited text)",
            count=len(drift),
            sample=drift[:max_samples],
        )
    ]


def check_placeholder_order_and_duplicates(
    eng: pd.DataFrame, placement: pd.DataFrame, *, max_samples: int = 5
) -> list[SanityFinding]:
    findings: list[SanityFinding] = []
    if placement.empty:
        return findings

    pl = placement.copy()
    pl["_q"] = pl["question_id"].map(normalize_field)
    pl["_v"] = pl["version_id"].map(normalize_field)
    eng = eng.copy()
    eng["_q"] = eng["question_id"].map(normalize_field)
    eng["_v"] = eng["version_id"].map(normalize_field)
    merged = eng.merge(pl, on=["_q", "_v"], how="inner")

    dup_ph: list[dict[str, Any]] = []
    order_bad: list[dict[str, Any]] = []

    for _, row in merged.iterrows():
        placed = normalize_field(row.get("solution_with_image"))
        if not placed:
            continue
        indices = diagram_placeholder_indices(placed)
        if len(indices) != len(set(indices)):
            dup_ph.append({"question_id": row["_q"], "version_id": row["_v"], "indices": indices})
        if indices and indices != sorted(indices):
            order_bad.append({"question_id": row["_q"], "version_id": row["_v"], "indices": indices})

        delivered = normalize_field(row.get("llm_solution_text_with_images"))
        urls = lmm_urls_in_solution_text(delivered)
        if indices and urls and len(indices) == len(urls):
            # URLs should appear in document order matching placeholder order
            positions_url = [delivered.find(u) for u in urls]
            if any(p < 0 for p in positions_url) or positions_url != sorted(positions_url):
                order_bad.append(
                    {
                        "question_id": row["_q"],
                        "version_id": row["_v"],
                        "reason": "lmm_urls_not_in_document_order",
                    }
                )

    if dup_ph:
        findings.append(
            SanityFinding(
                "duplicate_placeholder_index",
                "error",
                "solution_with_image has duplicate diagram placeholder index",
                count=len(dup_ph),
                sample=dup_ph[:max_samples],
            )
        )
    if order_bad:
        findings.append(
            SanityFinding(
                "diagram_or_url_order_issue",
                "warn",
                "Placeholder or LMM URL order looks non-monotonic in solution text",
                count=len(order_bad),
                sample=order_bad[:max_samples],
            )
        )
    return findings


def check_diagram_no_but_url_in_eng(eng: pd.DataFrame, working: pd.DataFrame, *, max_samples: int = 5) -> list[SanityFinding]:
    merged = merge_eng_with_working(eng, working)
    if merged.empty:
        return []
    bad: list[dict[str, str]] = []
    for _, row in merged.iterrows():
        if is_diagram_yes(row.get("diagram_required")):
            continue
        if lmm_urls_in_solution_text(normalize_field(row.get("llm_solution_text_with_images"))):
            bad.append({"question_id": row["_q"], "version_id": row["_v"]})
    if not bad:
        return []
    return [
        SanityFinding(
            "diagram_not_required_but_has_lmm_url",
            "error",
            "diagram_required is not Yes but Eng_final contains LMM image URL",
            count=len(bad),
            sample=bad[:max_samples],
        )
    ]


def check_solution_length_outliers(eng: pd.DataFrame, *, z_threshold: float = 4.0) -> list[SanityFinding]:
    if len(eng) < 50:
        return []
    lengths = eng["llm_solution_text_with_images"].fillna("").astype(str).str.len()
    med = float(lengths.median())
    mad = float((lengths - med).abs().median()) or 1.0
    outliers: list[dict[str, Any]] = []
    for idx, ln in lengths.items():
        if abs(ln - med) > z_threshold * mad * 1.4826:
            outliers.append(
                {
                    "question_id": normalize_field(eng.at[idx, "question_id"]),
                    "version_id": normalize_field(eng.at[idx, "version_id"]),
                    "length": int(ln),
                }
            )
    if not outliers:
        return []
    return [
        SanityFinding(
            "solution_length_outlier",
            "warn",
            f"Eng_final solution length outlier (median={med:.0f} chars)",
            count=len(outliers),
            sample=outliers[:5],
        )
    ]


def check_latex_heuristic(eng: pd.DataFrame, *, max_samples: int = 5) -> list[SanityFinding]:
    suspicious: list[dict[str, str]] = []
    for _, row in eng.iterrows():
        text = normalize_field(row.get("llm_solution_text_with_images"))
        if text.count("$") % 2 != 0:
            suspicious.append(
                {
                    "question_id": normalize_field(row.get("question_id")),
                    "version_id": normalize_field(row.get("version_id")),
                    "issue": "unbalanced_$",
                }
            )
        elif "\\begin{" in text and "\\end{" not in text:
            suspicious.append(
                {
                    "question_id": normalize_field(row.get("question_id")),
                    "version_id": normalize_field(row.get("version_id")),
                    "issue": "begin_without_end",
                }
            )
    if not suspicious:
        return []
    return [
        SanityFinding(
            "latex_markup_heuristic",
            "warn",
            "Possible broken LaTeX delimiters in delivery text",
            count=len(suspicious),
            sample=suspicious[:max_samples],
        )
    ]
