"""Wave-level stats attached to sanity report (info, not fail)."""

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
from sanity_checks_in_each_WAVE.working_join import eligible_for_eng_final_mask
from solution_png_export import DIAGRAM_PLACEHOLDER_RE
from wave_delivery_export import lmm_urls_in_solution_text


def compute_wave_stats(
    eng: pd.DataFrame,
    working: pd.DataFrame,
    *,
    previous_eng_row_count: int | None = None,
) -> dict[str, Any]:
    stats: dict[str, Any] = {"eng_final_rows": len(eng), "working_rows": len(working)}
    if not eng.empty:
        texts = eng["llm_solution_text_with_images"].fillna("").astype(str)
        stats["eng_rows_with_zero_lmm_urls"] = int(
            sum(1 for t in texts if not lmm_urls_in_solution_text(t))
        )
        stats["eng_rows_with_diagram_placeholder"] = int(
            sum(1 for t in texts if DIAGRAM_PLACEHOLDER_RE.search(t))
        )
        stats["eng_rows_with_two_plus_placeholders_in_placement_join"] = 0

    if not working.empty:
        eligible = eligible_for_eng_final_mask(working)
        stats["working_eligible_for_eng_final"] = int(eligible.sum())
        diag = working[working.apply(lambda r: is_diagram_yes(r.get("diagram_required")), axis=1)]
        if "solution_with_image" in diag.columns:
            two_ph = diag["solution_with_image"].fillna("").astype(str).map(
                lambda t: len(DIAGRAM_PLACEHOLDER_RE.findall(t)) >= 2
            )
            stats["working_two_plus_placement_placeholders"] = int(two_ph.sum())

        lmm_st = working.get("lmm_upload_status", pd.Series("", index=working.index)).astype(str)
        stats["working_uploaded_png_only"] = int(lmm_st.eq("uploaded_png_only").sum())

    if previous_eng_row_count is not None and previous_eng_row_count > 0:
        stats["previous_eng_final_rows"] = previous_eng_row_count
        stats["eng_row_count_delta"] = len(eng) - previous_eng_row_count

    return stats


def findings_from_stats(stats: dict[str, Any]) -> list[SanityFinding]:
    findings: list[SanityFinding] = []
    if not stats:
        return findings
    findings.append(
        SanityFinding(
            "wave_stats_summary",
            "info",
            "Wave delivery statistics (see report.stats)",
            count=0,
            sample=[stats],
        )
    )
    delta = stats.get("eng_row_count_delta")
    if delta is not None and delta < -100:
        findings.append(
            SanityFinding(
                "eng_final_row_count_drop",
                "warn",
                f"Eng_final row count dropped by {abs(delta)} vs previous export in wave folder",
                count=1,
            )
        )
    return findings


def previous_eng_final_row_count(wdir) -> int | None:
    from pathlib import Path

    wdir = Path(wdir)
    files = sorted(wdir.glob("Eng_final_image_*.csv"), key=lambda p: p.stat().st_mtime, reverse=True)
    if len(files) < 2:
        return None
    prev = files[1]
    try:
        import pandas as pd

        return len(pd.read_csv(prev, usecols=["question_id"], low_memory=False))
    except Exception:
        return None
