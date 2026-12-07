"""Coverage: completed identities, filter rejects, eligibility, ingest plan."""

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
from pathlib import Path
from typing import Any

import pandas as pd

from gds_schema import normalize_field
from identity_exports import COMPLETED_BASENAME, FILTER_REJECTED_BASENAME
from sanity_checks_in_each_WAVE.findings import SanityFinding
from sanity_checks_in_each_WAVE.working_join import eligible_for_eng_final_mask, identity_columns, merge_eng_with_working


def _load_identity_csv(wdir: Path, basename: str) -> pd.DataFrame:
    path = wdir / f"{basename}.csv"
    if not path.is_file():
        return pd.DataFrame()
    return pd.read_csv(path, low_memory=False)


def _key_set(df: pd.DataFrame) -> set[tuple[str, str]]:
    if df.empty:
        return set()
    d = identity_columns(df)
    return {(r["_q"], r["_v"]) for _, r in d.iterrows() if r["_q"]}


def check_completed_identities_vs_eng(eng: pd.DataFrame, wdir: Path, *, max_samples: int = 5) -> list[SanityFinding]:
    findings: list[SanityFinding] = []
    comp = _load_identity_csv(wdir, COMPLETED_BASENAME)
    if comp.empty:
        findings.append(
            SanityFinding(
                "missing_completed_identities",
                "warn",
                f"No {COMPLETED_BASENAME}.csv (run LMM publish first)",
            )
        )
        return findings

    eng_keys = _key_set(eng)
    comp_keys = _key_set(comp)
    missing = comp_keys - eng_keys
    extra = eng_keys - comp_keys
    if missing:
        findings.append(
            SanityFinding(
                "completed_identities_missing_from_eng_final",
                "error",
                "completed_identities lists rows not present in Eng_final",
                count=len(missing),
                sample=[{"question_id": q, "version_id": v} for q, v in list(missing)[:max_samples]],
            )
        )
    if extra:
        findings.append(
            SanityFinding(
                "eng_final_missing_from_completed_identities",
                "warn",
                "Eng_final rows not listed in completed_identities.csv",
                count=len(extra),
                sample=[{"question_id": q, "version_id": v} for q, v in list(extra)[:max_samples]],
            )
        )
    if not missing and not extra and eng_keys:
        findings.append(
            SanityFinding(
                "completed_identities_eng_final_match",
                "info",
                f"Eng_final and completed_identities match ({len(eng_keys)} identities)",
                count=len(eng_keys),
            )
        )
    return findings


def check_filter_rejected_not_in_eng(eng: pd.DataFrame, wdir: Path, *, max_samples: int = 5) -> list[SanityFinding]:
    rejected = _load_identity_csv(wdir, FILTER_REJECTED_BASENAME)
    if rejected.empty:
        return []
    eng_keys = _key_set(eng)
    rej_keys = _key_set(rejected)
    hit = eng_keys & rej_keys
    if not hit:
        return []
    return [
        SanityFinding(
            "filter_rejected_in_eng_final",
            "error",
            "Eng_final contains identities that were filter-rejected at ingest",
            count=len(hit),
            sample=[{"question_id": q, "version_id": v} for q, v in list(hit)[:max_samples]],
        )
    ]


def check_eng_final_eligibility(eng: pd.DataFrame, working: pd.DataFrame, *, max_samples: int = 5) -> list[SanityFinding]:
    findings: list[SanityFinding] = []
    if eng.empty or working.empty:
        return findings

    merged = merge_eng_with_working(eng, working)
    if merged.empty:
        return findings

    eligible = eligible_for_eng_final_mask(working)
    eligible_keys = _key_set(working.loc[eligible])
    eng_keys = _key_set(eng)

    not_eligible = eng_keys - eligible_keys
    if not_eligible:
        samples: list[dict[str, Any]] = []
        for q, v in list(not_eligible)[:max_samples]:
            row = merged[(merged["_q"] == q) & (merged["_v"] == v)]
            ps = ""
            if not row.empty and "pipeline_status" in row.columns:
                ps = str(row.iloc[0].get("pipeline_status", ""))
            samples.append({"question_id": q, "version_id": v, "pipeline_status": ps})
        findings.append(
            SanityFinding(
                "eng_final_ineligible_row",
                "error",
                "Eng_final row is not verified + diagram-yes + judge Pass + LMM ok in working.parquet",
                count=len(not_eligible),
                sample=samples,
            )
        )

    missing_eligible = eligible_keys - eng_keys
    if missing_eligible:
        findings.append(
            SanityFinding(
                "eligible_row_missing_from_eng_final",
                "error",
                "Working row eligible for export missing from Eng_final",
                count=len(missing_eligible),
                sample=[
                    {"question_id": q, "version_id": v} for q, v in list(missing_eligible)[:max_samples]
                ],
            )
        )
    return findings


def check_ingest_plan_row_count(wave_id: str, eng_rows: int, root: Path) -> list[SanityFinding]:
    from wave_campaign import waves_root_dir

    plan_path = waves_root_dir(root) / "ingest_plan.json"
    if not plan_path.is_file():
        return []
    try:
        plan = json.loads(plan_path.read_text(encoding="utf-8"))
    except json.JSONDecodeError:
        return [
            SanityFinding("ingest_plan_invalid_json", "warn", f"Could not parse {plan_path}")
        ]
    waves = plan.get("waves") or {}
    entry = waves.get(wave_id) if isinstance(waves, dict) else None
    if not entry:
        return []
    expected = int(entry.get("expected_rows") or 0)
    if expected <= 0:
        return []
    if eng_rows > expected:
        return [
            SanityFinding(
                "eng_final_exceeds_ingest_plan",
                "warn",
                f"Eng_final rows ({eng_rows}) > ingest_plan expected_rows ({expected}) for {wave_id}",
                count=1,
            )
        ]
    if eng_rows < expected * 0.95:
        return [
            SanityFinding(
                "eng_final_below_ingest_plan",
                "warn",
                f"Eng_final rows ({eng_rows}) well below ingest_plan expected_rows ({expected})",
                count=1,
            )
        ]
    return []
