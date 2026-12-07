"""Sanity: secondary duplicate-mapping rows must match canonical primary delivery."""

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

from duplicate_mapping import MAPPING_ID_SEP
from gds_schema import normalize_field
from sanity_checks_in_each_WAVE.findings import SanityFinding
from secondary_duplicate_delivery import (
    REPORT_NAME,
    build_primary_index_for_keys,
    latest_eng_final_csvs_by_stream,
    load_secondary_skipped,
    lookup_primary_delivery,
    solution_fingerprint,
)


def _load_wave_eng_final(wdir: Path) -> pd.DataFrame:
    parts: list[pd.DataFrame] = []
    for path in latest_eng_final_csvs_by_stream(wdir).values():
        parts.append(pd.read_csv(path, low_memory=False))
    if not parts:
        return pd.DataFrame()
    return pd.concat(parts, ignore_index=True)


def check_secondary_duplicate_delivery(
    wdir: Path,
    waves_root: Path,
    *,
    primary_index: dict | None = None,
) -> list[SanityFinding]:
    """After ``eng-final-secondary-copy``, every skipped secondary should match its primary solution."""
    skipped = load_secondary_skipped(wdir)
    if skipped.empty:
        return [
            SanityFinding(
                code="secondary_duplicate_delivery_skipped",
                severity="info",
                message="No secondary_mapping_skipped.csv rows for this wave",
            )
        ]

    eng = _load_wave_eng_final(wdir)
    if eng.empty:
        return [
            SanityFinding(
                code="secondary_duplicate_delivery_no_eng_final",
                severity="error",
                message="Cannot verify secondary copy: no Eng_final exports",
                count=len(skipped),
            )
        ]

    from secondary_duplicate_delivery import PrimaryDeliveryRow, lookup_primary_delivery

    if primary_index is None:
        keys = skipped["primary_key"].map(normalize_field).tolist() if "primary_key" in skipped.columns else []
        primary_index = build_primary_index_for_keys(waves_root, keys)
    index = primary_index
    eng_keys = {
        (
            normalize_field(r.get("question_id")),
            normalize_field(r.get("version_id")),
        ): r
        for _, r in eng.iterrows()
    }

    missing_primary: list[dict] = []
    missing_row: list[dict] = []
    mismatch: list[dict] = []
    ok = 0

    for _, sec in skipped.iterrows():
        sec_q = normalize_field(sec.get("question_id"))
        sec_v = normalize_field(sec.get("version_id"))
        primary_key = normalize_field(sec.get("primary_key"))
        identity = normalize_field(sec.get("identity_key")) or f"{sec_q}{MAPPING_ID_SEP}{sec_v}"

        primary: PrimaryDeliveryRow | None = lookup_primary_delivery(primary_key, index)
        if primary is None:
            missing_primary.append({"identity": identity, "primary_key": primary_key})
            continue

        row = eng_keys.get((sec_q, sec_v))
        if row is None:
            missing_row.append({"identity": identity, "primary_key": primary_key})
            continue

        eng_sol = normalize_field(row.get("llm_solution_text_with_images"))
        eng_inline = normalize_field(row.get("inline_image_content_ids"))
        if (
            solution_fingerprint(eng_sol) == solution_fingerprint(primary.llm_solution_text_with_images)
            and eng_inline == primary.inline_image_content_ids
        ):
            ok += 1
        else:
            mismatch.append(
                {
                    "identity": identity,
                    "primary_key": primary_key,
                    "eng_fp": solution_fingerprint(eng_sol),
                    "primary_fp": solution_fingerprint(primary.llm_solution_text_with_images),
                }
            )

    strict = (wdir / REPORT_NAME).is_file()
    miss_sev: str = "error" if strict else "warn"
    mismatch_sev: str = "error"

    findings: list[SanityFinding] = []
    if ok:
        findings.append(
            SanityFinding(
                code="secondary_duplicate_delivery_ok",
                severity="info",
                message=f"Secondary duplicate delivery matches primary for {ok} row(s)",
                count=ok,
            )
        )
    if missing_primary:
        findings.append(
            SanityFinding(
                code="secondary_duplicate_primary_missing",
                severity="error",
                message="Secondary mapping row(s) whose canonical primary is not in any Eng_final export",
                count=len(missing_primary),
                sample=missing_primary[:5],
            )
        )
    if missing_row:
        findings.append(
            SanityFinding(
                code="secondary_duplicate_missing_from_eng_final",
                severity=miss_sev,
                message="Secondary identity not present in this wave Eng_final (run eng-final-secondary-copy)",
                count=len(missing_row),
                sample=missing_row[:5],
            )
        )
    if mismatch:
        findings.append(
            SanityFinding(
                code="secondary_duplicate_solution_mismatch",
                severity=mismatch_sev,
                message="Secondary Eng_final solution differs from canonical primary (stale or wrong copy)",
                count=len(mismatch),
                sample=mismatch[:5],
            )
        )
    return findings


def check_materialize_fail_parked(wdir: Path) -> list[SanityFinding]:
    from secondary_duplicate_delivery import reconcile_materialize_fail_folders

    folders, stale, stuck = reconcile_materialize_fail_folders(wdir)
    if folders == 0:
        return []
    findings: list[SanityFinding] = []
    if stuck:
        findings.append(
            SanityFinding(
                code="materialize_fail_still_stuck",
                severity="warn",
                message=(
                    f"materialize_fail: {stuck} identity folder(s) match working rows with no PNG paths "
                    "(re-run materialize or inspect error.txt)"
                ),
                count=stuck,
            )
        )
    if stale:
        findings.append(
            SanityFinding(
                code="materialize_fail_stale_folders",
                severity="info",
                message=(
                    f"materialize_fail: {stale} debug folder(s) are stale (row already has pcm_diagram_paths); "
                    "safe to delete for disk cleanup — use non_working_failure.parquet for live blockers"
                ),
                count=stale,
                sample=[{"folders_on_disk": folders, "stale": stale, "still_stuck": stuck}],
            )
        )
    return findings


def check_secondary_working_backfill(
    wdir: Path,
    waves_root: Path,
    *,
    primary_index: dict | None = None,
    max_samples: int = 5,
) -> list[SanityFinding]:
    """After eng-final-secondary-copy: shippable secondaries should exist in working with primary payload."""
    from sanity_checks_in_each_WAVE.solution_compare import solution_image_template

    wdir = Path(wdir)
    skipped = load_secondary_skipped(wdir)
    if skipped.empty:
        return []

    strict = (wdir / REPORT_NAME).is_file()
    wp = wdir / "working.parquet"
    if not wp.is_file():
        return [
            SanityFinding(
                code="secondary_working_backfill_no_working",
                severity="error" if strict else "warn",
                message="Cannot verify secondary working backfill: missing working.parquet",
            )
        ]

    working = pd.read_parquet(wp)
    if primary_index is None:
        keys = skipped["primary_key"].map(normalize_field).tolist()
        primary_index = build_primary_index_for_keys(waves_root, keys)

    w_by_qv: dict[tuple[str, str], pd.Series] = {}
    for _, row in working.iterrows():
        q = normalize_field(row.get("question_id"))
        v = normalize_field(row.get("version_id"))
        if q and v:
            w_by_qv[(q, v)] = row

    missing_working: list[dict] = []
    mismatch: list[dict] = []
    ok = 0

    for _, sec in skipped.iterrows():
        sec_q = normalize_field(sec.get("question_id"))
        sec_v = normalize_field(sec.get("version_id"))
        primary_key = normalize_field(sec.get("primary_key"))
        identity = normalize_field(sec.get("identity_key")) or f"{sec_q}{MAPPING_ID_SEP}{sec_v}"
        pri = lookup_primary_delivery(primary_key, primary_index)
        if pri is None:
            continue

        wrow = w_by_qv.get((sec_q, sec_v))
        if wrow is None:
            missing_working.append({"identity": identity, "primary_key": primary_key})
            continue

        role = normalize_field(wrow.get("duplicate_mapping_role"))
        pk = normalize_field(wrow.get("secondary_duplicate_primary_key"))
        if role != "secondary_shipped" or (pk and pk != primary_key):
            mismatch.append(
                {
                    "identity": identity,
                    "role": role or "(empty)",
                    "secondary_duplicate_primary_key": pk,
                }
            )
            continue

        w_sol = normalize_field(wrow.get("solution_final"))
        pri_tpl = solution_image_template(pri.llm_solution_text_with_images)
        sec_tpl = solution_image_template(w_sol)
        if pri_tpl != sec_tpl:
            mismatch.append(
                {
                    "identity": identity,
                    "primary_key": primary_key,
                }
            )
            continue
        ok += 1

    findings: list[SanityFinding] = []
    if ok:
        findings.append(
            SanityFinding(
                code="secondary_working_backfill_ok",
                severity="info",
                message=f"Secondary working rows match shipped primary delivery for {ok} identity(ies)",
                count=ok,
            )
        )
    if missing_working:
        findings.append(
            SanityFinding(
                code="secondary_missing_from_working",
                severity="error" if strict else "warn",
                message=(
                    "Primary is in Eng_final but secondary identity missing from working.parquet "
                    "(run eng-final-secondary-copy)"
                ),
                count=len(missing_working),
                sample=missing_working[:max_samples],
            )
        )
    if mismatch:
        findings.append(
            SanityFinding(
                code="secondary_working_metadata_or_solution_mismatch",
                severity="error",
                message="Secondary working row has wrong duplicate_mapping_role, primary_key, or solution_final",
                count=len(mismatch),
                sample=mismatch[:max_samples],
            )
        )
    return findings
