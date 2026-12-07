"""Export wave-sanity results to a readable per-wave CSV."""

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

import csv
import json
from pathlib import Path
from typing import Any

from sanity_checks_in_each_WAVE.findings import SanityFinding, WaveSanityReport
from wave_campaign import waves_root_dir

WAVE_SANITY_CSV_TEMPLATE = "{wave_id}_wave_sanity.csv"
CAMPAIGN_SANITY_CSV = "campaign_wave_sanity.csv"

# Short operator notes for noisy or commonly misread codes.
FINDING_HINTS: dict[str, str] = {
    "eng_final_filename_row_count": "Expected after eng-final-secondary-copy (+secondaries). Re-export Eng_final to refresh filename count (optional).",
    "eng_final_id_not_in_classifier": "Often secondaries copied into Eng_final (not in classifier batch). Match count to secondary_copy eng_inserted.",
    "eng_final_missing_from_completed_identities": "Same as above for secondary rows.",
    "filter_rejected_in_eng_final": "Secondaries are filter-rejected at ingest by design; OK if they match secondary_copy inserts.",
    "eng_final_not_in_lmm_publish": "Secondaries were not LMM-uploaded in this wave; OK if copied from primary Eng_final.",
    "lmm_publish_row_count_differs_from_eng_final": "Difference is usually secondary rows added after LMM publish.",
    "eng_final_below_ingest_plan": "Ingest plan is rows kept at ingest; Eng_final is judge+LMM-shipped only (~half per wave).",
    "solution_text_mismatch_vs_classifier": "Usually LMM markdown added in delivery vs classifier (no URL). After normalize, remaining rows are often ±1 space — run prose_mismatch_audit.py.",
    "solution_length_outlier": "MAD z>4 on raw char length (~3× median); long multi-step solutions, not necessarily bad. See solution_length_outlier_audit.csv.",
    "bot_solution_prose_changed_in_delivery": "Same as solution_text_mismatch_vs_classifier.",
    "placement_changed_bot_prose": "Placement normalization; compare lengths in samples.",
    "shipped_row_uploaded_png_only": "PNG delivered; SVG URL missing in checkpoint (known JEE). LMM UI may still show SVG.",
    "secondary_duplicate_primary_missing": "Primary not in any campaign Eng_final (mostly no_diagram / not shipped).",
    "secondary_duplicate_delivery_ok": "Good — secondary solution matches canonical primary.",
    "materialize_fail_stale_folders": "Safe cleanup candidates; not a ship blocker.",
    "duplicate_lmm_url_across_rows": "Unexpected shared URL (not explained by primary+secondary copy). Same q_id different version_id with mapping is OK.",
    "delivery_url_without_placement_placeholder": "Usually false after LMM: placement text already has CDN URLs, not <diagram_n>. Re-run sanity after check fix.",
    "pcm_paths_placeholder_count_mismatch": "After LMM, compare pcm_diagram_paths to LMM URLs in solution_final (not raw placeholders).",
    "missing_placement_placeholder_for_diagram_count": "Same — counts LMM URLs after upload.",
}


def wave_sanity_csv_path(wdir: Path, wave_id: str) -> Path:
    return Path(wdir) / WAVE_SANITY_CSV_TEMPLATE.format(wave_id=wave_id.strip())


# Backward-compatible name (older runs wrote *_sanity_findings.csv).
findings_csv_path = wave_sanity_csv_path


def _samples_cell(finding: SanityFinding, max_samples: int = 3) -> str:
    if not finding.sample:
        return ""
    chunk = finding.sample[:max_samples]
    return json.dumps(chunk, ensure_ascii=False)


def build_findings_csv_rows(report: WaveSanityReport) -> list[dict[str, str]]:
    """One meta block + one row per finding (sorted: error, warn, info)."""
    order = {"error": 0, "warn": 1, "info": 2}
    sorted_findings = sorted(report.findings, key=lambda f: (order.get(f.severity, 9), f.code))

    rows: list[dict[str, str]] = []
    status = "PASS" if report.ok else "FAIL"

    meta_pairs: list[tuple[str, str]] = [
        ("status", status),
        ("generated_at_utc", report.generated_at_utc),
        ("eng_final_path", report.eng_final_path or ""),
        ("eng_final_rows", str(report.eng_final_rows)),
        ("working_rows", str(report.working_rows)),
        ("error_findings", str(report.error_count)),
        ("warn_findings", str(report.warn_count)),
        ("info_findings", str(report.info_count)),
    ]
    for key, val in (report.stats or {}).items():
        if isinstance(val, (dict, list)):
            meta_pairs.append((f"stats.{key}", json.dumps(val, ensure_ascii=False)))
        else:
            meta_pairs.append((f"stats.{key}", str(val)))

    for field, value in meta_pairs:
        rows.append(
            {
                "section": "meta",
                "severity": "",
                "code": field,
                "count": "",
                "message": value,
                "hint": "",
                "samples_json": "",
            }
        )

    for f in sorted_findings:
        rows.append(
            {
                "section": "finding",
                "severity": f.severity,
                "code": f.code,
                "count": str(f.count) if f.count else "",
                "message": f.message,
                "hint": FINDING_HINTS.get(f.code, ""),
                "samples_json": _samples_cell(f),
            }
        )
    return rows


def write_wave_sanity_csv(report: WaveSanityReport, wdir: Path) -> Path:
    wdir = Path(wdir)
    out = wave_sanity_csv_path(wdir, report.wave)
    fieldnames = ["section", "severity", "code", "count", "message", "hint", "samples_json"]
    rows = build_findings_csv_rows(report)
    with out.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)
    return out


write_wave_sanity_findings_csv = write_wave_sanity_csv


def write_campaign_sanity_csv(
    root: Path, wave_ids: list[str], *, product: str | None = None
) -> Path | None:
    """Merge per-wave ``w00N_wave_sanity.csv`` into ``waves_<product>/campaign_wave_sanity.csv``."""
    import pandas as pd

    root = Path(root)
    waves_dir = waves_root_dir(root, product)
    parts: list[pd.DataFrame] = []
    for wid in wave_ids:
        wid = wid.strip()
        wdir = waves_dir / wid
        path = wave_sanity_csv_path(wdir, wid)
        legacy = wdir / f"{wid}_sanity_findings.csv"
        src = path if path.is_file() else legacy if legacy.is_file() else None
        if src is None:
            continue
        part = pd.read_csv(src)
        part.insert(0, "wave", wid)
        parts.append(part)
    if not parts:
        return None
    out = waves_dir / CAMPAIGN_SANITY_CSV
    pd.concat(parts, ignore_index=True).to_csv(out, index=False)
    return out


def format_console_report(report: WaveSanityReport, *, verbose: bool = False) -> str:
    """Human-readable summary (no JSON blob)."""
    lines: list[str] = []
    status = "PASS" if report.ok else "FAIL"
    lines.append("")
    lines.append(f"{'=' * 72}")
    lines.append(f"  WAVE SANITY  {report.wave}  →  {status}")
    lines.append(f"{'=' * 72}")
    lines.append(f"  Eng_final rows : {report.eng_final_rows:,}")
    lines.append(f"  Working rows   : {report.working_rows:,}")
    if report.eng_final_path:
        lines.append(f"  Eng_final file : {report.eng_final_path}")
    lines.append(
        f"  Findings       : {report.error_count} errors | {report.warn_count} warnings | {report.info_count} info"
    )
    if report.stats:
        keys = (
            "working_eligible_for_eng_final",
            "working_uploaded_png_only",
            "eng_rows_with_zero_lmm_urls",
            "eng_rows_with_diagram_placeholder",
        )
        parts = [f"{k}={report.stats[k]}" for k in keys if k in report.stats]
        if parts:
            lines.append(f"  Key stats      : {', '.join(parts)}")
    lines.append(f"  Report CSV     : waves/{report.wave}/{report.wave}_wave_sanity.csv")
    lines.append("")

    by_sev: dict[str, list[SanityFinding]] = {"error": [], "warn": [], "info": []}
    for f in report.findings:
        by_sev.setdefault(f.severity, []).append(f)

    for label, sev in (("ERRORS", "error"), ("WARNINGS", "warn"), ("INFO", "info")):
        items = by_sev.get(sev) or []
        if not items:
            continue
        lines.append(f"--- {label} ({len(items)}) ---")
        for f in items:
            n = f"  n={f.count:,}" if f.count else ""
            lines.append(f"  • [{f.code}] {n}")
            lines.append(f"    {f.message}")
            hint = FINDING_HINTS.get(f.code)
            if hint:
                lines.append(f"    → {hint}")
            if verbose and f.sample:
                for row in f.sample[:3]:
                    lines.append(f"      sample: {row}")
        lines.append("")

    return "\n".join(lines)
