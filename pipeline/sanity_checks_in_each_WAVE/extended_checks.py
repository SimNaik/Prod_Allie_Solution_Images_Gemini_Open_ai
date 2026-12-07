"""Additional delivery / alignment / hygiene checks (brainstorm tier 1–2)."""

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

import hashlib
import json
from pathlib import Path
from typing import Any

import pandas as pd

from gds_schema import is_diagram_yes, normalize_field
from identity_exports import COMPLETED_BASENAME
from sanity_checks_in_each_WAVE.findings import SanityFinding
from sanity_checks_in_each_WAVE.solution_compare import count_diagram_delivery_slots, count_diagram_placeholders
from sanity_checks_in_each_WAVE.working_join import identity_columns, merge_eng_with_working
from solution_placement import expected_diagram_count, is_biology_row, is_pcm_row
from solution_png_export import load_pcm_diagram_png_paths
from wave_delivery_export import LMM_UPLOAD_OK, lmm_urls_in_solution_text


def _placement_or_delivery_solution(row) -> str:
    """After LMM, URLs live in ``solution_final``; placement text may no longer have ``<diagram_n>``."""
    swi = normalize_field(row.get("solution_with_image"))
    sf = normalize_field(row.get("solution_final"))
    lmm = normalize_field(row.get("lmm_upload_status"))
    if lmm in LMM_UPLOAD_OK and sf:
        return sf
    return swi or sf


def _parse_inline_map(raw: str) -> dict[str, dict[str, str]] | None:
    text = normalize_field(raw)
    if not text:
        return {}
    try:
        data = json.loads(text)
    except json.JSONDecodeError:
        return None
    if not isinstance(data, dict):
        return None
    return {str(k): v for k, v in data.items() if isinstance(v, dict)}


def check_eng_final_stamp_hygiene(wdir: Path, *, active_csv: Path | None = None) -> list[SanityFinding]:
    """Warn when multiple Eng_final export stamps remain (prune may have been skipped)."""
    wdir = Path(wdir)
    csv_files = sorted(wdir.glob("Eng_final_image_*.csv"), key=lambda p: p.stat().st_mtime, reverse=True)
    if len(csv_files) <= 1:
        return []
    stems = {p.stem for p in csv_files}
    sample = [{"file": p.name} for p in csv_files[:5]]
    severity: str = "warn"
    if active_csv and len(stems) > 1:
        active_stem = Path(active_csv).stem
        others = [s for s in stems if s != active_stem]
        if others:
            return [
                SanityFinding(
                    "multiple_eng_final_stamps_in_wave",
                    severity,
                    f"Wave folder has {len(stems)} Eng_final CSV stamp(s); prod should use newest only",
                    count=len(stems),
                    sample=sample,
                )
            ]
    return [
        SanityFinding(
            "multiple_eng_final_stamps_in_wave",
            severity,
            f"Wave folder has {len(csv_files)} Eng_final CSV file(s)",
            count=len(csv_files),
            sample=sample,
        )
    ]


def check_duplicate_lmm_url_within_row(eng: pd.DataFrame, *, max_samples: int = 5) -> list[SanityFinding]:
    bad: list[dict[str, str]] = []
    for _, row in eng.iterrows():
        urls = lmm_urls_in_solution_text(normalize_field(row.get("llm_solution_text_with_images")))
        if len(urls) != len(set(urls)):
            bad.append(
                {
                    "question_id": normalize_field(row.get("question_id")),
                    "version_id": normalize_field(row.get("version_id")),
                    "url_count": len(urls),
                    "unique": len(set(urls)),
                }
            )
    if not bad:
        return []
    return [
        SanityFinding(
            "duplicate_lmm_url_within_row",
            "error",
            "Same LMM URL appears more than once in one solution row",
            count=len(bad),
            sample=bad[:max_samples],
        )
    ]


def check_duplicate_content_id_within_row(eng: pd.DataFrame, *, max_samples: int = 5) -> list[SanityFinding]:
    bad: list[dict[str, Any]] = []
    for _, row in eng.iterrows():
        parsed = _parse_inline_map(row.get("inline_image_content_ids"))
        if not parsed:
            continue
        ids = [normalize_field(v.get("content_id")) for v in parsed.values() if normalize_field(v.get("content_id"))]
        if len(ids) != len(set(ids)):
            bad.append(
                {
                    "question_id": normalize_field(row.get("question_id")),
                    "version_id": normalize_field(row.get("version_id")),
                }
            )
    if not bad:
        return []
    return [
        SanityFinding(
            "duplicate_content_id_within_row",
            "error",
            "inline_image_content_ids has duplicate content_id in one row",
            count=len(bad),
            sample=bad[:max_samples],
        )
    ]


def check_pcm_paths_vs_placement_placeholders(
    eng: pd.DataFrame, working: pd.DataFrame, *, max_samples: int = 5
) -> list[SanityFinding]:
    merged = merge_eng_with_working(eng, working)
    if merged.empty:
        return []
    bad: list[dict[str, Any]] = []
    for _, row in merged.iterrows():
        if not is_pcm_row(row) or not is_diagram_yes(row.get("diagram_required")):
            continue
        placed = _placement_or_delivery_solution(row)
        n_slots = count_diagram_delivery_slots(placed)
        paths = load_pcm_diagram_png_paths(row.get("pcm_diagram_paths_retry")) or load_pcm_diagram_png_paths(
            row.get("pcm_diagram_paths")
        )
        n_paths = len(paths)
        if n_paths > 0 and n_slots != n_paths:
            bad.append(
                {
                    "question_id": row["_q"],
                    "version_id": row["_v"],
                    "diagram_slots_in_solution": n_slots,
                    "pcm_paths": n_paths,
                }
            )
    if not bad:
        return []
    return [
        SanityFinding(
            "pcm_paths_placeholder_count_mismatch",
            "error",
            "pcm_diagram_paths count does not match diagram placeholders or LMM URLs in delivery text",
            count=len(bad),
            sample=bad[:max_samples],
        )
    ]


def check_missing_placeholder_for_expected_diagrams(
    working: pd.DataFrame, *, max_samples: int = 5
) -> list[SanityFinding]:
    bad: list[dict[str, Any]] = []
    for idx, row in working.iterrows():
        if not is_diagram_yes(row.get("diagram_required")):
            continue
        exp = expected_diagram_count(row)
        if exp <= 0:
            continue
        placed = _placement_or_delivery_solution(row)
        n_slots = count_diagram_delivery_slots(placed)
        if n_slots < exp:
            bad.append(
                {
                    "gds_id": normalize_field(row.get("gds_id")) or str(idx),
                    "expected": exp,
                    "diagram_slots_found": n_slots,
                }
            )
    if not bad:
        return []
    return [
        SanityFinding(
            "missing_placement_placeholder_for_diagram_count",
            "error",
            "Fewer diagram placeholders or LMM URLs than pcm/bio diagram PNG paths",
            count=len(bad),
            sample=bad[:max_samples],
        )
    ]


def check_lmm_publish_vs_eng_final(wdir: Path, eng: pd.DataFrame, *, max_samples: int = 5) -> list[SanityFinding]:
    from wave_delivery_export import LMM_UPLOAD_OK

    pub = wdir / "lmm_publish.parquet"
    if not pub.is_file() or eng.empty:
        return []
    pub_df = pd.read_parquet(pub)
    if "question_id" not in pub_df.columns or "version_id" not in eng.columns:
        return []
    eng_keys = {
        (normalize_field(r["question_id"]), normalize_field(r["version_id"])) for _, r in eng.iterrows()
    }
    pub_ok = pub_df.get("lmm_upload_status", pd.Series("", index=pub_df.index)).astype(str)
    pub_keys: set[tuple[str, str]] = set()
    for i in pub_df.index:
        if pub_ok.at[i] not in LMM_UPLOAD_OK:
            continue
        q = normalize_field(pub_df.at[i, "question_id"])
        v = normalize_field(pub_df.at[i, "version_id"])
        if q:
            pub_keys.add((q, v))
    missing = eng_keys - pub_keys
    findings: list[SanityFinding] = []
    if missing:
        findings.append(
            SanityFinding(
                "eng_final_not_in_lmm_publish",
                "warn",
                "Eng_final row not found in lmm_publish.parquet (LMM-ok subset)",
                count=len(missing),
                sample=[{"question_id": q, "version_id": v} for q, v in list(missing)[:max_samples]],
            )
        )
    if len(pub_keys) != len(eng_keys):
        findings.append(
            SanityFinding(
                "lmm_publish_row_count_differs_from_eng_final",
                "info",
                f"lmm_publish LMM-ok keys ({len(pub_keys)}) vs Eng_final ({len(eng_keys)})",
                count=1,
            )
        )
    return findings


def check_completed_vtag_alignment(wdir: Path, eng: pd.DataFrame, *, max_samples: int = 5) -> list[SanityFinding]:
    path = wdir / f"{COMPLETED_BASENAME}.csv"
    if not path.is_file() or eng.empty or "vtag_id" not in pd.read_csv(path, nrows=0).columns:
        return []
    work_path = wdir / "working.parquet"
    if not work_path.is_file():
        return []
    import pyarrow.parquet as pq

    if "vtag_id" not in pq.read_schema(work_path).names:
        return []
    w = pd.read_parquet(work_path, columns=["question_id", "version_id", "vtag_id"])
    e = identity_columns(eng[["question_id", "version_id"]])
    wk = identity_columns(w)
    merged = e.merge(wk[["_q", "_v", "vtag_id"]], on=["_q", "_v"], how="left")
    missing_vtag = merged["vtag_id"].fillna("").astype(str).str.strip().eq("")
    if not missing_vtag.any():
        return []
    n = int(missing_vtag.sum())
    return [
        SanityFinding(
            "shipped_row_missing_vtag_in_working",
            "warn",
            "Eng_final row has empty vtag_id on working.parquet join",
            count=n,
            sample=merged.loc[missing_vtag, ["question_id", "version_id"]].head(max_samples).astype(str).to_dict(
                orient="records"
            ),
        )
    ]


def check_bio_pcm_mix_on_shipped(eng: pd.DataFrame, working: pd.DataFrame) -> list[SanityFinding]:
    merged = merge_eng_with_working(eng, working)
    if merged.empty or "subject" not in merged.columns:
        return []
    pcm = int(merged.apply(is_pcm_row, axis=1).sum())
    bio = int(merged.apply(is_biology_row, axis=1).sum())
    other = len(merged) - pcm - bio
    return [
        SanityFinding(
            "shipped_subject_track_mix",
            "info",
            f"Eng_final join: pcm={pcm} biology={bio} other={other}",
            count=len(merged),
            sample=[{"pcm": pcm, "biology": bio, "other": other}],
        )
    ]


def check_placement_fallback_rate(working: pd.DataFrame, *, warn_fraction: float = 0.15) -> list[SanityFinding]:
    if working.empty or "placement_sanitize_method" not in working.columns:
        return []
    diag = working[working.apply(lambda r: is_diagram_yes(r.get("diagram_required")), axis=1)]
    if diag.empty:
        return []
    methods = diag["placement_sanitize_method"].fillna("").astype(str).str.lower()
    fallback = methods.str.contains("fallback", na=False)
    n = int(fallback.sum())
    frac = n / len(diag)
    if frac < warn_fraction:
        return [
            SanityFinding(
                "placement_fallback_rate",
                "info",
                f"Placement fallback rate {frac:.1%} ({n}/{len(diag)} diagram rows)",
                count=n,
            )
        ]
    return [
        SanityFinding(
            "placement_fallback_rate_high",
            "warn",
            f"Placement fallback rate {frac:.1%} exceeds {warn_fraction:.0%} ({n}/{len(diag)})",
            count=n,
        )
    ]


def check_csv_parquet_delivery_sample_hash(eng_csv: Path, *, max_samples: int = 5) -> list[SanityFinding]:
    csv_path = Path(eng_csv)
    pq_path = csv_path.with_suffix(".parquet")
    if not pq_path.is_file():
        return []
    cols = ["question_id", "version_id", "stream"]
    header = pd.read_csv(csv_path, nrows=0).columns.tolist()
    use = [c for c in cols if c in header]
    if not use:
        return []
    csv_df = pd.read_csv(csv_path, usecols=use)
    pq_df = pd.read_parquet(pq_path, columns=use)
    if len(csv_df) != len(pq_df):
        return [
            SanityFinding(
                "csv_parquet_identity_column_mismatch",
                "error",
                f"CSV vs parquet row count mismatch on identity columns ({len(csv_df)} vs {len(pq_df)})",
                count=1,
            )
        ]

    def _digest(df: pd.DataFrame) -> str:
        text = df.sort_values(list(df.columns)).to_csv(index=False)
        return hashlib.sha256(text.encode("utf-8")).hexdigest()[:16]

    if _digest(csv_df) != _digest(pq_df):
        return [
            SanityFinding(
                "csv_parquet_content_digest_mismatch",
                "error",
                "Eng_final CSV and parquet differ on question_id+version_id+stream digest",
                count=1,
            )
        ]
    return [
        SanityFinding(
            "csv_parquet_content_digest_ok",
            "info",
            "Eng_final CSV and parquet identity columns match",
            count=len(csv_df),
        )
    ]


def check_lmm_retry_artifact_alignment(eng: pd.DataFrame, working: pd.DataFrame, *, max_samples: int = 5) -> list[SanityFinding]:
    """When retry PNG paths exist, working should reflect retry SVG for judge/LMM consistency."""
    merged = merge_eng_with_working(eng, working)
    if merged.empty:
        return []
    bad: list[dict[str, str]] = []
    for _, row in merged.iterrows():
        if not is_pcm_row(row):
            continue
        retry_paths = load_pcm_diagram_png_paths(row.get("pcm_diagram_paths_retry"))
        if not retry_paths:
            continue
        svg_retry = normalize_field(row.get("svg_code_retry"))
        if not svg_retry or "<svg" not in svg_retry.lower():
            bad.append(
                {
                    "question_id": row["_q"],
                    "version_id": row["_v"],
                    "issue": "retry_png_without_svg_code_retry",
                }
            )
    if not bad:
        return []
    return [
        SanityFinding(
            "retry_png_without_svg_retry",
            "warn",
            "pcm_diagram_paths_retry set but svg_code_retry missing on shipped row",
            count=len(bad),
            sample=bad[:max_samples],
        )
    ]


def check_delivery_text_hygiene(eng: pd.DataFrame, *, max_samples: int = 5) -> list[SanityFinding]:
    bad_nul: list[dict[str, str]] = []
    bad_markdown: list[dict[str, str]] = []
    for _, row in eng.iterrows():
        text = normalize_field(row.get("llm_solution_text_with_images"))
        ident = {
            "question_id": normalize_field(row.get("question_id")),
            "version_id": normalize_field(row.get("version_id")),
        }
        if "\x00" in text:
            bad_nul.append(ident)
        if text.count("![](") > len(lmm_urls_in_solution_text(text)) + 2:
            bad_markdown.append(ident)
    findings: list[SanityFinding] = []
    if bad_nul:
        findings.append(
            SanityFinding(
                "nul_byte_in_delivery_text",
                "error",
                "NUL byte in llm_solution_text_with_images",
                count=len(bad_nul),
                sample=bad_nul[:max_samples],
            )
        )
    if bad_markdown:
        findings.append(
            SanityFinding(
                "markdown_image_anomaly",
                "warn",
                "Unusual number of markdown image markers in solution text",
                count=len(bad_markdown),
                sample=bad_markdown[:max_samples],
            )
        )
    return findings


def check_working_newer_than_eng_export(wdir: Path, eng_csv: Path) -> list[SanityFinding]:
    wp = Path(wdir) / "working.parquet"
    if not wp.is_file() or not Path(eng_csv).is_file():
        return []
    if wp.stat().st_mtime > Path(eng_csv).stat().st_mtime + 60:
        return [
            SanityFinding(
                "working_parquet_newer_than_eng_final",
                "warn",
                "working.parquet is newer than Eng_final CSV; consider lmm-report re-export",
                count=1,
            )
        ]
    return []
