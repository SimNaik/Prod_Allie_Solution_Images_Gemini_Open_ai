"""Classifier / placement baseline vs Eng_final (question_id + version_id)."""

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
from typing import Any

import pandas as pd

from gds_schema import is_diagram_yes, normalize_field
from sanity_checks_in_each_WAVE.working_join import merge_eng_with_working
from solution_placement import expected_diagram_count
from sanity_checks_in_each_WAVE.solution_compare import (
    count_diagram_delivery_slots,
    count_diagram_placeholders,
    normalize_solution_prose,
    normalize_stream_token,
    parse_eng_final_stream_from_filename,
    solution_image_template,
)
from sanity_checks_in_each_WAVE.findings import SanityFinding
from wave_delivery_export import lmm_urls_in_solution_text

CLASSIFIER_SLIM_CSV = "classifier_slim.csv"
CLASSIFIER_SLIM_PARQUET = "classifier_slim.parquet"
BASELINE_COLS = (
    "question_id",
    "version_id",
    "stream",
    "bot_response_solution",
    "sv_final_solution",
    "qb_solution",
    "solution_with_image",
)


def _solution_baseline_column(df: pd.DataFrame) -> str:
    for col in ("bot_response_solution", "sv_final_solution", "qb_solution"):
        if col in df.columns and df[col].fillna("").astype(str).str.strip().ne("").any():
            return col
    return "bot_response_solution"


def load_classifier_baseline(wdir: Path, *, keys: pd.DataFrame | None = None) -> pd.DataFrame:
    """Load per-row baseline from classifier slim export (parquet preferred over multiline CSV)."""
    wdir = Path(wdir)
    pq = wdir / CLASSIFIER_SLIM_PARQUET
    csv = wdir / CLASSIFIER_SLIM_CSV
    wp = wdir / "working.parquet"

    id_filter: set[tuple[str, str]] | None = None
    if keys is not None and not keys.empty:
        id_filter = {
            (normalize_field(r["question_id"]), normalize_field(r["version_id"]))
            for _, r in keys.iterrows()
        }

    def _filter(df: pd.DataFrame) -> pd.DataFrame:
        if id_filter is None:
            return df
        mask = [
            (normalize_field(row.get("question_id")), normalize_field(row.get("version_id")))
            in id_filter
            for _, row in df.iterrows()
        ]
        return df.loc[mask].copy()

    if pq.is_file():
        available = pd.read_parquet(pq, columns=None).columns.tolist()
        use = [c for c in BASELINE_COLS if c in available]
        df = pd.read_parquet(pq, columns=use or None)
        return _filter(df)

    if csv.is_file():
        header = pd.read_csv(csv, nrows=0).columns.tolist()
        use = [c for c in BASELINE_COLS if c in header]
        if not use:
            use = ["question_id", "version_id", "stream", "bot_response_solution"]
        df = pd.read_csv(csv, usecols=use, low_memory=False)
        return _filter(df)

    if wp.is_file():
        available = pd.read_parquet(wp, columns=None).columns.tolist()
        use = [c for c in BASELINE_COLS if c in available]
        df = pd.read_parquet(wp, columns=use)
        return _filter(df)

    return pd.DataFrame()


def load_placement_text(wdir: Path, keys: pd.DataFrame) -> pd.DataFrame:
    """Placement output ``solution_with_image`` (prefer working.parquet; else classifier slim)."""
    wdir = Path(wdir)
    wp = wdir / "working.parquet"
    out_cols = ["question_id", "version_id", "solution_with_image"]
    if wp.is_file():
        try:
            return pd.read_parquet(wp, columns=out_cols)
        except Exception:
            full = pd.read_parquet(wp)
            if "solution_with_image" not in full.columns:
                return pd.DataFrame(columns=out_cols)
            return full[out_cols].copy()

    slim = load_classifier_baseline(wdir, keys=keys)
    if slim.empty or "solution_with_image" not in slim.columns:
        return pd.DataFrame(columns=out_cols)
    return slim[["question_id", "version_id", "solution_with_image"]].copy()


def check_classifier_solution_vs_eng_final(
    eng: pd.DataFrame,
    baseline: pd.DataFrame,
    *,
    max_samples: int = 5,
) -> list[SanityFinding]:
    findings: list[SanityFinding] = []
    if eng.empty:
        return findings
    if baseline.empty:
        findings.append(
            SanityFinding(
                "missing_classifier_baseline",
                "error",
                f"No {CLASSIFIER_SLIM_CSV}, {CLASSIFIER_SLIM_PARQUET}, or working.parquet for baseline",
            )
        )
        return findings

    base_col = _solution_baseline_column(baseline)
    slim = baseline.copy()
    slim["_q"] = slim["question_id"].map(normalize_field)
    slim["_v"] = slim["version_id"].map(normalize_field)
    slim = slim.drop_duplicates(subset=["_q", "_v"], keep="last")

    eng = eng.copy()
    eng["_q"] = eng["question_id"].map(normalize_field)
    eng["_v"] = eng["version_id"].map(normalize_field)

    merged = eng.merge(slim[["_q", "_v", base_col]], on=["_q", "_v"], how="left")

    missing = merged[base_col].isna() | merged[base_col].astype(str).str.strip().eq("")
    if missing.any():
        n = int(missing.sum())
        sample = merged.loc[missing, ["question_id", "version_id"]].head(max_samples).astype(str).to_dict(
            orient="records"
        )
        findings.append(
            SanityFinding(
                "eng_final_id_not_in_classifier",
                "warn",
                "Eng_final row(s) with no matching question_id+version_id in classifier baseline",
                count=n,
                sample=sample,
            )
        )

    mismatches: list[dict[str, Any]] = []
    for _, row in merged.iterrows():
        if pd.isna(row.get(base_col)) or normalize_field(row.get(base_col)) == "":
            continue
        orig = normalize_solution_prose(row[base_col])
        delivered = normalize_solution_prose(row.get("llm_solution_text_with_images"))
        if orig != delivered:
            mismatches.append(
                {
                    "question_id": row["_q"],
                    "version_id": row["_v"],
                    "baseline_col": base_col,
                    "orig_len": len(orig),
                    "delivered_len": len(delivered),
                }
            )

    if mismatches:
        findings.append(
            SanityFinding(
                "solution_text_mismatch_vs_classifier",
                "error",
                f"Normalized solution prose differs from classifier baseline ({base_col})",
                count=len(mismatches),
                sample=mismatches[:max_samples],
            )
        )

    return findings


def check_bot_solution_prose_unchanged_in_eng_final(
    eng: pd.DataFrame,
    working: pd.DataFrame,
    *,
    max_samples: int = 5,
) -> list[SanityFinding]:
    """Pipeline must not edit QB bot prose in delivery — only add image URLs / placeholders removed."""
    if eng.empty or working.empty:
        return []

    w = working.copy()
    w["_q"] = w["question_id"].map(normalize_field)
    w["_v"] = w["version_id"].map(normalize_field)
    bot_col = "bot_response_solution"
    if bot_col not in w.columns:
        return [
            SanityFinding(
                "bot_solution_prose_check_skipped",
                "warn",
                "working.parquet has no bot_response_solution column; cannot verify prose unchanged",
            )
        ]

    eng = eng.copy()
    eng["_q"] = eng["question_id"].map(normalize_field)
    eng["_v"] = eng["version_id"].map(normalize_field)
    extra = ["_q", "_v", bot_col]
    if "duplicate_mapping_role" in w.columns:
        extra.append("duplicate_mapping_role")
    merged = eng.merge(w[extra], on=["_q", "_v"], how="left")

    mismatches: list[dict[str, Any]] = []
    skipped_secondary = 0
    skipped_no_bot = 0

    for _, row in merged.iterrows():
        if normalize_field(row.get("duplicate_mapping_role")) == "secondary_shipped":
            skipped_secondary += 1
            continue
        bot = normalize_field(row.get(bot_col))
        if not bot:
            skipped_no_bot += 1
            continue
        orig = normalize_solution_prose(bot)
        delivered = normalize_solution_prose(row.get("llm_solution_text_with_images"))
        if orig != delivered:
            mismatches.append(
                {
                    "question_id": row["_q"],
                    "version_id": row["_v"],
                    "bot_len": len(orig),
                    "delivery_len": len(delivered),
                }
            )

    findings: list[SanityFinding] = []
    if mismatches:
        findings.append(
            SanityFinding(
                "bot_solution_prose_changed_in_delivery",
                "error",
                "Delivery solution prose differs from bot_response_solution after stripping URLs/images "
                "(pipeline must only add LMM URLs, not rewrite text)",
                count=len(mismatches),
                sample=mismatches[:max_samples],
            )
        )
    elif skipped_secondary or skipped_no_bot:
        findings.append(
            SanityFinding(
                "bot_solution_prose_unchanged_ok",
                "info",
                "Delivery prose matches bot_response_solution (URLs/placeholders stripped) for checked rows",
                count=int(len(merged) - skipped_secondary - skipped_no_bot),
            )
        )
    return findings


def check_placement_urls_vs_eng_final(
    eng: pd.DataFrame,
    placement: pd.DataFrame,
    working: pd.DataFrame | None = None,
    *,
    max_samples: int = 5,
) -> list[SanityFinding]:
    """Every placement placeholder must become an LMM URL; structure must match template."""
    findings: list[SanityFinding] = []
    if eng.empty or placement.empty:
        if eng.empty:
            return findings
        findings.append(
            SanityFinding(
                "missing_placement_solution_with_image",
                "warn",
                "No solution_with_image in working/classifier to verify placeholder → URL mapping",
            )
        )
        return findings

    pl = placement.copy()
    pl["_q"] = pl["question_id"].map(normalize_field)
    pl["_v"] = pl["version_id"].map(normalize_field)
    pl = pl.drop_duplicates(subset=["_q", "_v"], keep="last")

    eng = eng.copy()
    eng["_q"] = eng["question_id"].map(normalize_field)
    eng["_v"] = eng["version_id"].map(normalize_field)
    if working is not None and not working.empty:
        merged = merge_eng_with_working(eng, working)
    else:
        merged = eng
    merged = merged.merge(
        pl[["_q", "_v", "solution_with_image"]].rename(columns={"solution_with_image": "placement_solution_with_image"}),
        on=["_q", "_v"],
        how="left",
    )

    placeholder_no_url: list[dict[str, Any]] = []
    url_count_mismatch: list[dict[str, Any]] = []
    template_mismatch: list[dict[str, Any]] = []
    extra_urls: list[dict[str, Any]] = []

    for _, row in merged.iterrows():
        placed = normalize_field(row.get("placement_solution_with_image")) or normalize_field(
            row.get("solution_with_image")
        )
        delivered = normalize_field(row.get("llm_solution_text_with_images"))
        if not placed and not delivered:
            continue

        n_ph = count_diagram_placeholders(placed)
        n_placement_slots = count_diagram_delivery_slots(placed)
        pcm_expected = (
            expected_diagram_count(row) if is_diagram_yes(row.get("diagram_required")) else 0
        )
        delivery_slots = count_diagram_delivery_slots(delivered)
        expected_urls = max(n_ph, n_placement_slots, pcm_expected, delivery_slots)
        urls = lmm_urls_in_solution_text(delivered)
        n_url = len(urls)

        if pcm_expected > 0 and (n_url < pcm_expected or count_diagram_placeholders(delivered) > 0):
            placeholder_no_url.append(
                {
                    "question_id": row["_q"],
                    "version_id": row["_v"],
                    "placeholders_in_placement": n_ph,
                    "placement_diagram_slots": n_placement_slots,
                    "pcm_diagram_paths_expected": pcm_expected,
                    "lmm_urls_in_delivery": n_url,
                }
            )

        if pcm_expected > 0 and n_url != pcm_expected:
            url_count_mismatch.append(
                {
                    "question_id": row["_q"],
                    "version_id": row["_v"],
                    "expected_urls": pcm_expected,
                    "actual_urls": n_url,
                }
            )

        if n_url > 0 and n_placement_slots == 0 and n_ph == 0 and pcm_expected == 0:
            extra_urls.append(
                {"question_id": row["_q"], "version_id": row["_v"], "lmm_urls_in_delivery": n_url}
            )

        t_placed = solution_image_template(placed)
        t_del = solution_image_template(delivered)
        if t_placed and t_del and t_placed != t_del:
            template_mismatch.append(
                {"question_id": row["_q"], "version_id": row["_v"]}
            )

    if placeholder_no_url:
        findings.append(
            SanityFinding(
                "placement_placeholder_missing_url",
                "error",
                "Placement used diagram placeholder(s) but Eng_final still has placeholders or too few LMM URLs",
                count=len(placeholder_no_url),
                sample=placeholder_no_url[:max_samples],
            )
        )
    if url_count_mismatch:
        findings.append(
            SanityFinding(
                "placement_url_count_mismatch",
                "error",
                "Count of LMM URLs in Eng_final must equal count of placement placeholders",
                count=len(url_count_mismatch),
                sample=url_count_mismatch[:max_samples],
            )
        )
    if template_mismatch:
        findings.append(
            SanityFinding(
                "placement_delivery_template_mismatch",
                "error",
                "Solution structure differs between solution_with_image and Eng_final (excluding image slots)",
                count=len(template_mismatch),
                sample=template_mismatch[:max_samples],
            )
        )
    if extra_urls:
        findings.append(
            SanityFinding(
                "delivery_url_without_placement_placeholder",
                "warn",
                "Eng_final has LMM URL(s) but placement text had no diagram placeholder",
                count=len(extra_urls),
                sample=extra_urls[:max_samples],
            )
        )

    return findings


def check_stream_consistency(
    eng: pd.DataFrame,
    baseline: pd.DataFrame,
    eng_final_path: Path,
    *,
    max_samples: int = 5,
) -> list[SanityFinding]:
    findings: list[SanityFinding] = []
    if eng.empty:
        return findings

    file_stream = parse_eng_final_stream_from_filename(eng_final_path.name)
    eng_streams = eng.get("stream", pd.Series("", index=eng.index)).map(normalize_field)
    eng_norm = eng_streams.map(normalize_stream_token)
    unique_eng = sorted(set(eng_norm.dropna().unique()) - {""})
    if file_stream and len(unique_eng) == 1 and unique_eng[0] != file_stream:
        findings.append(
            SanityFinding(
                "eng_final_filename_stream_mismatch",
                "error",
                f"Eng_final filename stream token '{file_stream}' != column stream '{unique_eng[0]}'",
                count=1,
            )
        )
    if file_stream and len(unique_eng) > 1:
        findings.append(
            SanityFinding(
                "eng_final_multiple_streams_in_file",
                "error",
                f"Eng_final file should be one stream; filename says '{file_stream}', columns have {unique_eng}",
                count=len(unique_eng),
            )
        )

    if baseline.empty:
        return findings

    slim = baseline.copy()
    slim["_q"] = slim["question_id"].map(normalize_field)
    slim["_v"] = slim["version_id"].map(normalize_field)
    slim["_stream"] = slim["stream"].map(normalize_stream_token)
    slim = slim.drop_duplicates(subset=["_q", "_v"], keep="last")

    eng = eng.copy()
    eng["_q"] = eng["question_id"].map(normalize_field)
    eng["_v"] = eng["version_id"].map(normalize_field)
    eng["_stream_eng"] = eng["stream"].map(normalize_stream_token)
    slim_merge = slim[["_q", "_v", "_stream"]].rename(columns={"_stream": "_stream_slim"})
    merged = eng.merge(slim_merge, on=["_q", "_v"], how="left")

    bad = merged["_stream_slim"].notna() & (merged["_stream_eng"] != merged["_stream_slim"])
    if bad.any():
        n = int(bad.sum())
        sample = (
            merged.loc[bad, ["question_id", "version_id", "_stream_eng", "_stream_slim"]]
            .head(max_samples)
            .astype(str)
            .to_dict(orient="records")
        )
        findings.append(
            SanityFinding(
                "stream_mismatch_vs_classifier",
                "error",
                "Eng_final stream column does not match classifier_slim / baseline stream for same QB id",
                count=n,
                sample=sample,
            )
        )

    return findings
