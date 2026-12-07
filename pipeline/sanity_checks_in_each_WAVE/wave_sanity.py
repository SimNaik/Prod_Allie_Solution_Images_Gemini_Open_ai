"""Per-wave delivery and reconciliation checks (run after LMM / Eng_final)."""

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

import argparse
import json
import re
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pandas as pd

PROD_ROOT = _repo_root.REPO_ROOT
if str(PROD_ROOT) not in sys.path:
    sys.path.insert(0, str(PROD_ROOT))

from gds_schema import batch_line_id, is_diagram_yes, normalize_field, question_id_of, version_id_of  # noqa: E402
from judge_parse import pipeline_status as row_pipeline_status  # noqa: E402
from solution_placement import diagram_placeholder_indices, expected_diagram_count  # noqa: E402
from solution_png_export import DIAGRAM_PLACEHOLDER_RE  # noqa: E402
from sanity_checks_in_each_WAVE.findings import SanityFinding, WaveSanityReport, report_to_dict  # noqa: E402
from sanity_checks_in_each_WAVE.artifact_checks import check_shipped_rows_have_artifacts  # noqa: E402
from sanity_checks_in_each_WAVE.classifier_eng_checks import (  # noqa: E402
    check_bot_solution_prose_unchanged_in_eng_final,
    check_classifier_solution_vs_eng_final,
    check_placement_urls_vs_eng_final,
    check_stream_consistency,
    load_classifier_baseline,
    load_placement_text,
)
from sanity_checks_in_each_WAVE.content_quality_checks import (  # noqa: E402
    check_diagram_no_but_url_in_eng,
    check_latex_heuristic,
    check_placement_vs_bot_prose_drift,
    check_placeholder_order_and_duplicates,
    check_solution_length_outliers,
)
from sanity_checks_in_each_WAVE.coverage_checks import (  # noqa: E402
    check_completed_identities_vs_eng,
    check_eng_final_eligibility,
    check_filter_rejected_not_in_eng,
    check_ingest_plan_row_count,
)
from sanity_checks_in_each_WAVE.http_checks import check_http_head_sample  # noqa: E402
from sanity_checks_in_each_WAVE.lmm_delivery_checks import (  # noqa: E402
    check_bare_vs_markdown_urls,
    check_content_id_matches_url,
    check_diagram2_checkpoint_vs_eng_final,
    check_diagram_2_placeholder_in_eng_final,
    check_duplicate_urls_in_eng_final,
    check_inline_lmm_url_wellformed,
    check_inline_map_matches_markdown_delivery,
    check_lmm_url_allowlist,
    check_material_id_and_solution_final_drift,
)
from sanity_checks_in_each_WAVE.metadata_checks import (  # noqa: E402
    build_subject_histogram,
    check_filename_wave_id,
    check_single_stream_in_eng_file,
)
from sanity_checks_in_each_WAVE.extended_checks import (  # noqa: E402
    check_bio_pcm_mix_on_shipped,
    check_completed_vtag_alignment,
    check_csv_parquet_delivery_sample_hash,
    check_delivery_text_hygiene,
    check_duplicate_content_id_within_row,
    check_duplicate_lmm_url_within_row,
    check_eng_final_stamp_hygiene,
    check_lmm_publish_vs_eng_final,
    check_lmm_retry_artifact_alignment,
    check_missing_placeholder_for_expected_diagrams,
    check_pcm_paths_vs_placement_placeholders,
    check_placement_fallback_rate,
    check_working_newer_than_eng_export,
)
from sanity_checks_in_each_WAVE.security_checks import check_security_patterns_in_delivery  # noqa: E402
from sanity_checks_in_each_WAVE.secondary_duplicate_checks import (  # noqa: E402
    check_materialize_fail_parked,
    check_secondary_duplicate_delivery,
    check_secondary_working_backfill,
)
from sanity_checks_in_each_WAVE.stats_summary import (  # noqa: E402
    compute_wave_stats,
    findings_from_stats,
    previous_eng_final_row_count,
)
from wave_delivery_export import (  # noqa: E402
    DELIVERY_COLUMNS,
    LMM_UPLOAD_OK,
    lmm_urls_in_solution_text,
)

ENG_FINAL_GLOB = "Eng_final_image_*.csv"
REPORT_BASENAME = "wave_sanity_report.json"
ENG_FINAL_COUNT_RE = re.compile(
    r"^Eng_final_image_(?:(\d+)k|(\d+))_",
    re.IGNORECASE,
)


def wave_dir(root: Path, wave_id: str, product: str | None = None) -> Path:
    from wave_campaign import waves_root_dir

    return waves_root_dir(root, product) / wave_id.strip()


def latest_eng_final_csv(wdir: Path) -> Path | None:
    files = sorted(wdir.glob(ENG_FINAL_GLOB), key=lambda p: p.stat().st_mtime, reverse=True)
    return files[0] if files else None


def parse_eng_final_declared_count(filename: str) -> int | None:
    match = ENG_FINAL_COUNT_RE.match(filename)
    if not match:
        return None
    if match.group(1):
        return int(match.group(1)) * 1000
    return int(match.group(2) or 0)


def _identity_key(row) -> tuple[str, str]:
    return question_id_of(row), version_id_of(row)


def _load_working(wdir: Path) -> pd.DataFrame:
    path = wdir / "working.parquet"
    if not path.is_file():
        return pd.DataFrame()
    df = pd.read_parquet(path)
    if "gds_id" not in df.columns:
        df = df.copy()
        df["gds_id"] = [batch_line_id(row, idx) for idx, row in df.iterrows()]
    return df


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
    out: dict[str, dict[str, str]] = {}
    for key, val in data.items():
        if not isinstance(val, dict):
            return None
        out[str(key)] = {str(k): normalize_field(v) for k, v in val.items()}
    return out


def validate_eng_final_dataframe(df: pd.DataFrame, *, max_samples: int = 5) -> list[SanityFinding]:
    findings: list[SanityFinding] = []
    if df.empty:
        findings.append(
            SanityFinding("eng_final_empty", "error", "Eng_final delivery file has zero rows")
        )
        return findings

    missing_cols = [c for c in DELIVERY_COLUMNS if c not in df.columns]
    if missing_cols:
        findings.append(
            SanityFinding(
                "eng_final_schema",
                "error",
                f"Eng_final missing columns: {missing_cols}",
            )
        )
        return findings

    dup_mask = df.duplicated(subset=["question_id", "version_id"], keep=False)
    if dup_mask.any():
        n = int(dup_mask.sum())
        sample = (
            df.loc[dup_mask, ["question_id", "version_id"]]
            .head(max_samples)
            .astype(str)
            .to_dict(orient="records")
        )
        findings.append(
            SanityFinding(
                "duplicate_identity",
                "error",
                "Duplicate (question_id, version_id) in Eng_final",
                count=n,
                sample=sample,
            )
        )

    placeholder_rows: list[dict[str, str]] = []
    url_mismatch_rows: list[dict[str, str]] = []
    no_url_rows: list[dict[str, str]] = []
    bad_json_rows: list[dict[str, str]] = []

    for idx, row in df.iterrows():
        qid = normalize_field(row.get("question_id"))
        vid = normalize_field(row.get("version_id"))
        ident = {"question_id": qid, "version_id": vid}
        solution = normalize_field(row.get("llm_solution_text_with_images"))

        if not qid or not vid:
            findings.append(
                SanityFinding(
                    "missing_identity",
                    "error",
                    "Eng_final row missing question_id or version_id",
                    count=1,
                    sample=[ident],
                )
            )
            continue

        if DIAGRAM_PLACEHOLDER_RE.search(solution):
            placeholder_rows.append({**ident, "token": DIAGRAM_PLACEHOLDER_RE.search(solution).group(0)})

        urls = lmm_urls_in_solution_text(solution)
        if not urls:
            no_url_rows.append(ident)
            continue

        inline = _parse_inline_map(row.get("inline_image_content_ids"))
        if inline is None:
            bad_json_rows.append(ident)
            continue

        expected_keys = [str(i) for i in range(len(urls))]
        if sorted(inline.keys()) != expected_keys:
            url_mismatch_rows.append(
                {**ident, "url_count": len(urls), "map_keys": list(inline.keys())}
            )
            continue

        for i, url in enumerate(urls):
            entry = inline.get(str(i), {})
            if normalize_field(entry.get("url")) != url:
                url_mismatch_rows.append({**ident, "index": i})

    if placeholder_rows:
        findings.append(
            SanityFinding(
                "diagram_placeholder_in_delivery",
                "error",
                "Diagram placeholders still present in llm_solution_text_with_images",
                count=len(placeholder_rows),
                sample=placeholder_rows[:max_samples],
            )
        )
    if no_url_rows:
        findings.append(
            SanityFinding(
                "no_lmm_url_in_solution",
                "error",
                "Eng_final row has no lmm-bucket URL in solution text",
                count=len(no_url_rows),
                sample=no_url_rows[:max_samples],
            )
        )
    if bad_json_rows:
        findings.append(
            SanityFinding(
                "inline_image_content_ids_invalid_json",
                "error",
                "inline_image_content_ids is not valid JSON object map",
                count=len(bad_json_rows),
                sample=bad_json_rows[:max_samples],
            )
        )
    if url_mismatch_rows:
        findings.append(
            SanityFinding(
                "inline_map_url_mismatch",
                "error",
                "inline_image_content_ids does not match URLs in solution text (count or order)",
                count=len(url_mismatch_rows),
                sample=url_mismatch_rows[:max_samples],
            )
        )

    return findings


def reconcile_eng_final_with_working(
    eng: pd.DataFrame,
    working: pd.DataFrame,
    *,
    max_samples: int = 5,
) -> list[SanityFinding]:
    findings: list[SanityFinding] = []
    if eng.empty or working.empty:
        return findings

    eng_keys = {
        (normalize_field(r.get("question_id")), normalize_field(r.get("version_id")))
        for _, r in eng.iterrows()
    }

    if "pipeline_status" in working.columns:
        ps = working["pipeline_status"].astype(str)
    else:
        ps = working.apply(row_pipeline_status, axis=1).astype(str)

    lmm_st = (
        working.get("lmm_upload_status", pd.Series("", index=working.index))
        .fillna("")
        .astype(str)
    )
    diag = working.get("diagram_required", pd.Series("", index=working.index))

    should_ship = ps.isin({"verified", "verified_after_retry"})
    if diag is not None:
        should_ship = should_ship & diag.map(is_diagram_yes)

    lmm_ok = lmm_st.isin(LMM_UPLOAD_OK)
    expected_keys: set[tuple[str, str]] = set()
    multi_diagram_single_url: list[dict[str, Any]] = []

    for idx, row in working.loc[should_ship & lmm_ok].iterrows():
        key = _identity_key(row)
        if key[0]:
            expected_keys.add(key)
        exp = expected_diagram_count(row)
        if exp >= 2:
            sol = normalize_field(row.get("solution_final")) or normalize_field(
                row.get("solution_with_image")
            )
            n_urls = len(lmm_urls_in_solution_text(sol))
            if n_urls < exp or diagram_placeholder_indices(sol):
                multi_diagram_single_url.append(
                    {
                        "gds_id": normalize_field(row.get("gds_id")) or batch_line_id(row, idx),
                        "question_id": key[0],
                        "version_id": key[1],
                        "expected_diagrams": exp,
                        "urls_in_solution_final": n_urls,
                    }
                )

    missing_from_eng = expected_keys - eng_keys
    if missing_from_eng:
        sample = [{"question_id": q, "version_id": v} for q, v in list(missing_from_eng)[:max_samples]]
        findings.append(
            SanityFinding(
                "lmm_ok_missing_from_eng_final",
                "error",
                "Verified diagram rows with LMM ok are absent from Eng_final",
                count=len(missing_from_eng),
                sample=sample,
            )
        )

    extra_in_eng = eng_keys - expected_keys
    if extra_in_eng:
        sample = [{"question_id": q, "version_id": v} for q, v in list(extra_in_eng)[:max_samples]]
        findings.append(
            SanityFinding(
                "eng_final_extra_rows",
                "warn",
                "Eng_final rows not in verified+LMM-ok working set (may be stale export or stream split)",
                count=len(extra_in_eng),
                sample=sample,
            )
        )

    if multi_diagram_single_url:
        findings.append(
            SanityFinding(
                "multi_diagram_incomplete_lmm",
                "error",
                "Working rows expect 2+ diagrams but solution_final lacks LMM URLs or still has placeholders",
                count=len(multi_diagram_single_url),
                sample=multi_diagram_single_url[:max_samples],
            )
        )

    return findings


def check_wave_artifacts(wdir: Path, eng_path: Path | None, eng_rows: int) -> list[SanityFinding]:
    findings: list[SanityFinding] = []
    if not (wdir / "working.parquet").is_file():
        findings.append(
            SanityFinding("missing_working_parquet", "error", "waves folder has no working.parquet")
        )

    if eng_path is None:
        findings.append(
            SanityFinding("missing_eng_final", "error", f"No {ENG_FINAL_GLOB} under wave directory")
        )
        return findings

    declared = parse_eng_final_declared_count(eng_path.name)
    if declared is not None and declared != eng_rows:
        sec_report = wdir / "secondary_duplicate_copy_report.json"
        if sec_report.is_file() and eng_rows > declared:
            findings.append(
                SanityFinding(
                    "eng_final_filename_row_count",
                    "warn",
                    f"Eng_final filename declares {declared} rows but file has {eng_rows} "
                    "(expected after eng-final-secondary-copy inserts; re-export to refresh basename optional)",
                    count=1,
                )
            )
        else:
            findings.append(
                SanityFinding(
                    "eng_final_filename_row_count",
                    "error",
                    f"Eng_final filename declares {declared} rows but file has {eng_rows}",
                    count=1,
                )
            )

    ck = wdir / "lmm_upload_checkpoint.csv"
    if ck.is_file():
        ck_df = pd.read_csv(ck, low_memory=False)
        if "lmm_upload_status" in ck_df.columns:
            st = ck_df["lmm_upload_status"].astype(str)
            bad = st.isin({"upload_failed", "bulk_create_failed"})
            if bad.any():
                findings.append(
                    SanityFinding(
                        "lmm_checkpoint_failures",
                        "warn",
                        "lmm_upload_checkpoint.csv still has upload_failed / bulk_create_failed rows",
                        count=int(bad.sum()),
                    )
                )

    rs = wdir / "run_status.csv"
    if rs.is_file():
        rs_df = pd.read_csv(rs)
        lmm = rs_df[rs_df["step"].astype(str).eq("lmm")]
        if not lmm.empty:
            last = lmm.iloc[-1]
            if str(last.get("status")) == "partial":
                findings.append(
                    SanityFinding(
                        "lmm_run_partial",
                        "warn",
                        f"Last LMM run_status is partial (n_failed={last.get('n_failed')})",
                    )
                )

    pq = eng_path.with_suffix(".parquet")
    if pq.is_file():
        try:
            pq_df = pd.read_parquet(pq)
            if len(pq_df) != eng_rows:
                findings.append(
                    SanityFinding(
                        "eng_final_csv_parquet_mismatch",
                        "error",
                        f"Eng_final csv rows ({eng_rows}) != parquet rows ({len(pq_df)})",
                    )
                )
        except Exception as exc:  # noqa: BLE001
            findings.append(
                SanityFinding(
                    "eng_final_parquet_read_failed",
                    "warn",
                    f"Could not read Eng_final parquet: {exc}",
                )
            )
    else:
        findings.append(
            SanityFinding(
                "eng_final_parquet_missing",
                "warn",
                "Eng_final parquet sibling missing (csv-only export)",
            )
        )

    return findings


def run_wave_sanity(
    wave_id: str,
    *,
    root: Path | None = None,
    eng_final_path: Path | None = None,
    http_head_sample: int = 0,
    product: str | None = None,
) -> WaveSanityReport:
    from wave_campaign import resolve_product

    root = root or PROD_ROOT
    product = resolve_product(product)
    wdir = wave_dir(root, wave_id, product=product)
    report = WaveSanityReport(
        wave=wave_id,
        generated_at_utc=datetime.now(timezone.utc).isoformat(),
    )

    eng_path = Path(eng_final_path) if eng_final_path else latest_eng_final_csv(wdir)
    working = _load_working(wdir)
    report.working_rows = len(working)

    if eng_path is None or not eng_path.is_file():
        for f in check_wave_artifacts(wdir, None, 0):
            report.add(f)
        return report

    report.eng_final_path = str(eng_path)
    eng = pd.read_csv(eng_path, low_memory=False)
    report.eng_final_rows = len(eng)

    for f in check_wave_artifacts(wdir, eng_path, len(eng)):
        report.add(f)

    for f in validate_eng_final_dataframe(eng):
        report.add(f)

    for f in check_duplicate_lmm_url_within_row(eng):
        report.add(f)
    for f in check_duplicate_content_id_within_row(eng):
        report.add(f)
    for f in check_delivery_text_hygiene(eng):
        report.add(f)

    for f in check_eng_final_stamp_hygiene(wdir, active_csv=eng_path):
        report.add(f)
    for f in check_csv_parquet_delivery_sample_hash(eng_path):
        report.add(f)
    for f in check_working_newer_than_eng_export(wdir, eng_path):
        report.add(f)

    for f in reconcile_eng_final_with_working(eng, working):
        report.add(f)

    baseline = load_classifier_baseline(wdir, keys=eng)
    for f in check_classifier_solution_vs_eng_final(eng, baseline):
        report.add(f)
    for f in check_bot_solution_prose_unchanged_in_eng_final(eng, working):
        report.add(f)
    for f in check_stream_consistency(eng, baseline, eng_path):
        report.add(f)

    placement = load_placement_text(wdir, eng)
    for f in check_placement_urls_vs_eng_final(eng, placement, working):
        report.add(f)

    for f in check_completed_identities_vs_eng(eng, wdir):
        report.add(f)
    for f in check_filter_rejected_not_in_eng(eng, wdir):
        report.add(f)
    for f in check_eng_final_eligibility(eng, working):
        report.add(f)
    for f in check_ingest_plan_row_count(wave_id, len(eng), root):
        report.add(f)

    for f in check_lmm_url_allowlist(eng):
        report.add(f)
    for f in check_content_id_matches_url(eng):
        report.add(f)
    for f in check_duplicate_urls_in_eng_final(eng, working):
        report.add(f)
    for f in check_material_id_and_solution_final_drift(eng, working):
        report.add(f)
    for f in check_diagram_2_placeholder_in_eng_final(eng):
        report.add(f)
    for f in check_diagram2_checkpoint_vs_eng_final(wdir, eng):
        report.add(f)
    for f in check_bare_vs_markdown_urls(eng):
        report.add(f)

    for f in check_placement_vs_bot_prose_drift(working):
        report.add(f)
    for f in check_placeholder_order_and_duplicates(eng, placement):
        report.add(f)
    for f in check_diagram_no_but_url_in_eng(eng, working):
        report.add(f)
    for f in check_solution_length_outliers(eng):
        report.add(f)
    for f in check_latex_heuristic(eng):
        report.add(f)

    for f in check_security_patterns_in_delivery(eng):
        report.add(f)

    for f in check_filename_wave_id(wave_id, report.eng_final_path):
        report.add(f)
    for f in check_single_stream_in_eng_file(eng, report.eng_final_path):
        report.add(f)

    for f in check_shipped_rows_have_artifacts(eng, working):
        report.add(f)

    for f in check_pcm_paths_vs_placement_placeholders(eng, working):
        report.add(f)
    for f in check_missing_placeholder_for_expected_diagrams(working):
        report.add(f)
    for f in check_lmm_publish_vs_eng_final(wdir, eng):
        report.add(f)
    for f in check_completed_vtag_alignment(wdir, eng):
        report.add(f)
    for f in check_bio_pcm_mix_on_shipped(eng, working):
        report.add(f)
    for f in check_placement_fallback_rate(working):
        report.add(f)
    for f in check_lmm_retry_artifact_alignment(eng, working):
        report.add(f)
    for f in check_materialize_fail_parked(wdir):
        report.add(f)
    from secondary_duplicate_delivery import build_primary_index_for_keys, load_secondary_skipped

    sec_primary_index = None
    skipped_sec = load_secondary_skipped(wdir)
    if not skipped_sec.empty:
        sec_keys = skipped_sec["primary_key"].map(normalize_field).tolist()
        sec_primary_index = build_primary_index_for_keys(root, sec_keys)
    for f in check_secondary_duplicate_delivery(wdir, root, primary_index=sec_primary_index):
        report.add(f)
    for f in check_secondary_working_backfill(wdir, root, primary_index=sec_primary_index):
        import os

        os.environ["SVG_PIPELINE_PRODUCT"] = product
        report.add(f)

    prev_n = previous_eng_final_row_count(wdir)
    report.stats = compute_wave_stats(eng, working, previous_eng_row_count=prev_n)
    report.stats["subject_histogram"] = build_subject_histogram(eng, working)
    for f in findings_from_stats(report.stats):
        report.add(f)

    if http_head_sample > 0:
        for f in check_http_head_sample(eng, sample_size=http_head_sample):
            report.add(f)

    return report


def write_wave_sanity_report(report: WaveSanityReport, wdir: Path) -> Path:
    wdir = Path(wdir)
    out = wdir / REPORT_BASENAME
    payload = report_to_dict(report)
    out.write_text(json.dumps(payload, indent=2, ensure_ascii=False), encoding="utf-8")
    return out


def print_report(report: WaveSanityReport, *, verbose: bool = False) -> None:
    from sanity_checks_in_each_WAVE.sanity_report_csv import format_console_report

    print(format_console_report(report, verbose=verbose), flush=True)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Run post-LMM Eng_final sanity for one wave (before prod handoff)."
    )
    parser.add_argument("--wave", required=True, help="e.g. w001")
    parser.add_argument(
        "--root",
        type=Path,
        default=PROD_ROOT,
        help="svg_pipeline_prod root (default: parent of this package)",
    )
    from wave_campaign import CAMPAIGN_DIRS

    parser.add_argument(
        "--product",
        default="jee_mains",
        choices=sorted(CAMPAIGN_DIRS.keys()),
        help="Campaign folder waves_<product> (or SVG_PIPELINE_PRODUCT)",
    )
    parser.add_argument(
        "--eng-final",
        type=Path,
        default=None,
        help="Override Eng_final csv path (default: newest Eng_final_image_*.csv in wave dir)",
    )
    parser.add_argument(
        "--fail-on-warn",
        action="store_true",
        help="Exit 1 on warnings as well as errors",
    )
    parser.add_argument(
        "--http-head-sample",
        type=int,
        default=0,
        help="If >0, HTTP HEAD this many random LMM URLs from Eng_final",
    )
    parser.add_argument(
        "--verbose",
        action="store_true",
        help="Print up to 3 samples per finding on the console (CSV always has samples)",
    )
    args = parser.parse_args(argv)

    from wave_campaign import resolve_product

    from sanity_checks_in_each_WAVE.sanity_report_csv import write_wave_sanity_csv

    product = resolve_product(args.product)

    report = run_wave_sanity(
        args.wave.strip(),
        root=args.root,
        eng_final_path=args.eng_final,
        http_head_sample=int(args.http_head_sample or 0),
        product=product,
    )
    wdir = wave_dir(args.root, args.wave.strip(), product=product)
    csv_path = write_wave_sanity_csv(report, wdir)
    write_wave_sanity_report(report, wdir)
    print_report(report, verbose=args.verbose)
    print(f"  wrote {csv_path}")

    if not report.ok:
        return 1
    if args.fail_on_warn and report.warn_count:
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
