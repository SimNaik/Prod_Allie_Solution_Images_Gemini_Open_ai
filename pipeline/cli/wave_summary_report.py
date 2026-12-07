#!/usr/bin/env python3
"""Per-wave and campaign CSV summaries (ingest → secondary copy)."""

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
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pandas as pd

from gds_schema import is_diagram_yes, normalize_field, title_subject
from subject_map import canonicalize_subject
from judge_parse import effective_verdict, pipeline_status as row_pipeline_status
from secondary_duplicate_delivery import latest_eng_final_csvs_by_stream, load_secondary_skipped
from solution_placement import expected_diagram_count
from wave_delivery_export import LMM_UPLOAD_OK

SUMMARY_FILENAME = "{wave_id}_summary_report.csv"
CAMPAIGN_REPORT = "all_waves_report_1_15.csv"

REPORT_COLUMNS = ("section", "metric", "category", "value", "notes")


def _row(section: str, metric: str, category: str, value: Any, notes: str = "") -> dict[str, Any]:
    return {
        "section": section,
        "metric": metric,
        "category": category,
        "value": value,
        "notes": notes,
    }


def _subject_series(working: pd.DataFrame) -> pd.Series:
    if "subject" in working.columns:
        s = working["subject"].fillna("").astype(str).map(normalize_field)
        if (s != "").any():
            return s.map(lambda x: title_subject(x) or x or "unknown")
    if "subject_raw" in working.columns:
        return working["subject_raw"].fillna("").astype(str).map(
            lambda x: title_subject(canonicalize_subject(x)) or normalize_field(x) or "unknown"
        )
    return pd.Series(["unknown"] * len(working), index=working.index)


def _read_json_stats(wdir: Path, name: str) -> dict:
    path = wdir / name
    if not path.is_file():
        return {}
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except json.JSONDecodeError:
        return {}


def _count_csv(path: Path) -> int:
    if not path.is_file():
        return 0
    return max(0, len(pd.read_csv(path, low_memory=False)))


def _group_counts_csv(path: Path, col: str) -> dict[str, int]:
    if not path.is_file() or not col:
        return {}
    df = pd.read_csv(path, low_memory=False)
    if col not in df.columns:
        return {}
    return df[col].fillna("").astype(str).value_counts().to_dict()


def build_wave_summary_rows(wdir: Path, wave_id: str, waves_root: Path) -> list[dict[str, Any]]:
    wdir = Path(wdir)
    rows: list[dict[str, Any]] = []
    generated = datetime.now(timezone.utc).isoformat()
    rows.append(_row("meta", "generated_at_utc", "", generated, ""))
    rows.append(_row("meta", "wave_id", "", wave_id, ""))

    plan_path = waves_root_dir(waves_root) / "ingest_plan.json"
    expected_ingest = ""
    stream_plan = ""
    if plan_path.is_file():
        plan = json.loads(plan_path.read_text(encoding="utf-8"))
        stream_plan = normalize_field(plan.get("stream"))
        wconf = (plan.get("waves") or {}).get(wave_id) or {}
        expected_ingest = wconf.get("expected_rows", "")

    wp = wdir / "working.parquet"
    if not wp.is_file():
        rows.append(_row("ingest", "error", "", "missing working.parquet", ""))
        return rows

    working = pd.read_parquet(wp)
    role = working.get("duplicate_mapping_role", pd.Series("", index=working.index)).astype(str)
    primary_mask = ~role.eq("secondary_shipped")
    primary = working.loc[primary_mask].copy()
    secondaries_in_working = int((~primary_mask).sum())

    stream = normalize_field(primary["stream"].iloc[0]) if len(primary) and "stream" in primary.columns else stream_plan
    rows.append(_row("ingest", "stream", "", stream, f"plan_stream={stream_plan}"))
    rows.append(_row("ingest", "expected_rows_ingest_plan", "", expected_ingest, ""))
    rows.append(_row("ingest", "working_rows_primary_pipeline", "", len(primary), "excludes secondary_shipped backfill"))
    rows.append(_row("ingest", "working_rows_secondary_shipped", "", secondaries_in_working, "after eng-final-secondary-copy"))

    subj = _subject_series(primary)
    for subject, n in subj.value_counts().sort_index().items():
        rows.append(_row("ingest_subjects", "row_count", str(subject), int(n), "primary pipeline rows only"))

    diag = primary.get("diagram_required", pd.Series("", index=primary.index))
    n_yes = int(sum(1 for v in diag if is_diagram_yes(v)))
    n_no = int(diag.fillna("").astype(str).str.lower().isin({"no", "n"}).sum())
    n_other = len(primary) - n_yes - n_no
    rows.append(_row("classifier_diagram", "diagram_yes", "", n_yes, ""))
    rows.append(_row("classifier_diagram", "diagram_no", "", n_no, ""))
    rows.append(_row("classifier_diagram", "diagram_other_or_pending", "", n_other, "error/empty classifier flag"))

    yes_mask = diag.map(is_diagram_yes)
    for subject, n in subj.loc[yes_mask].value_counts().sort_index().items():
        rows.append(
            _row(
                "classifier_diagram_by_subject",
                "diagram_yes",
                str(subject),
                int(n),
                "primary rows; classifier diagram_required=yes",
            )
        )

    sec_skip = wdir / "secondary_mapping_skipped.csv"
    n_sec_ingest = _count_csv(sec_skip)
    rows.append(_row("ingest_discard", "secondary_skipped_at_ingest", "", n_sec_ingest, "secondary_mapping_skipped.csv"))

    rej = wdir / "ingest_rejections.csv"
    for err, n in sorted(_group_counts_csv(rej, "error_class").items(), key=lambda x: -x[1]):
        if err == "secondary_duplicate_mapping":
            continue
        rows.append(_row("ingest_discard", "ingest_rejection", err or "(empty)", int(n), "ingest_rejections.csv"))

    for err, n in sorted(_group_counts_csv(wdir / "dead_letter.csv", "step").items(), key=lambda x: -x[1]):
        rows.append(_row("ingest_discard", "dead_letter", err or "(empty)", int(n), ""))

    rows.append(_row("ingest_discard", "duplicates_csv_rows", "", _count_csv(wdir / "duplicates.csv"), ""))
    rows.append(
        _row("ingest_discard", "filter_rejected_identities", "", _count_csv(wdir / "filter_rejected_identities.csv"), "")
    )

    diag_yes = primary.loc[diag.map(is_diagram_yes)]
    first_pass = 0
    final_pass = 0
    first_fail = 0
    for _, row in diag_yes.iterrows():
        v1 = normalize_field(row.get("tech_judge_overall_verdict")).lower()
        vf = effective_verdict(row).lower()
        if v1 == "pass":
            first_pass += 1
        elif v1 == "fail":
            first_fail += 1
        if vf == "pass":
            final_pass += 1
    rows.append(_row("judge", "first_pass", "diagram_yes", first_pass, "tech_judge_overall_verdict"))
    rows.append(_row("judge", "first_fail", "diagram_yes", first_fail, ""))
    rows.append(_row("judge", "final_pass", "diagram_yes", final_pass, "effective_verdict incl. retry"))
    rows.append(_row("judge", "final_fail_or_unparsed", "diagram_yes", len(diag_yes) - final_pass, ""))

    ps = primary.apply(row_pipeline_status, axis=1).astype(str)
    for st, n in ps.value_counts().head(15).items():
        rows.append(_row("pipeline_status", "count", st, int(n), "primary rows"))

    sec_rep = _read_json_stats(wdir, "secondary_duplicate_copy_report.json")
    st = sec_rep.get("stats") or {}
    ws = sec_rep.get("working_stats") or {}
    rows.append(_row("secondary_copy", "secondaries_in_wave_list", "", st.get("secondaries_in_wave", n_sec_ingest), ""))
    rows.append(_row("secondary_copy", "eng_inserted", "", st.get("inserted", 0), ""))
    rows.append(_row("secondary_copy", "eng_replaced", "", st.get("replaced", 0), ""))
    rows.append(_row("secondary_copy", "eng_already_ok", "", st.get("already_ok", 0), ""))
    rows.append(_row("secondary_copy", "primary_missing_not_copied", "", st.get("primary_missing", 0), "primary not in any Eng_final"))
    rows.append(_row("secondary_copy", "working_backfill_inserted", "", ws.get("working_inserted", 0), ""))
    rows.append(_row("secondary_copy", "working_backfill_replaced", "", ws.get("working_replaced", 0), ""))
    rows.append(
        _row(
            "secondary_copy",
            "primary_not_shippable",
            "",
            ws.get("primary_not_shippable", 0),
            "judge/LMM fail or primary absent from campaign",
        )
    )

    audit = _read_json_stats(wdir, "secondary_copy_audit_summary.json")
    for reason, n in (audit.get("primary_missing_reason_counts") or {}).items():
        rows.append(_row("secondary_copy_missing_reason", "count", reason, int(n), "run audit_secondary_wave.py"))

    d1 = d2 = d0 = 0
    zero_path_by_subject_status: Counter[tuple[str, str]] = Counter()
    for idx, row in diag_yes.iterrows():
        exp = expected_diagram_count(row)
        if exp >= 2:
            d2 += 1
        elif exp == 1:
            d1 += 1
        else:
            d0 += 1
            subject = str(subj.loc[idx]) if idx in subj.index else "unknown"
            status = normalize_field(row_pipeline_status(row) or row.get("pipeline_status")) or "unknown"
            zero_path_by_subject_status[(subject, status)] += 1
    d0_notes = "classifier yes but no pcm/bio diagram paths on working row"
    if zero_path_by_subject_status:
        parts = [
            f"{subj}/{stat}×{n}" if n > 1 else f"{subj}/{stat}"
            for (subj, stat), n in sorted(zero_path_by_subject_status.items())
        ]
        d0_notes = f"{'; '.join(parts)} — {d0_notes}"
    rows.append(_row("diagrams", "expected_one_diagram", "diagram_yes", d1, "from pcm/bio paths"))
    rows.append(_row("diagrams", "expected_two_diagrams", "diagram_yes", d2, ""))
    rows.append(_row("diagrams", "expected_zero_diagram_paths", "diagram_yes", d0, d0_notes))

    lmm = diag_yes.get("lmm_upload_status", pd.Series("", index=diag_yes.index)).astype(str)
    for status, n in lmm.value_counts().items():
        ok = "LMM_OK" if status in LMM_UPLOAD_OK else "other"
        rows.append(_row("lmm", "upload_status", f"{status} ({ok})", int(n), "diagram_yes rows"))

    d2_ck = wdir / "lmm_diagram2_checkpoint.csv"
    if d2_ck.is_file():
        d2df = pd.read_csv(d2_ck, low_memory=False)
        if "lmm_diagram2_upload_status" in d2df.columns:
            for status, n in d2df["lmm_diagram2_upload_status"].astype(str).value_counts().items():
                rows.append(_row("lmm_diagram2", "upload_status", status, int(n), ""))

    eng_n = 0
    for path in latest_eng_final_csvs_by_stream(wdir).values():
        eng_n += len(pd.read_csv(path, usecols=["question_id"], low_memory=False))
    rows.append(_row("delivery", "eng_final_rows_latest_exports", "", eng_n, "sum per stream file"))
    sanity_csv = wdir / f"{wave_id}_wave_sanity.csv"
    legacy_csv = wdir / f"{wave_id}_sanity_findings.csv"
    sanity_path = sanity_csv if sanity_csv.is_file() else legacy_csv if legacy_csv.is_file() else None
    if sanity_path is not None:
        try:
            sdf = pd.read_csv(sanity_path)
            meta = sdf[sdf["section"].astype(str).eq("meta")]
            status_row = meta[meta["code"].astype(str).eq("status")]
            status = str(status_row.iloc[0]["message"]) if len(status_row) else ""
            err_row = meta[meta["code"].astype(str).eq("error_findings")]
            warn_row = meta[meta["code"].astype(str).eq("warn_findings")]
            note = f"errors={err_row.iloc[0]['message'] if len(err_row) else ''} warns={warn_row.iloc[0]['message'] if len(warn_row) else ''}"
            rows.append(_row("delivery", "wave_sanity_ok", "", status or "", note))
            rows.append(
                _row(
                    "delivery",
                    "wave_sanity_csv",
                    "",
                    sanity_path.name,
                    "section=finding rows in spreadsheet",
                )
            )
        except Exception:
            rows.append(_row("delivery", "wave_sanity_ok", "", "", f"{sanity_path.name} unreadable"))
    else:
        rows.append(_row("delivery", "wave_sanity_ok", "", "", "run wave-sanity first"))

    return rows


def write_wave_summary_report(wdir: Path, wave_id: str, waves_root: Path | None = None) -> Path:
    waves_root = Path(waves_root or _repo_root.REPO_ROOT)
    wdir = Path(wdir)
    rows = build_wave_summary_rows(wdir, wave_id, waves_root)
    out = wdir / SUMMARY_FILENAME.format(wave_id=wave_id)
    pd.DataFrame(rows, columns=list(REPORT_COLUMNS)).to_csv(out, index=False)
    return out


def write_campaign_summary_report(
    waves_root: Path,
    wave_ids: list[str],
    *,
    out_name: str = CAMPAIGN_REPORT,
) -> Path:
    waves_root = Path(waves_root)
    parts: list[pd.DataFrame] = []
    for wid in wave_ids:
        wdir = waves_waves_root_dir(root) / wid
        if not (wdir / "working.parquet").is_file():
            continue
        try:
            rows = build_wave_summary_rows(wdir, wid, waves_root)
        except Exception as exc:
            rows = [
                _row("meta", "wave_id", "", wid, ""),
                _row("error", "build_failed", "", str(exc)[:200], ""),
            ]
        df = pd.DataFrame(rows, columns=list(REPORT_COLUMNS))
        df.insert(0, "wave_id", wid)
        parts.append(df)
    if not parts:
        raise FileNotFoundError("no wave summaries to merge")
    out = waves_waves_root_dir(root) / out_name
    pd.concat(parts, ignore_index=True).to_csv(out, index=False)
    return out


def default_campaign_wave_ids(waves_root: Path) -> list[str]:
    wdir = waves_root_dir(waves_root)
    ids = sorted(p.name for p in wdir.iterdir() if p.is_dir() and p.name.startswith("w"))
    plan_path = wdir / "ingest_plan.json"
    if plan_path.is_file():
        plan = json.loads(plan_path.read_text(encoding="utf-8"))
        plan_ids = list((plan.get("waves") or {}).keys())
        ordered = [w for w in plan_ids if w in ids]
        extra = [w for w in ids if w not in ordered]
        return ordered + extra
    return ids


def main(argv: list[str] | None = None) -> int:
    import argparse

    p = argparse.ArgumentParser(description="Write per-wave and/or campaign summary CSV")
    p.add_argument("--wave", default="", help="Single wave e.g. w001")
    p.add_argument("--waves", default="", help="Comma list for campaign report")
    p.add_argument("--campaign-only", action="store_true", help="Only write all_waves_report_1_15.csv")
    p.add_argument("--root", type=Path, default=_repo_root.REPO_ROOT)
    args = p.parse_args(argv)
    root = args.root
    if args.campaign_only or args.waves:
        raw = args.waves or ",".join(default_campaign_wave_ids(root))
        ids = [w.strip() for w in raw.split(",") if w.strip()]
        out = write_campaign_summary_report(root, ids)
        print(f"wrote {out}")
    if args.wave and not args.campaign_only:
        wid = args.wave.strip()
        path = write_wave_summary_report(waves_root_dir(root) / wid, wid, root)
        print(f"wrote {path}")
    elif not args.waves and not args.campaign_only and args.wave:
        pass
    elif not args.wave and not args.waves and not args.campaign_only:
        p.error("pass --wave and/or --waves")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
