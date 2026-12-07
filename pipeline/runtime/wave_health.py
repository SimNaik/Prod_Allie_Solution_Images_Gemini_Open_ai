"""Wave-level health checks for PCM judge / retry (no network)."""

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

from batch_stages import pcm_yes_mask
from gds_schema import normalize_field
from solution_placement import is_pcm_row
from solution_png_export import load_pcm_diagram_png_paths
from skip_ok import work_frame


def _verd(series: pd.Series) -> pd.Series:
    return series.astype(str).str.strip().str.lower()


def assess_retry_track(df: pd.DataFrame) -> dict[str, Any]:
    """PCM Yes rows: is the wave complete through judge + retry (re-judge)?"""
    pcm = df[pcm_yes_mask(df) & df.apply(is_pcm_row, axis=1)]
    n_pcm = len(pcm)
    out: dict[str, Any] = {
        "n_pcm_yes": n_pcm,
        "judge_ok": 0,
        "judge_pass": 0,
        "judge_fail": 0,
        "judge_error": 0,
        "judge_pending": 0,
        "fail_needs_retry": 0,
        "pcm_retry_svg_ok": 0,
        "retry_png_ok": 0,
        "retry_png_missing": 0,
        "rejudge_ok": 0,
        "rejudge_pending": 0,
        "materialize_retry_errors": [],
        "sample_ids": {},
        "complete": False,
    }
    if n_pcm == 0:
        out["complete"] = True
        return out

    jstat = pcm.get("judge_batch_status", pd.Series("", index=pcm.index)).astype(str)
    out["judge_ok"] = int((jstat == "ok").sum())
    v = _verd(pcm.get("tech_judge_overall_verdict", pd.Series("", index=pcm.index)))
    out["judge_pass"] = int((v == "pass").sum())
    out["judge_fail"] = int((v == "fail").sum())
    out["judge_error"] = int(v.str.startswith("error").sum())
    out["judge_pending"] = n_pcm - out["judge_ok"]

    fails = pcm[v == "fail"]
    out["fail_needs_retry"] = len(fails)
    if len(fails):
        pr = fails.get("pcm_retry_batch_status", pd.Series("", index=fails.index)).astype(str)
        out["pcm_retry_svg_ok"] = int((pr == "ok").sum())
        retry_paths = fails.apply(
            lambda r: bool(load_pcm_diagram_png_paths(r.get("pcm_diagram_paths_retry"))), axis=1
        )
        out["retry_png_ok"] = int(retry_paths.sum())
        out["retry_png_missing"] = int((~retry_paths).sum())
        af = _verd(fails.get("tech_judge_overall_verdict_after_retry", pd.Series("", index=fails.index)))
        out["rejudge_ok"] = int(af.isin(["pass", "fail"]).sum())
        out["rejudge_pending"] = int((~af.isin(["pass", "fail"])).sum())
        err_col = fails.get("pcm_materialize_error", pd.Series("", index=fails.index))
        err_msgs = [normalize_field(x) for x in err_col if normalize_field(x)]
        if err_msgs:
            from collections import Counter

            top = Counter(err_msgs).most_common(3)
            out["materialize_retry_errors"] = [f"{n}× {msg[:120]}" for msg, n in top]

        if out["retry_png_missing"]:
            bad = fails[~retry_paths].head(1)
            if len(bad):
                r = bad.iloc[0]
                out["sample_ids"]["retry_png_missing"] = (
                    f"{r.get('question_id')}__{r.get('version_id')}"
                )

    if out["judge_error"]:
        err_rows = pcm[v.str.startswith("error")]
        if len(err_rows):
            r = err_rows.iloc[0]
            out["sample_ids"]["judge_error"] = f"{r.get('question_id')}__{r.get('version_id')}"

    out["complete"] = (
        out["judge_pending"] == 0
        and out["judge_error"] == 0
        and out["rejudge_pending"] == 0
        and out["retry_png_missing"] == 0
    )
    return out


def format_retry_track_report(wave_id: str, summary: dict[str, Any]) -> str:
    lines = [
        f"retry track ({wave_id}): "
        + ("COMPLETE" if summary["complete"] else "INCOMPLETE"),
        f"  PCM Yes: {summary['n_pcm_yes']}",
        f"  judge: ok={summary['judge_ok']} pass={summary['judge_pass']} "
        f"fail={summary['judge_fail']} error={summary['judge_error']} pending={summary['judge_pending']}",
    ]
    if summary["fail_needs_retry"]:
        lines.append(
            f"  first-judge fails: {summary['fail_needs_retry']} | "
            f"pcm_retry svg ok={summary['pcm_retry_svg_ok']} | "
            f"retry PNG ok={summary['retry_png_ok']} missing={summary['retry_png_missing']} | "
            f"re-judge done={summary['rejudge_ok']} pending={summary['rejudge_pending']}"
        )
    for item in summary.get("materialize_retry_errors") or []:
        lines.append(f"  materialize (retry): {item}")
    for kind, ident in (summary.get("sample_ids") or {}).items():
        lines.append(f"  sample {kind}: {ident}")
    if not summary["complete"]:
        work = summary.get("_work_retry_count")
        if work is not None:
            lines.append(f"  rows still in retry work_frame: {work}")
        lines.append(
            "  fix: ensure `playwright install chromium` works, then "
            f"`python wave_runner.py retry --wave {wave_id}` (one terminal; no duplicate runs)"
        )
        if summary["judge_pending"] or summary["judge_error"]:
            lines.append(
                f"  judge first: `python wave_runner.py judge --wave {wave_id}` "
                "(then retry; do not use `&&` if judge may be partial)"
            )
    return "\n".join(lines)


def retry_track_report(wave_id: str, df: pd.DataFrame) -> str:
    summary = assess_retry_track(df)
    summary["_work_retry_count"] = len(work_frame(df, "retry", force=False))
    return format_retry_track_report(wave_id, summary)
