"""Poll Vertex Batch jobs for the wave board (Streamlit live progress)."""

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

from wave_io import PROD_ROOT, utc_iso
from wave_campaign import waves_root_dir


def _load_prod_env() -> None:
    try:
        from dotenv import load_dotenv

        load_dotenv(PROD_ROOT.parent.parent / ".env")
        load_dotenv(PROD_ROOT / ".env")
    except ImportError:
        pass


VERTEX_BATCH_STEPS = frozenset(
    {"classifier", "pcm-svg", "placement", "judge", "retry", "pcm_retry", "judge_retry"}
)
_IN_FLIGHT = frozenset({"submitted", "running"})


def _load_run_status(wdir: Path) -> pd.DataFrame:
    path = wdir / "run_status.csv"
    if not path.is_file():
        return pd.DataFrame()
    try:
        return pd.read_csv(path)
    except Exception:
        return pd.DataFrame()


def _latest_row_for_step(run_status: pd.DataFrame, step: str) -> dict[str, Any]:
    if run_status.empty or "step" not in run_status.columns:
        return {}
    sub = run_status[run_status["step"].astype(str) == step]
    if sub.empty:
        return {}
    return sub.iloc[-1].to_dict()


def write_wave_dir_step_progress(
    wdir: Path,
    *,
    step: str,
    phase: str,
    done: int,
    total: int,
    extra: str = "",
    succeeded: int | None = None,
    failed: int | None = None,
    incomplete: int | None = None,
) -> None:
    path = wdir / "step_progress.json"
    payload: dict[str, Any] = {
        "ts": utc_iso(),
        "step": step,
        "phase": phase,
        "done": int(done),
        "total": int(total),
        "pct": round(100.0 * done / total, 1) if total else 0.0,
        "extra": extra,
        "source": "wave_board_vertex_poll",
    }
    if succeeded is not None:
        payload["succeeded"] = int(succeeded)
    if failed is not None:
        payload["failed"] = int(failed)
    if incomplete is not None:
        payload["incomplete"] = int(incomplete)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")
    tmp.replace(path)


def poll_vertex_job_to_sidecar(wdir: Path, step: str, job_name: str) -> dict[str, Any] | None:
    """Fetch one Vertex Batch job and write step_progress.json. Returns counts or None."""
    job_name = (job_name or "").strip()
    if "batchPredictionJobs" not in job_name:
        return None
    from batch_live import extract_vertex_line_counts, format_live_counts
    from vertex_batch import job_is_done, job_state_token, make_gemini_client

    client = make_gemini_client()
    job = client.batches.get(name=job_name)
    state = str(job_state_token(job) or getattr(job, "state", "") or "")
    counts = extract_vertex_line_counts(job)
    total = int(counts.get("total") or 0)
    processed = int(counts.get("processed") or 0)
    if not total and not processed:
        # Job just queued; keep n_in from run_status if present
        rs = _load_run_status(wdir)
        row = _latest_row_for_step(rs, step)
        try:
            total = int(float(row.get("n_in") or 0))
        except (TypeError, ValueError):
            total = 0
    extra = format_live_counts(state, counts)
    write_wave_dir_step_progress(
        wdir,
        step=step,
        phase="vertex_poll" if not job_is_done(job) else "vertex_done",
        done=processed,
        total=total or processed,
        extra=extra,
        succeeded=int(counts.get("succeeded") or 0),
        failed=int(counts.get("failed") or 0),
        incomplete=int(counts.get("incomplete") or 0),
    )
    return counts


def refresh_vertex_batch_progress(
    root: Path | None = None,
    wave_ids: list[str] | None = None,
) -> list[str]:
    """Poll in-flight Vertex steps for listed waves. Returns human-readable errors."""
    _load_prod_env()
    root = Path(root or PROD_ROOT)
    errors: list[str] = []
    if wave_ids is None:
        waves_dir = waves_root_dir(root)
        wave_ids = sorted(p.name for p in waves_dir.iterdir() if p.is_dir() and p.name.startswith("w"))
    for wave_id in wave_ids:
        wdir = waves_root_dir(root) / wave_id
        if not wdir.is_dir():
            continue
        rs = _load_run_status(wdir)
        for step in VERTEX_BATCH_STEPS:
            row = _latest_row_for_step(rs, step)
            status = str(row.get("status") or "").lower()
            if status not in _IN_FLIGHT:
                continue
            job = str(row.get("job_name") or "").strip()
            if not job:
                continue
            try:
                poll_vertex_job_to_sidecar(wdir, step, job)
            except Exception as exc:
                errors.append(f"{wave_id}/{step}: {exc}")
    return errors


def any_vertex_jobs_in_flight(root: Path | None = None) -> bool:
    root = Path(root or PROD_ROOT)
    waves_dir = waves_root_dir(root)
    if not waves_dir.is_dir():
        return False
    for wdir in waves_dir.iterdir():
        if not wdir.is_dir():
            continue
        rs = _load_run_status(wdir)
        for step in VERTEX_BATCH_STEPS:
            row = _latest_row_for_step(rs, step)
            if str(row.get("status") or "").lower() in _IN_FLIGHT and str(row.get("job_name") or "").strip():
                return True
    return False
