"""Wave directories, working parquet, run_status, dead letters, JSON logs."""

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
import os
import re
import threading
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pandas as pd

PROD_ROOT = _repo_root.REPO_ROOT
WAVE_ID_RE = re.compile(r"^[a-z0-9][a-z0-9_-]{0,63}$")

RUN_STATUS_COLUMNS = [
    "run_id",
    "wave_id",
    "step",
    "t_start",
    "t_end",
    "status",
    "n_in",
    "n_ok",
    "n_failed",
    "n_skipped",
    "n_retried",
    "job_name",
    "dry_run",
    "error",
    "extra",
    "track",
]


def utc_stamp() -> str:
    return datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")


def utc_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def validate_wave_id(wave_id: str) -> str:
    wave_id = (wave_id or "").strip().lower()
    if not WAVE_ID_RE.match(wave_id):
        raise SystemExit("Invalid --wave (use w001 style: lowercase letters, digits, _-)")
    # Common typo: w0010 / w0016 → w010 / w016 (canonical w + 3-digit wave number).
    m = re.fullmatch(r"w(\d+)", wave_id)
    if m:
        canonical = f"w{int(m.group(1)):03d}"
        if canonical != wave_id:
            print(f"[wave] normalized --wave {wave_id!r} → {canonical!r}")
        wave_id = canonical
    return wave_id


def wave_dir(root: Path, wave_id: str, product: str | None = None) -> Path:
    from wave_campaign import waves_root_dir

    path = waves_root_dir(root, product) / validate_wave_id(wave_id)
    path.mkdir(parents=True, exist_ok=True)
    (path / "images").mkdir(exist_ok=True)
    (path / "batch_jobs").mkdir(exist_ok=True)
    return path


def working_path(wdir: Path) -> Path:
    return wdir / "working.parquet"


def load_working(wdir: Path) -> pd.DataFrame:
    path = working_path(wdir)
    if not path.is_file():
        raise SystemExit(f"Missing {path}. Run ingest first.")
    return pd.read_parquet(path)


def save_working(df: pd.DataFrame, wdir: Path, *, write_csv: bool = False) -> Path:
    path = working_path(wdir)
    out = df.copy()
    for col in out.columns:
        if out[col].dtype == object:
            out[col] = out[col].map(lambda v: "" if v is None or (isinstance(v, float) and pd.isna(v)) else v)
            try:
                out[col] = out[col].astype(str)
            except Exception:
                pass
    out.to_parquet(path, index=False)
    if write_csv:
        out.to_csv(wdir / "working.csv", index=False)
    return path


def mark_open_run_status(wdir: Path, *, status: str = "interrupted") -> int:
    """Close run_status rows left as running with no t_end (crash / SIGTERM)."""
    path = Path(wdir) / "run_status.csv"
    if not path.is_file():
        return 0
    df = pd.read_csv(path, dtype=str, keep_default_na=False)
    if df.empty or "status" not in df.columns:
        return 0
    end = df["t_end"].fillna("").astype(str) if "t_end" in df.columns else pd.Series([""] * len(df))
    mask = df["status"].astype(str).eq("running") & end.isin({"", "nan", "None"})
    n = int(mask.sum())
    if not n:
        return 0
    df.loc[mask, "status"] = status
    if "t_end" not in df.columns:
        df["t_end"] = ""
    df.loc[mask, "t_end"] = utc_iso()
    df.to_csv(path, index=False)
    return n


def append_run_status(wdir: Path, row: dict[str, Any]) -> None:
    path = wdir / "run_status.csv"
    record = {col: row.get(col, "") for col in RUN_STATUS_COLUMNS}
    df = pd.DataFrame([record])
    if path.is_file():
        df = pd.concat([pd.read_csv(path), df], ignore_index=True)
    df.to_csv(path, index=False)


def append_dead_letter(wdir: Path, rows: list[dict[str, Any]]) -> None:
    if not rows:
        return
    path = wdir / "dead_letter.csv"
    df = pd.DataFrame(rows)
    if path.is_file():
        df = pd.concat([pd.read_csv(path), df], ignore_index=True)
    df.to_csv(path, index=False)


def log_event(log_path: Path, payload: dict[str, Any]) -> None:
    log_path.parent.mkdir(parents=True, exist_ok=True)
    line = json.dumps({"ts": utc_iso(), **payload}, ensure_ascii=False)
    with log_path.open("a", encoding="utf-8") as fh:
        fh.write(line + "\n")


def load_diagram_gcs_map(path: Path | str) -> dict[str, str]:
    path = Path(path)
    if not path.is_file():
        return {}
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except json.JSONDecodeError:
        return {}
    if not isinstance(raw, dict):
        return {}
    return {str(k): str(v) for k, v in raw.items() if k and v}


def save_diagram_gcs_map(path: Path | str, mapping: dict[str, str]) -> Path:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(mapping, ensure_ascii=False), encoding="utf-8")
    return path


def merge_diagram_gcs_map(path: Path | str, extra: dict[str, str]) -> dict[str, str]:
    """Write extra local→gs:// keys on top of the existing map so retry URIs win."""
    mapping = load_diagram_gcs_map(path)
    for key, uri in (extra or {}).items():
        if key and uri:
            mapping[str(key)] = str(uri)
    save_diagram_gcs_map(path, mapping)
    return mapping


OVERLAP_STATE_NAME = "overlap_state.json"


def load_overlap_state(wdir: Path | str) -> dict[str, Any]:
    path = Path(wdir) / OVERLAP_STATE_NAME
    if not path.is_file():
        return {}
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return {}
    return raw if isinstance(raw, dict) else {}


def write_overlap_state(wdir: Path | str, **payload: Any) -> Path:
    path = Path(wdir) / OVERLAP_STATE_NAME
    cur = load_overlap_state(wdir)
    cur.update(payload)
    cur["ts"] = utc_iso()
    path.write_text(json.dumps(cur, ensure_ascii=False), encoding="utf-8")
    return path


BIO_TURN_HOLD_MARKS = ("other_wave_inflight", "token_limit_held")


def is_bio_turn_hold(text: str) -> bool:
    """Bio shards not created only because another wave or the org token queue is busy."""
    low = str(text or "").lower()
    return any(mark in low for mark in BIO_TURN_HOLD_MARKS)


def set_wave_gcs_prefix(wave_id: str, product: str | None = None) -> str:
    """Set ``BATCH_GCS_PREFIX`` to ``{campaign_gcs_root}/{wave_id}`` for Vertex/OpenAI uploads."""
    from wave_campaign import batch_gcs_campaign_root, resolve_product

    prod = resolve_product(product)
    base = batch_gcs_campaign_root(prod)
    if base.endswith(f"/{wave_id}") or base == wave_id:
        prefix = base
    else:
        prefix = f"{base}/{wave_id}"
    os.environ["BATCH_GCS_PREFIX"] = prefix
    return prefix


_PROGRESS_LOCK = threading.Lock()


def write_step_progress(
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
    path = Path((os.getenv("WAVE_STEP_PROGRESS") or "").strip())
    if not path.name:
        return
    payload = {
        "ts": utc_iso(),
        "step": step,
        "phase": phase,
        "done": int(done),
        "total": int(total),
        "pct": round(100.0 * done / total, 1) if total else 0.0,
        "extra": extra,
    }
    if succeeded is not None:
        payload["succeeded"] = int(succeeded)
    if failed is not None:
        payload["failed"] = int(failed)
    if incomplete is not None:
        payload["incomplete"] = int(incomplete)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    with _PROGRESS_LOCK:
        tmp.write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")
        tmp.replace(path)


def write_heartbeat(*, step: str, phase: str = "", extra: str = "") -> None:
    """Prove the wave_runner process is still alive. Board treats a stale file as STOPPED."""
    path = Path((os.getenv("WAVE_HEARTBEAT") or "").strip())
    if not path.name:
        return
    payload = {
        "ts": utc_iso(),
        "pid": os.getpid(),
        "step": step,
        "phase": phase,
        "extra": extra[:300],
    }
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    with _PROGRESS_LOCK:
        tmp.write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")
        tmp.replace(path)
