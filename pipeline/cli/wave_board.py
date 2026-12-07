#!/usr/bin/env python3
"""Manager-facing live board for one production wave.

Reads waves/<wave_id>/ parquet + CSVs. Polls Vertex Batch for in-flight steps when live
refresh is enabled (same line counts as the GCP console). Does not call ClickHouse or LMM.

  streamlit run wave_board.py
"""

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
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import streamlit as st

PROD_ROOT = _repo_root.REPO_ROOT
if str(PROD_ROOT) not in sys.path:
    sys.path.insert(0, str(PROD_ROOT))

from gds_schema import IDENTITY_SEP, batch_line_id, normalize_field  # noqa: E402
from solution_placement import PCM_SUBJECTS  # noqa: E402
from board_batch_poll import refresh_vertex_batch_progress  # noqa: E402
from wave_io import is_bio_turn_hold  # noqa: E402
from pipeline_failure_export import (  # noqa: E402
    NON_WORKING_FAILURE_PARQUET,
    frame_pipeline_failures,
    load_non_working_failure_parquet,
    write_non_working_failure_export,
)
from wave_campaign import CAMPAIGN_DIRS, waves_root_dir  # noqa: E402

BOARD_AUTO_REFRESH_S = 30
# Sidebar stream picker: label → wave_campaign product key
BOARD_CAMPAIGN_STREAMS: tuple[tuple[str, str], ...] = (
    ("JEE Mains", "jee_mains"),
    ("Pre Medical", "pre_medical"),
    ("PNCF Prenurture", "pncf"),
)
# Longer TTL: during materialize many waves touch working.parquet; 45s forced full rescans.
BOARD_PARQUET_CACHE_TTL = 300
VERTEX_POLL_MIN_INTERVAL_S = 25

# Slim reads for all-waves sidebar/campaign table (skip multi-MB OCR/solution text per wave).
WORKING_PIPELINE_STATUS_COLUMNS: tuple[str, ...] = (
    "question_id",
    "version_id",
    "subject",
    "stream",
    "diagram_required",
    "tech_judge_overall_verdict",
    "tech_judge_overall_verdict_after_retry",
    "judge_batch_status",
    "pcm_materialize_error",
    "pcm_svg_batch_status",
    "placement_batch_status",
    "pcm_retry_batch_status",
    "pipeline_status",
    "question_image_gcs_uri",
    "pcm_diagram_paths",
    "pcm_diagram_paths_retry",
    "bio_image_batch_status",
    "gpt_image_path",
    "gpt_image_gcs_uri",
    "gpt_image_path_retry",
    "gpt_image_gcs_uri_retry",
)

EMPTY = {"", "nan", "none", "n/a", "NaN", "None"}
YES = {"yes", "y"}
NO = {"no", "n"}
PASS = {"pass"}
FAIL = {"fail"}
LMM_OK = {"uploaded", "uploaded_png_only", "ok", "complete", "completed"}

STEP_ORDER = [
    "ingest",
    "images",
    "classifier",
    "pcm-svg",
    "bio-image",
    "materialize",
    "placement",
    "judge",
    "retry",
    "finalize",
    "lmm",
]
STEP_SHORT = {
    "ingest": "Ingest",
    "images": "Images",
    "classifier": "Classifier",
    "pcm-svg": "PCM SVG",
    "bio-image": "Bio",
    "materialize": "PNG",
    "placement": "Place",
    "judge": "Judge",
    "retry": "Retry",
    "finalize": "Final",
    "lmm": "LMM",
}
TRACK_SHARED = ("ingest", "images", "classifier")
TRACK_PCM = ("pcm-svg", "materialize", "placement", "judge", "retry", "finalize", "lmm")
TRACK_BIO_AFTER = ("placement", "judge", "retry", "finalize", "lmm")
STEP_EXPLAIN = {
    "ingest": "pulls this wave's ClickHouse rows into working.parquet and records unpack failures as dead letters",
    "images": "downloads question PNGs from S3 and uploads them to the GCS bucket so later Gemini jobs can use gs:// URIs",
    "classifier": "Vertex Batch: Yes/No whether a solution diagram is needed",
    "pcm-svg": "Vertex Batch: generate SVG diagrams for Physics / Chemistry / Maths Yes rows",
    "bio-image": "OpenAI: upload question PNGs then generation. Held shards are sent in the background while PCM runs; Bio collect is the last step of `run`. Placement→LMM is the later `bio` command.",
    "materialize": "rasterise SVG/PNG diagrams and put diagram files on GCS",
    "placement": "insert <diagram_…> tags into the solution text. First overlap pass is PCM; Bio placement is a later run.",
    "judge": "Vertex Batch first-pass technical judge (Pass/Fail). First overlap pass is PCM only.",
    "retry": "repair Fail rows and judge again. Overlap tail is PCM Fail; Bio retry is after Bio judge.",
    "finalize": "write pipeline_status. Overlap finalize stamps Bio as pending until you place/judge Bio.",
    "lmm": "upload verified PNGs. Overlap LMM is PCM only. Run lmm again after Bio judge.",
}

# Servable ClickHouse slice this campaign is walking. Board does not query CH.
CAMPAIGN_TARGET_ROWS = 778_000
# Classifier Yes share we treat as "normal" until first waves give a baseline.
EXPECTED_YES_PCT = 25.0
EXPECTED_YES_BAND = (15.0, 40.0)


def _parse_ts(value) -> datetime | None:
    text = str(value or "").strip()
    if not text or text.lower() in {"nan", "none", "nat"}:
        return None
    try:
        return datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        return None


def _jsonl_line_count(path: Path) -> int | None:
    if not path.is_file():
        return None
    sidecar = path.with_name(path.name + ".audit.json")
    if sidecar.is_file():
        try:
            payload = json.loads(sidecar.read_text(encoding="utf-8"))
            n = int(payload.get("lines") or 0)
            if n:
                return n
        except Exception:
            pass
    n = 0
    with path.open(encoding="utf-8", errors="replace") as fh:
        for line in fh:
            if line.strip():
                n += 1
    return n


def vertex_batch_call_note(wdir: Path | None, live_step: str) -> tuple[str, str]:
    """Caption under the timeline: first Batch job vs Vertex retry_1. Not painted on the yellow cell.

    Returns (kind, markdown) where kind is 'retry' | 'first' | ''.
    """
    if not wdir or live_step not in STEP_BATCH_DIR:
        return "", ""
    stage_dir = wdir / "batch_jobs" / STEP_BATCH_DIR[live_step]
    if not stage_dir.is_dir():
        return "", ""
    retries = sorted(
        p for p in stage_dir.glob("input_retry_*.jsonl") if p.is_file() and ".audit." not in p.name
    )
    short = STEP_SHORT.get(live_step, live_step)
    vendor = "OpenAI" if live_step == "bio-image" else "Vertex"
    if retries:
        latest = retries[-1]
        n = _jsonl_line_count(latest) or 0
        attempt = latest.stem.replace("input_retry_", "").split("_")[0] or "1"
        return (
            "retry",
            f"**{vendor} auto-retry is happening now** for **{short}** — not a second full wave. "
            f"This is `retry_{attempt}`: **{n:,}** identities (`question_id`__`version_id`) that "
            f"failed or were missing on the first Batch job. File: `{latest.relative_to(wdir)}`. "
            "The yellow cell above stays the same step on purpose. Cap is **1** (same as Gemini).",
        )
    if live_step == "bio-image" and openai_job_failed(wdir):
        oai = load_openai_job(wdir)
        err = str(oai.get("error") or oai.get("status") or "failed")
        bid = str(oai.get("batch_id") or "")
        return (
            "failed",
            f"**OpenAI Bio Batch FAILED** — not in progress. `{bid}`: {err} "
            "Re-run `bio-image` after the org token queue is free.",
        )
    first_files = sorted(
        p
        for p in stage_dir.glob("input*.jsonl")
        if p.is_file() and ".audit." not in p.name and "retry" not in p.name
    )
    if first_files:
        first = first_files[0]
        n = sum(_jsonl_line_count(p) or 0 for p in first_files)
        return (
            "first",
            f"**First Batch job** for **{short}** ({first.name}"
            + (f" + {len(first_files) - 1} more shards" if len(first_files) > 1 else "")
            + f", **{n:,}** lines). "
            f"{vendor} `retry_1` has not started. It only appears after this job finishes if some ids fail.",
        )
    return "", ""


def fmt_duration(seconds: float | None) -> str:
    if seconds is None or (isinstance(seconds, float) and pd.isna(seconds)) or seconds < 0:
        return "—"
    seconds = float(seconds)
    if seconds < 60:
        return f"{seconds:.0f}s"
    mins, sec = divmod(int(seconds), 60)
    if mins < 60:
        return f"{mins}m {sec:02d}s"
    hours, mins = divmod(mins, 60)
    return f"{hours}h {mins:02d}m"


def bio_row_waiting_turn(row) -> bool:
    """Bio submit held for another wave / org queue. Older runs wrote these as `failed`."""
    get = row.get if hasattr(row, "get") else (lambda k, d=None: d)
    if str(get("step", "") or "") != "bio-image":
        return False
    status = str(get("status", "") or "").lower()
    if status == "held":
        return True
    if status not in {"failed", "partial"}:
        return False
    return is_bio_turn_hold(f"{get('error', '') or ''} {get('extra', '') or ''}")


BIO_WAITING_TURN_MD = (
    "**Bio waiting its turn.** Not a failure. Another wave's Bio is still at OpenAI "
    "(or the org token queue is full), so this wave did not create its batches yet. "
    "A background sender in this same `run` submits them as soon as OpenAI has room; "
    "PCM does not wait. No action needed."
)


_STEP_NOOP_DONE = frozenset({"skipped_all_ok", "dry_run", "empty"})
_STEP_SUBSTANTIVE_DONE = frozenset({"ok", "merge_ok", "partial", "failed", "submitted"})


def _pick_display_step_row(rows: list[dict]) -> dict:
    """Last run_status line per step, with noop idempotent re-runs demoted.

    Each wave_runner step appends ``running`` then a terminal row; last row wins.
    A trailing ``skipped_all_ok`` (nothing left to submit) keeps the prior ``ok`` visible.
    """
    if not rows:
        return {}
    last = rows[-1]
    last_st = str(last.get("status") or "").lower()
    if last_st in _STEP_NOOP_DONE:
        for row in reversed(rows):
            st = str(row.get("status") or "").lower()
            if st in _STEP_SUBSTANTIVE_DONE:
                return row
    return last


def latest_by_step(run_status: pd.DataFrame) -> dict[str, dict]:
    buckets: dict[str, list[dict]] = {}
    if run_status.empty or "step" not in run_status.columns:
        return {}
    for _, row in run_status.iterrows():
        step = str(row.get("step") or "").strip()
        if not step:
            continue
        buckets.setdefault(step, []).append({k: row.get(k, "") for k in run_status.columns})
    return {step: _pick_display_step_row(rows) for step, rows in buckets.items()}


DONE_STATUSES = {"ok", "merge_ok", "skipped_all_ok", "dry_run", "empty", "partial"}
LIVE_STATUSES = {"running", "submitted"}
BATCH_STEPS = {"classifier", "pcm-svg", "bio-image", "placement", "judge", "retry"}
LOCAL_STEPS = {"ingest", "images", "bio-image", "materialize", "finalize", "lmm"}
LOCAL_RUNNING_GRACE_S = 40 * 60.0
HEARTBEAT_STALE_S = 120.0
INFER_GRACE_S = 90.0


def recent_wave_file_activity(wdir: Path | None, now: datetime) -> bool:
    if not wdir:
        return False
    newest = 0.0
    for folder in (wdir / "images" / "pcm_diagrams", wdir / "images", wdir):
        if not folder.is_dir():
            continue
        try:
            newest = max(newest, folder.stat().st_mtime)
        except OSError:
            pass
        for path in folder.glob("*"):
            if path.is_file():
                try:
                    newest = max(newest, path.stat().st_mtime)
                except OSError:
                    pass
    if not newest:
        return False
    return (now.timestamp() - newest) <= HEARTBEAT_STALE_S
STEP_BATCH_DIR = {
    "classifier": "classifier",
    "pcm-svg": "pcm_svg",
    "bio-image": "bio_image",
    "placement": "placement",
    "judge": "judge",
    "retry": "pcm_retry",
}


def recent_batch_dir_activity(wdir: Path | None, step: str, now: datetime) -> bool:
    if not wdir:
        return False
    folder = wdir / "batch_jobs" / STEP_BATCH_DIR.get(step, step.replace("-", "_"))
    if not folder.is_dir():
        return False
    newest = 0.0
    for path in folder.rglob("*"):
        if path.is_file():
            newest = max(newest, path.stat().st_mtime)
    if not newest:
        return False
    return (now.timestamp() - newest) <= HEARTBEAT_STALE_S


def load_openai_jobs(wdir: Path | None) -> list[dict]:
    if not wdir:
        return []
    out: list[dict] = []
    for folder in ("bio_image", "bio_retry"):
        list_path = wdir / "batch_jobs" / folder / "openai_jobs.json"
        latest = wdir / "batch_jobs" / folder / "openai_job.json"
        jobs: list[dict] = []
        if list_path.is_file():
            try:
                raw = json.loads(list_path.read_text(encoding="utf-8"))
                if isinstance(raw, list):
                    jobs = [x for x in raw if isinstance(x, dict)]
                elif isinstance(raw, dict):
                    jobs = [raw]
            except Exception:
                jobs = []
        elif latest.is_file():
            try:
                data = json.loads(latest.read_text(encoding="utf-8"))
                if isinstance(data, dict):
                    jobs = [data]
            except Exception:
                jobs = []
        out.extend(jobs)
    return out


def load_openai_job(wdir: Path | None) -> dict:
    jobs = load_openai_jobs(wdir)
    return jobs[-1] if jobs else {}


_OAI_INFLIGHT = {"validating", "in_progress", "finalizing", "cancelling"}
_OAI_FAIL = {"failed", "cancelled", "canceled", "expired"}


def heartbeat_pid_alive(hb: dict) -> bool:
    try:
        pid = int(hb.get("pid") or 0)
    except (TypeError, ValueError):
        return False
    if pid <= 1:
        return False
    try:
        os.kill(pid, 0)
        return True
    except OSError:
        return False


def openai_job_groups(wdir: Path | None) -> dict[str, list[dict]]:
    jobs = load_openai_jobs(wdir)
    inflight, failed, done = [], [], []
    for job in jobs:
        stt = str(job.get("status") or "").lower()
        if stt in _OAI_INFLIGHT:
            inflight.append(job)
        elif stt in _OAI_FAIL:
            failed.append(job)
        elif stt in {"completed", "expired"}:
            done.append(job)
    return {"inflight": inflight, "failed": failed, "done": done, "all": jobs}


def other_waves_openai_inflight(root: Path, current_wave: str) -> list[tuple[str, int]]:
    """Waves other than this one that still have gpt-image-2 jobs in the org queue."""
    rows: list[tuple[str, int]] = []
    from wave_campaign import waves_root_dir

    waves_dir = waves_root_dir(root)
    if not waves_dir.is_dir():
        return rows
    for wdir in sorted(waves_dir.iterdir()):
        if not wdir.is_dir() or wdir.name == current_wave:
            continue
        n = len(openai_job_groups(wdir)["inflight"])
        if n:
            rows.append((wdir.name, n))
    return rows


def describe_bio_phase(wdir: Path | None, *, wave_id: str = "") -> tuple[str, str]:
    """(phase_id, human line). phase: upload | wait_queue | generation | failed | idle."""
    if not wdir:
        return "idle", ""
    groups = openai_job_groups(wdir)
    others = other_waves_openai_inflight(PROD_ROOT, wave_id or wdir.name)
    other_txt = ""
    if others:
        bits = ", ".join(f"{w} ({n} in queue)" for w, n in others)
        other_txt = (
            f" The 1M token queue is **shared**. Waiting on other waves: **{bits}**. "
            "This wave cannot start (or finish) generation until those jobs complete."
        )
    if groups["inflight"]:
        n = len(groups["inflight"])
        return (
            "generation",
            f"**Bio GENERATION** — {n} OpenAI batch(es) validating/in_progress. Drawing PNGs.{other_txt}",
        )
    if groups["failed"] and not groups["done"] and not groups["inflight"]:
        err = str(groups["failed"][-1].get("error") or "failed")[:240]
        wait = "token_limit" in err.lower() or "enqueued token" in err.lower()
        extra = other_txt or " Wait until in_progress gpt-image-2 jobs on this org finish, then resume `--from bio-image` (no --force)."
        return (
            "failed",
            f"**Bio generation hit OpenAI queue** (`{err}`).{extra}" if wait else f"**Bio batch failed:** {err}",
        )
    stage = wdir / "batch_jobs" / "bio_image"
    jsonls = list(stage.glob("*input*.jsonl")) if stage.is_dir() else []
    jsonls = [p for p in jsonls if ".audit." not in p.name]
    if jsonls and not groups["all"]:
        return (
            "wait_queue",
            "**Bio UPLOAD finished. Generation has not started** — JSONL is packed, no `batch_` job yet. "
            + (other_txt or "Next line in the terminal should be `[openai] submitted` or `token_limit_held`."),
        )
    if jsonls and others:
        return (
            "wait_queue",
            "**Bio generation not started / held.** Packed, but the org queue is busy." + other_txt,
        )
    if not groups["all"]:
        return (
            "upload",
            "**Bio UPLOAD** — sending question images to OpenAI Files. "
            "**Generation has not started.** Biology PNG = 0 is expected. "
            "The terminal may stay quiet until `[batch shard]` / `UPLOAD 10/N`."
            + other_txt,
        )
    if groups["done"] and not groups["inflight"]:
        return (
            "catchup",
            f"**Bio OpenAI jobs finished** ({len(groups['done'])} completed). "
            "Bio PNGs are ready at OpenAI. Bio collect (last step of `run`) merges them. "
            "Bio placement → LMM is a later command."
            + other_txt,
        )
    return "idle", ""


def _vendor_for_stage(stage: str) -> str:
    text = str(stage or "").replace("-", "_").lower()
    if "bio" in text or text.startswith("openai"):
        return "OpenAI"
    return "Vertex"


def _overlap_pending_bio(wdir: Path | None) -> bool:
    if not wdir:
        return False
    try:
        from wave_io import load_overlap_state

        return bool(load_overlap_state(wdir).get("pending_bio"))
    except Exception:
        return False


def _overlap_bio_awaiting_placement(wdir: Path | None) -> bool:
    if not wdir:
        return False
    try:
        from wave_io import load_overlap_state

        st = load_overlap_state(wdir)
        return bool(st.get("bio_awaiting_placement")) and not bool(st.get("pending_bio"))
    except Exception:
        return False


def _bio_after_pcm_lmm_commands(wave_id: str) -> str:
    w = wave_id or "w001"
    return (
        f"`python wave_runner.py bio --wave {w} --from bio-placement --to bio-judge` then "
        f"`python wave_runner.py bio --wave {w} --from bio-retry --to bio-finalize` then "
        f"`python wave_runner.py bio --wave {w} --from bio-lmm --to bio-lmm`"
    )


def vendor_batch_id_table(wdir: Path, timings: pd.DataFrame, run_status: pd.DataFrame) -> pd.DataFrame:
    """Vertex job names + OpenAI batch_ ids so Console and Streamlit match."""
    rows: list[dict] = []
    seen: set[str] = set()

    def add(vendor: str, stage: str, name: str, status: str = "", jsonl: str = "") -> None:
        name = str(name or "").strip()
        if not name or name.lower() in {"nan", "none"}:
            return
        for part in name.split(";"):
            part = part.strip()
            if not part or part in seen:
                continue
            seen.add(part)
            short = part.split("/")[-1] if vendor == "Vertex" else part
            rows.append(
                {
                    "vendor": vendor,
                    "stage": stage,
                    "batch_id": short,
                    "full_name": part,
                    "status": status,
                    "input_file": jsonl,
                }
            )

    if not timings.empty and "job_name" in timings.columns:
        for _, row in timings.iterrows():
            stage = str(row.get("stage") or "")
            add(
                _vendor_for_stage(stage),
                stage,
                str(row.get("job_name") or ""),
                str(row.get("status") or ""),
            )
    if not run_status.empty and "job_name" in run_status.columns:
        for _, row in run_status.iterrows():
            step = str(row.get("step") or "")
            vendor = _vendor_for_stage(step)
            add(vendor, step, str(row.get("job_name") or ""), str(row.get("status") or ""))
    for job in load_openai_jobs(wdir):
        bid = str(job.get("batch_id") or "")
        counts = ""
        if job.get("total"):
            counts = f"{job.get('completed', 0)}/{job.get('total', 0)}"
        status = str(job.get("status") or "")
        if counts:
            status = f"{status} {counts}".strip()
        add("OpenAI", str(job.get("step") or "bio-image"), bid, status, str(job.get("jsonl") or ""))
    return pd.DataFrame(rows)


def show_vendor_batch_ids(wdir: Path, timings: pd.DataFrame, run_status: pd.DataFrame) -> None:
    tbl = vendor_batch_id_table(wdir, timings, run_status)
    st.subheader("Batch IDs (Vertex + OpenAI)")
    st.caption(
        "Same names as the vendor consoles. **Vertex** = Gemini job / `svg_batch_778k/…/predictions`. "
        "**OpenAI** = `batch_…` id from the Batches page, with the JSONL shard that was uploaded."
    )
    if tbl.empty:
        st.caption("No vendor batch ids on disk yet (they appear after submit).")
        return
    st.dataframe(tbl, hide_index=True, use_container_width=True)


def openai_job_failed(wdir: Path | None) -> bool:
    """True only if every known Bio job failed and none are still in the org queue."""
    groups = openai_job_groups(wdir)
    if groups["inflight"] or groups["done"]:
        return False
    return bool(groups["failed"])


def show_vertex_batch_call_note(wdir: Path | None, live_step: str, *, stalled: bool = False) -> None:
    kind, md = vertex_batch_call_note(wdir, live_step)
    if live_step == "bio-image":
        wave_id = wdir.name if wdir else ""
        phase, bio_md = describe_bio_phase(wdir, wave_id=wave_id)
        if bio_md:
            if phase == "failed":
                st.error(bio_md)
            elif phase in {"upload", "wait_queue"}:
                st.warning(bio_md)
            else:
                st.info(bio_md)
            return
    if not md:
        return
    if kind == "failed":
        st.error(md)
    elif kind == "retry":
        st.warning(md)
    else:
        st.info(md)


def load_heartbeat(wdir: Path) -> dict:
    path = wdir / "heartbeat.json"
    if not path.is_file():
        return {}
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        return data if isinstance(data, dict) else {}
    except Exception:
        return {}


def heartbeat_age_s(hb: dict, now: datetime) -> float | None:
    ts = _parse_ts(hb.get("ts") if hb else None)
    if not ts:
        return None
    if ts.tzinfo is None:
        ts = ts.replace(tzinfo=timezone.utc)
    return max(0.0, (now - ts).total_seconds())


def live_or_inferred_step(
    run_status: pd.DataFrame,
    wdir: Path | None = None,
) -> tuple[str | None, bool, str]:
    """Returns (step, inferred, alarm). alarm is set when the runner looks dead."""
    now = datetime.now(timezone.utc)
    latest = latest_by_step(run_status)
    hb = load_heartbeat(wdir) if wdir else {}
    hb_age = heartbeat_age_s(hb, now)
    hb_fresh = hb_age is not None and hb_age <= HEARTBEAT_STALE_S
    live = [s for s in STEP_ORDER if str((latest.get(s) or {}).get("status") or "").lower() in LIVE_STATUSES]
    hb_step = str(hb.get("step") or "").strip()
    hb_phase = str(hb.get("phase") or "").strip()
    if hb_fresh and hb_step in STEP_ORDER:
        return hb_step, False, ""
    if hb_phase == "paused" and heartbeat_pid_alive(hb) and hb_step in STEP_ORDER:
        return hb_step, False, ""
    active: list[str] = []
    for s in live:
        row = latest.get(s) or {}
        started = _parse_ts(row.get("t_start"))
        age_start = None
        if started:
            if started.tzinfo is None:
                started = started.replace(tzinfo=timezone.utc)
            age_start = (now - started).total_seconds()
        fresh_enough = age_start is not None and age_start <= HEARTBEAT_STALE_S
        pid_ok = heartbeat_pid_alive(hb) and (
            str(hb.get("step") or "") == s or (s == "bio-image" and str(hb.get("step") or "") in {"", "bio-image"})
        )
        local_ok = s in LOCAL_STEPS and (
            recent_wave_file_activity(wdir, now)
            or (age_start is not None and age_start <= LOCAL_RUNNING_GRACE_S)
            or pid_ok
        )
        if fresh_enough or recent_batch_dir_activity(wdir, s, now) or local_ok or pid_ok:
            active.append(s)
    if "bio-image" in live and "bio-image" not in active:
        bio_phase, _ = describe_bio_phase(wdir, wave_id=wdir.name if wdir else "")
        if heartbeat_pid_alive(hb) or bio_phase in {"upload", "wait_queue", "generation", "catchup"}:
            active.append("bio-image")
    if active:
        def _started(step: str) -> float:
            ts = _parse_ts((latest.get(step) or {}).get("t_start"))
            if not ts:
                return 0.0
            if ts.tzinfo is None:
                ts = ts.replace(tzinfo=timezone.utc)
            return ts.timestamp()

        step = max(active, key=_started)
        return step, False, ""
    if live:
        step = live[-1]
        row = latest.get(step) or {}
        stt = str(row.get("status") or "").lower()
        job = str(row.get("job_name") or "")
        if stt == "submitted" and step in BATCH_STEPS and "batchPredictionJobs" in job:
            return step, True, ""
        if step == "bio-image":
            bio_phase, _ = describe_bio_phase(wdir, wave_id=wdir.name if wdir else "")
            if heartbeat_pid_alive(hb) or bio_phase in {"upload", "wait_queue", "generation", "catchup"}:
                return "bio-image", False, ""
        pretty = STEP_SHORT.get(step, step)
        pulse = fmt_duration(hb_age) if hb_age is not None else "not available"
        return (
            None,
            False,
            f"No active job on this wave. {pretty} was left in progress; "
            f"the worker is no longer reporting (last signal {pulse} ago).",
        )
    last_done = -1
    for i, s in enumerate(STEP_ORDER):
        stt = str((latest.get(s) or {}).get("status") or "").lower()
        if stt == "failed" and not bio_row_waiting_turn(latest.get(s) or {}):
            return None, False, ""
        if stt in DONE_STATUSES:
            last_done = i
    if last_done < 0 or last_done >= len(STEP_ORDER) - 1:
        return None, False, ""
    if STEP_ORDER[last_done] == "judge":
        try:
            from wave_io import load_overlap_state

            if wdir and bool(load_overlap_state(wdir).get("pending_bio")):
                return "bio-image", True, ""
        except Exception:
            pass
        return None, False, ""
    nxt = STEP_ORDER[last_done + 1]
    if nxt in latest:
        return None, False, ""
    prev = latest.get(STEP_ORDER[last_done]) or {}
    ended = _parse_ts(prev.get("t_end"))
    ended_age = None
    if ended:
        if ended.tzinfo is None:
            ended = ended.replace(tzinfo=timezone.utc)
        ended_age = (now - ended).total_seconds()
    if hb_fresh and str(hb.get("step") or "") in {nxt, STEP_ORDER[last_done]}:
        return nxt, True, ""
    if recent_batch_dir_activity(wdir, nxt, now):
        return nxt, True, ""
    if ended_age is not None and ended_age <= INFER_GRACE_S:
        return nxt, True, ""
    last_name = STEP_ORDER[last_done]
    when = fmt_duration(ended_age) if ended_age is not None else "unknown"
    done_lbl = STEP_SHORT.get(last_name, last_name)
    next_lbl = STEP_SHORT.get(nxt, nxt)
    return (
        None,
        False,
        f"No active job on this wave. Last completed stage: {done_lbl} ({when} ago). "
        f"Next stage ({next_lbl}) has not started.",
    )


def step_elapsed_s(row: dict, timings: pd.DataFrame, now: datetime) -> float | None:
    step = str(row.get("step") or "")
    status = str(row.get("status") or "").lower()
    if status == "running":
        start = _parse_ts(row.get("t_start"))
        if start:
            if start.tzinfo is None:
                start = start.replace(tzinfo=timezone.utc)
            return max(0.0, (now - start).total_seconds())
        return None
    t0 = _parse_ts(row.get("t_start"))
    t1 = _parse_ts(row.get("t_end"))
    if t0 and t1:
        if t0.tzinfo is None:
            t0 = t0.replace(tzinfo=timezone.utc)
        if t1.tzinfo is None:
            t1 = t1.replace(tzinfo=timezone.utc)
        return max(0.0, (t1 - t0).total_seconds())
    if not timings.empty and "stage" in timings.columns and "elapsed_s" in timings.columns:
        hit = timings[timings["stage"].astype(str) == step]
        if not hit.empty:
            try:
                return float(hit.iloc[-1]["elapsed_s"])
            except (TypeError, ValueError):
                return None
    return None


DOT = {"green": "🟢", "amber": "🟡", "red": "🔴"}


def classify_signal(text: str) -> str:
    t = (text or "").lower()
    if any(x in t for x in ("openai", "gpt-image", "images.generations", "images.edits")):
        return "OpenAI Batch"
    if any(x in t for x in ("vertex", "aiplatform", "gemini", "batchprediction", "fileuri", "job_state_failed")):
        return "Vertex Batch"
    if any(x in t for x in ("gcs", "gs://", "storage.googleapis", "storage.objects", "403", "404", "bucket")):
        return "GCS bucket"
    if any(x in t for x in ("over limit", "blocked", "200,000", "1 gb", "200 mb")):
        return "JSONL / Batch limit"
    if any(x in t for x in ("permission", "iam", "forbidden", "unauthenticated", "adc")):
        return "Auth / IAM"
    return "Other"


def collect_wave_signals(root: Path) -> pd.DataFrame:
    """Scan every waves/<id>/ for GCS / Vertex / OpenAI / runner failures. File-based only."""
    rows: list[dict] = []
    for wave_id in list_waves(root):
        wdir = waves_root_dir(root) / wave_id
        rs = load_csv(wdir / "run_status.csv")
        dead = load_csv(wdir / "dead_letter.csv")
        jsonl = jsonl_limit_rows(wdir)
        last_step = last_status = last_err = ""
        if not rs.empty:
            last = rs.iloc[-1]
            last_step = str(last.get("step") or "")
            last_status = str(last.get("status") or "")
            last_err = str(last.get("error") or "")
            failed = rs[rs["status"].astype(str).str.lower() == "failed"] if "status" in rs.columns else pd.DataFrame()
            for _, row in failed.iterrows():
                if bio_row_waiting_turn(row):
                    continue
                err = str(row.get("error") or "step failed")
                rows.append(
                    {
                        "wave": wave_id,
                        "severity": "red",
                        "signal": classify_signal(err + " " + str(row.get("step") or "")),
                        "step": str(row.get("step") or ""),
                        "status": "failed",
                        "detail": err[:400],
                        "when": str(row.get("t_end") or ""),
                    }
                )
        if not jsonl.empty and "verdict" in jsonl.columns:
            blocked_jsonl = int(jsonl["verdict"].eq("BLOCKED").sum())
            if blocked_jsonl:
                rows.append(
                    {
                        "wave": wave_id,
                        "severity": "red",
                        "signal": "JSONL / Batch limit",
                        "step": "jsonl",
                        "status": "BLOCKED",
                        "detail": f"{blocked_jsonl} input JSONL file(s) over Vertex 1GB/200k or OpenAI 200MB/50k",
                        "when": "",
                    }
                )
        if not dead.empty and "error_class" in dead.columns:
            cls = dead["error_class"].astype(str)
            mask = cls.str.contains("gcs|image|batch|auth|upload|http", case=False, na=False)
            infra_dead = int(mask.sum())
            if infra_dead:
                sample = str(dead.loc[mask, "error"].iloc[0])[:240] if "error" in dead.columns else str(cls[mask].iloc[0])
                rows.append(
                    {
                        "wave": wave_id,
                        "severity": "amber",
                        "signal": classify_signal(sample),
                        "step": "dead_letter",
                        "status": f"{infra_dead} infra dead-letters",
                        "detail": sample,
                        "when": "",
                    }
                )
        api_counts, await_pcm = pipeline_row_issue_counts_split(wdir, rs)
        if await_pcm:
            rows.append(
                {
                    "wave": wave_id,
                    "severity": "info",
                    "signal": "Awaiting pcm-svg",
                    "step": last_step or "classifier",
                    "status": f"{await_pcm:,} Yes+PCM rows",
                    "detail": (
                        f"{await_pcm:,} diagram-Yes PCM row(s) have no SVG yet — normal after classifier-only. "
                        "Not a Vertex Batch failure. Run pcm-svg when ready."
                    ),
                    "when": "",
                }
            )
        if api_counts:
            n = sum(api_counts.values())
            parts = ", ".join(f"{k}={v}" for k, v in sorted(api_counts.items()))
            downstream = pcm_downstream_started(wdir, rs)
            rows.append(
                {
                    "wave": wave_id,
                    "severity": "red" if n >= 5 else "amber",
                    "signal": "Row quality (judge / classifier)" if downstream else "Row quality",
                    "step": last_step or "—",
                    "status": parts,
                    "detail": (
                        f"{n} row(s) with {parts} after live pipeline_status — "
                        "parse/quality, not Vertex Batch HTTP fail. run_status can still be ok."
                    ),
                    "when": "",
                }
            )
        has_red = any(r["wave"] == wave_id and r["severity"] == "red" for r in rows)
        has_amber = any(r["wave"] == wave_id and r["severity"] == "amber" for r in rows)
        if not has_red and not has_amber:
            rows.append(
                {
                    "wave": wave_id,
                    "severity": "green",
                    "signal": "OK",
                    "step": last_step or "—",
                    "status": last_status or "idle",
                    "detail": (last_err or "No GCS / Vertex / OpenAI failure recorded.")[:240],
                    "when": "",
                }
            )
    return pd.DataFrame(rows)


def render_signal_panel(alerts: pd.DataFrame, current_wave: str) -> str:
    if alerts.empty:
        return '<div class="sig-wrap"><div class="sig-title">Infrastructure signals</div><p>No waves yet.</p></div>'
    chips = []
    for wave in sorted(alerts["wave"].unique()):
        sub = alerts[alerts["wave"] == wave]
        if (sub["severity"] == "red").any():
            sev = "red"
        elif (sub["severity"] == "amber").any():
            sev = "amber"
        else:
            sev = "green"
        here = " here" if wave == current_wave else ""
        chips.append(f'<span class="sig-chip {sev}{here}">{wave}</span>')
    body = []
    trouble = alerts[alerts["severity"].isin(["red", "amber"])]
    info = alerts[alerts["severity"] == "info"]
    if trouble.empty and info.empty:
        body.append('<p class="sig-ok">No bucket / Vertex / OpenAI failures in any wave folder.</p>')
    else:
        for _, row in info.iterrows():
            hi = " hi" if str(row["wave"]) == current_wave else ""
            body.append(
                f'<div class="sig-row info{hi}">'
                f'<b>{row["wave"]}</b> · {row["signal"]} · <code>{row["step"]}</code> · {row["status"]}'
                f'<div class="sig-detail">{row["detail"]}</div></div>'
            )
        for _, row in trouble.iterrows():
            hi = " hi" if str(row["wave"]) == current_wave else ""
            body.append(
                f'<div class="sig-row {row["severity"]}{hi}">'
                f'<b>{row["wave"]}</b> · {row["signal"]} · <code>{row["step"]}</code> · {row["status"]}'
                f'<div class="sig-detail">{row["detail"]}</div></div>'
            )
    return (
        '<div class="sig-wrap"><div class="sig-title">Infrastructure signals (all waves)</div>'
        f'<div class="sig-chips">{"".join(chips)}</div>'
        f'{"".join(body)}'
        '<p class="sig-note">File-based: run_status failed, JSONL BLOCKED, infra dead letters. '
        "Blue = classifier done, PCM not run yet. Red/amber = real step failures or post-PCM row quality. "
        "Vertex Batch polled when Live refresh is on (sidebar).</p></div>"
    )


def collect_all_logs(root: Path) -> pd.DataFrame:
    frames: list[pd.DataFrame] = []
    for wave_id in list_waves(root):
        wdir = waves_root_dir(root) / wave_id
        rs = load_csv(wdir / "run_status.csv")
        if not rs.empty:
            part = rs.copy()
            part.insert(0, "wave", wave_id)
            part["source"] = "run_status"
            frames.append(part)
        dead = load_csv(wdir / "dead_letter.csv")
        if not dead.empty:
            take = dead.tail(15).copy()
            take.insert(0, "wave", wave_id)
            take["source"] = "dead_letter"
            if "step" not in take.columns:
                take["step"] = take.get("error_class", "dead_letter")
            if "status" not in take.columns:
                take["status"] = "dead_letter"
            frames.append(take)
    if not frames:
        return pd.DataFrame()
    return pd.concat(frames, ignore_index=True, sort=False)


def collect_jsonl_audits(root: Path) -> pd.DataFrame:
    frames: list[pd.DataFrame] = []
    for wave_id in list_waves(root):
        tbl = jsonl_limit_rows(waves_root_dir(root) / wave_id)
        if tbl.empty:
            continue
        part = tbl.copy()
        part.insert(0, "wave", wave_id)
        frames.append(part)
    if not frames:
        return pd.DataFrame()
    return pd.concat(frames, ignore_index=True)


def jsonl_blocked_rows(root: Path) -> pd.DataFrame:
    audits = collect_jsonl_audits(root)
    if audits.empty or "verdict" not in audits.columns:
        return pd.DataFrame()
    return audits[audits["verdict"].astype(str).eq("BLOCKED")].copy()


def render_jsonl_cap_failures(root: Path, current_wave: str) -> None:
    """Gemini/Vertex 1 GB·200k and OpenAI 200 MB·50k — show BLOCKED files in Logs and Health."""
    blocked = jsonl_blocked_rows(root)
    st.sidebar.markdown("**JSONL over Gemini / OpenAI cap**")
    st.sidebar.caption(
        "Gemini (Vertex Batch): **1 GB or 200,000 lines**. "
        "OpenAI Batch: **200 MB or 50,000 lines**. BLOCKED = would be rejected; do not live-submit."
    )
    if blocked.empty:
        st.sidebar.success("No JSONL over Gemini 1 GB / 200k or OpenAI 200 MB / 50k.")
        return
    gem = blocked["API"].astype(str).str.contains("Vertex", case=False, na=False).sum() if "API" in blocked.columns else 0
    oai = blocked["API"].astype(str).str.contains("OpenAI", case=False, na=False).sum() if "API" in blocked.columns else 0
    st.sidebar.error(
        f"{len(blocked)} file(s) over cap"
        + (f" · Gemini/Vertex: {int(gem)}" if gem else "")
        + (f" · OpenAI: {int(oai)}" if oai else "")
        + "."
    )
    waves = sorted(blocked["wave"].astype(str).unique().tolist())
    st.sidebar.markdown("Failed wave(s): **" + ", ".join(waves) + "**")
    if current_wave in set(waves):
        st.sidebar.warning(f"Selected **{current_wave}** has JSONL over the Batch size/line cap.")
    keep = [c for c in ["wave", "API", "file", "size", "limit", "used_%", "lines", "verdict"] if c in blocked.columns]
    st.sidebar.dataframe(blocked[keep], hide_index=True, use_container_width=True)


# Row outcomes that are not Vertex/OpenAI Batch HTTP failures.
# judge_api_error is a legacy alias of judge_parse_error (kept for old parquets).
ROW_PIPELINE_ISSUE_STATUSES = (
    "judge_parse_error",
    "judge_api_error",
    "generation_error",
    "classifier_error",
)
_LEGACY_STATUS_ALIAS = {"judge_api_error": "judge_parse_error"}

# Steps after classifier (PCM / Bio / judge). Used to avoid false "generation_error" alerts.
_DOWNSTREAM_PCM_STEPS = frozenset(
    {
        "pcm-svg",
        "pcm_svg",
        "bio-image",
        "bio_image",
        "materialize",
        "placement",
        "judge",
        "retry",
        "finalize",
        "run",
        "lmm",
    }
)


def _normalize_wave_step(step: str) -> str:
    return str(step or "").strip().lower().replace("_", "-")


def pcm_downstream_started(wdir: Path, rs: pd.DataFrame | None = None) -> bool:
    """True once pcm-svg (or later) has been attempted — generation_error counts then."""
    rs = rs if rs is not None else load_csv(wdir / "run_status.csv")
    if not rs.empty and "step" in rs.columns:
        steps = rs["step"].astype(str).map(_normalize_wave_step)
        if steps.isin(_DOWNSTREAM_PCM_STEPS).any():
            return True
    wp = wdir / "working.parquet"
    if wp.is_file():
        try:
            df = pd.read_parquet(wp, columns=["pcm_svg_batch_status"])
            if "pcm_svg_batch_status" in df.columns:
                st = df["pcm_svg_batch_status"].astype(str).str.strip().str.lower()
                if (st == "ok").any() or st.str.startswith("error").any():
                    return True
        except Exception:
            pass
    return False


def pipeline_row_issue_counts(wdir: Path) -> dict[str, int]:
    """Row-level pipeline_status issues. run_status can still be ok / exit 0.

    judge_parse_error = unusable/sloppy judge JSON (Batch call usually succeeded).
    Not a Vertex API failure.

    Recomputes status from the working table when possible so overlap waves are not
    stuck showing stale generation_error for Bio rows that only lacked a PNG at PCM finalize.
    """
    series = None
    parquet = wdir / "working.parquet"
    if parquet.is_file():
        try:
            df = read_working_parquet(wdir, columns=WORKING_PIPELINE_STATUS_COLUMNS)
            from judge_parse import pipeline_status as _live_status

            series = df.apply(_live_status, axis=1).astype(str).str.strip().str.lower()
        except Exception:
            series = None
            try:
                df = pd.read_parquet(parquet, columns=["pipeline_status"])
                series = df["pipeline_status"].astype(str).str.strip().str.lower()
            except Exception:
                series = None
    if series is None:
        csv_path = wdir / "output_final.csv"
        if not csv_path.is_file():
            return {}
        try:
            df = pd.read_csv(csv_path, low_memory=False)
            from judge_parse import pipeline_status as _live_status

            series = df.apply(_live_status, axis=1).astype(str).str.strip().str.lower()
        except Exception:
            try:
                df = pd.read_csv(csv_path, usecols=["pipeline_status"], low_memory=False)
                series = df["pipeline_status"].astype(str).str.strip().str.lower()
            except Exception:
                return {}
    series = series.map(lambda s: _LEGACY_STATUS_ALIAS.get(s, s))
    vc = series.value_counts()
    keys = ("judge_parse_error", "generation_error", "classifier_error")
    return {key: int(vc.get(key, 0)) for key in keys if int(vc.get(key, 0))}


def pipeline_row_issue_counts_split(
    wdir: Path, rs: pd.DataFrame | None = None
) -> tuple[dict[str, int], int]:
    """Split row-level issues: actionable vs Yes+PCM awaiting pcm-svg (classifier-only runs)."""
    counts = pipeline_row_issue_counts(wdir)
    await_pcm = 0
    if not pcm_downstream_started(wdir, rs):
        await_pcm = int(counts.pop("generation_error", 0))
    return counts, await_pcm


# Back-compat name used by older call sites / imports.
API_PIPELINE_STATUSES = ROW_PIPELINE_ISSUE_STATUSES


def pipeline_api_error_counts(wdir: Path) -> dict[str, int]:
    """Deprecated alias: these are parse/row outcomes, not API transport failures."""
    return pipeline_row_issue_counts(wdir)


def _file_mtime(path: Path) -> float:
    try:
        return path.stat().st_mtime if path.is_file() else 0.0
    except OSError:
        return 0.0


def _cache_mtime(path: Path, bucket_s: int = 60) -> int:
    """Quantize mtimes so active merge jobs do not bust Streamlit cache every second."""
    mt = _file_mtime(path)
    return int(mt // bucket_s) if mt else 0


def _wave_disk_signature(root: Path) -> tuple:
    parts: list[tuple] = []
    for wave_id in list_waves(root):
        wdir = waves_root_dir(root) / wave_id
        parts.append(
            (
                wave_id,
                _cache_mtime(wdir / "working.parquet"),
                _cache_mtime(wdir / "run_status.csv"),
                _cache_mtime(wdir / "lmm_upload_checkpoint.csv"),
                _cache_mtime(wdir / "dead_letter.csv"),
                _cache_mtime(wdir / NON_WORKING_FAILURE_PARQUET),
            )
        )
    return tuple(parts)


def _parquet_columns_to_read(path: Path, columns: tuple[str, ...] | None) -> list[str] | None:
    if not columns:
        return None
    try:
        import pyarrow.parquet as pq

        names = set(pq.read_schema(path).names)
    except Exception:
        return None
    use = [c for c in columns if c in names]
    return use or None


@st.cache_data(ttl=BOARD_PARQUET_CACHE_TTL, show_spinner=False)
def _read_parquet_cached(path: str, mtime: float, columns: tuple[str, ...] | None) -> pd.DataFrame:
    p = Path(path)
    if not p.is_file():
        return pd.DataFrame()
    usecols = _parquet_columns_to_read(p, columns)
    if usecols:
        return pd.read_parquet(p, columns=usecols)
    return pd.read_parquet(p)


def read_working_parquet(wdir: Path, columns: tuple[str, ...] | None = None) -> pd.DataFrame:
    wp = Path(wdir) / "working.parquet"
    return _read_parquet_cached(str(wp), _file_mtime(wp), columns)


def _campaign_table_blockers(wdir: Path, wdf: pd.DataFrame) -> int:
    """Actionable infra failures for the campaign table — not every diagram-Yes still awaiting judge."""
    if "pcm_materialize_error" in wdf.columns:
        n_mat = int(wdf["pcm_materialize_error"].fillna("").astype(str).str.strip().ne("").sum())
        if n_mat:
            return n_mat
    nw = wdir / NON_WORKING_FAILURE_PARQUET
    if nw.is_file() and _file_mtime(nw) >= _file_mtime(wdir / "working.parquet") - 0.5:
        try:
            fail = load_non_working_failure_parquet(wdir)
            if fail.empty:
                return 0
            if "pipeline_failure_reason" in fail.columns:
                soft = {
                    "pipeline_pending",
                    "classifier_pending",
                    "judge_pending",
                    "generation_error",
                }
                hard = fail[~fail["pipeline_failure_reason"].astype(str).isin(soft)]
                return int(len(hard))
            return len(fail)
        except Exception:
            pass
    return 0


def _pipeline_blocker_count(wdir: Path, wdf: pd.DataFrame | None = None) -> int:
    """Prefer exported non_working_failure.parquet; avoid scanning full working on every refresh."""
    wp = wdir / "working.parquet"
    nw = wdir / NON_WORKING_FAILURE_PARQUET
    if nw.is_file() and wp.is_file() and _file_mtime(nw) >= _file_mtime(wp) - 0.5:
        try:
            return len(load_non_working_failure_parquet(wdir))
        except Exception:
            pass
    if wdf is None:
        wdf = read_working_parquet(wdir, WORKING_PIPELINE_STATUS_COLUMNS)
    if wdf.empty:
        return 0
    return len(frame_pipeline_failures(wdf))


def wave_blockers_export(wdir: Path, wdf: pd.DataFrame | None = None) -> tuple[int, pd.DataFrame]:
    """Return blocker count + table; re-export only when working.parquet is newer than the sidecar."""
    wp = wdir / "working.parquet"
    nw = wdir / NON_WORKING_FAILURE_PARQUET
    if nw.is_file() and wp.is_file() and _file_mtime(nw) >= _file_mtime(wp) - 0.5:
        blockers_df = load_non_working_failure_parquet(wdir)
        return len(blockers_df), blockers_df
    if wdf is None:
        wdf = read_working_parquet(wdir)
    n_block = write_non_working_failure_export(wdir, wdf)
    blockers_df = load_non_working_failure_parquet(wdir)
    return n_block, blockers_df


def _throttled_vertex_poll(root: Path, wave_ids: list[str]) -> list[str]:
    now = time.time()
    last = float(st.session_state.get("vertex_poll_ts", 0))
    cached = st.session_state.get("vertex_poll_errors")
    if cached is not None and now - last < VERTEX_POLL_MIN_INTERVAL_S:
        return list(cached)
    st.session_state["vertex_poll_ts"] = now
    errors = refresh_vertex_batch_progress(root, wave_ids)
    st.session_state["vertex_poll_errors"] = errors
    return errors


def pipeline_health(root: Path) -> dict:
    """Overall + bucket / Vertex / OpenAI / Batch / row status from files only."""
    checks = {
        "bucket": {"label": "Bucket (GCS)", "severity": "green", "waves": [], "detail": "No GCS upload failures.", "files": []},
        "vertex": {"label": "Vertex / Gemini API", "severity": "green", "waves": [], "detail": "No Vertex Batch failures.", "files": []},
        "openai": {"label": "OpenAI Batch API", "severity": "green", "waves": [], "detail": "No OpenAI Batch failures.", "files": []},
        "batch": {"label": "Batch JSONL / limits", "severity": "green", "waves": [], "detail": "No JSONL over Vertex/OpenAI caps.", "files": []},
        "judge": {
            "label": "Row quality (judge / classifier)",
            "severity": "green",
            "waves": [],
            "detail": "No judge_parse_error / classifier_error (generation_error before pcm-svg is ignored).",
            "files": [],
        },
        "pre_finalize": {
            "label": "Pre-finalize blockers",
            "severity": "green",
            "waves": [],
            "detail": "No rows in non_working_failure.parquet (ingest→retry infra gaps).",
            "files": [],
        },
    }
    rank = {"green": 0, "amber": 1, "red": 2}

    def bump(key: str, sev: str, wave: str, detail: str) -> None:
        item = checks[key]
        if rank[sev] > rank[item["severity"]]:
            item["severity"] = sev
            item["detail"] = detail
        if wave and wave not in item["waves"] and sev != "green":
            item["waves"].append(wave)
        if sev != "green" and detail and detail not in item["files"]:
            item["files"].append(detail)

    for wave_id in list_waves(root):
        wdir = waves_root_dir(root) / wave_id
        rs = load_csv(wdir / "run_status.csv")
        dead = load_csv(wdir / "dead_letter.csv")
        jsonl = jsonl_limit_rows(wdir)
        if not rs.empty and "status" in rs.columns:
            failed = rs[rs["status"].astype(str).str.lower() == "failed"]
            for _, row in failed.iterrows():
                if bio_row_waiting_turn(row):
                    continue
                step = str(row.get("step") or "")
                err = str(row.get("error") or "step failed")
                blob = f"{step} {err}".lower()
                if step == "images" or any(x in blob for x in ("gcs", "gs://", "bucket", "storage.googleapis")):
                    bump("bucket", "red", wave_id, f"{wave_id} `{step}`: {err[:180]}")
                if step in {"classifier", "pcm-svg", "placement", "judge", "materialize"} or any(
                    x in blob for x in ("vertex", "gemini", "aiplatform", "batchprediction")
                ):
                    bump("vertex", "red", wave_id, f"{wave_id} `{step}`: {err[:180]}")
                if step == "bio-image" or "openai" in blob:
                    bump("openai", "red", wave_id, f"{wave_id} `{step}`: {err[:180]}")
                bump("batch", "amber", wave_id, f"{wave_id} `{step}` failed (see Logs).")
        oai = load_openai_job(wdir)
        if str(oai.get("status") or "").lower() in {"failed", "cancelled", "canceled", "expired"}:
            bump(
                "openai",
                "red",
                wave_id,
                f"{wave_id} OpenAI `{oai.get('batch_id')}` {oai.get('status')}: {str(oai.get('error') or '')[:180]}",
            )
        if not jsonl.empty and "verdict" in jsonl.columns:
            blocked = jsonl[jsonl["verdict"].astype(str).eq("BLOCKED")]
            for _, jrow in blocked.iterrows():
                api = str(jrow.get("API") or "")
                detail = (
                    f"{wave_id} {jrow.get('file')}: {jrow.get('size')} of {jrow.get('limit')} "
                    f"({jrow.get('used_%')}% used) BLOCKED — {api}"
                )
                bump("batch", "red", wave_id, detail)
                if "openai" in api.lower():
                    bump("openai", "red", wave_id, f"OpenAI JSONL over 200 MB / 50k lines. {detail}")
                else:
                    bump("vertex", "red", wave_id, f"Gemini/Vertex JSONL over 1 GB / 200k lines. {detail}")
        if not dead.empty and "error_class" in dead.columns:
            cls = dead["error_class"].astype(str).str.lower()
            if cls.str.contains("gcs|upload|image", regex=True, na=False).any():
                n = int(cls.str.contains("gcs|upload|image", regex=True, na=False).sum())
                bump("bucket", "amber", wave_id, f"{wave_id}: {n} image/GCS dead letters")
            if cls.str.contains("vertex|gemini|batch", regex=True, na=False).any():
                bump("vertex", "amber", wave_id, f"{wave_id}: Vertex/batch dead letters")
            if cls.str.contains("openai|gpt", regex=True, na=False).any():
                bump("openai", "amber", wave_id, f"{wave_id}: OpenAI dead letters")
        api_counts, await_pcm = pipeline_row_issue_counts_split(wdir, rs)
        if await_pcm:
            bump(
                "judge",
                "green",
                wave_id,
                f"{wave_id}: {await_pcm:,} Yes+PCM await pcm-svg (classifier-only — not an error).",
            )
        if api_counts:
            n = sum(api_counts.values())
            parts = ", ".join(f"{k}={v}" for k, v in sorted(api_counts.items()))
            sev = "red" if n >= 5 else "amber"
            detail = (
                f"{wave_id}: {n} actionable row issue(s) ({parts}). "
                "judge_parse_error = unusable judge JSON (Batch usually ok). Step can still exit 0."
            )
            bump("judge", sev, wave_id, detail)
            # Do not bump Vertex — these are not Batch API transport failures.
        work_pq = wdir / "working.parquet"
        if work_pq.is_file():
            try:
                nb = _pipeline_blocker_count(wdir)
                if nb:
                    from wave_health import assess_retry_track

                    wdf = read_working_parquet(wdir, WORKING_PIPELINE_STATUS_COLUMNS)
                    tr = assess_retry_track(wdf)
                    sev = "red" if not tr["complete"] else "amber"
                    bump(
                        "pre_finalize",
                        sev,
                        wave_id,
                        f"{wave_id}: {nb} pipeline blocker(s) in {NON_WORKING_FAILURE_PARQUET}",
                    )
            except Exception:
                pass

    worst = "green"
    dirty: list[str] = []
    for item in checks.values():
        if rank[item["severity"]] > rank[worst]:
            worst = item["severity"]
        dirty.extend(item["waves"])
    overall_waves = sorted(set(dirty))
    if worst == "green":
        overall_detail = "All waves: bucket, Vertex, OpenAI, JSONL, and row status look clear."
    else:
        overall_detail = "Issue on " + ", ".join(overall_waves) if overall_waves else "See checks below."
    return {"overall": worst, "overall_detail": overall_detail, "waves": overall_waves, "checks": checks}


def _active_shelf() -> str:
    raw = ""
    try:
        raw = str(st.query_params.get("shelf") or "")
    except Exception:
        raw = ""
    return raw if raw in {"logs", "health", "status"} else "logs"


def _default_wave_index(waves: list[str]) -> int:
    if not waves:
        return 0
    try:
        q = str(st.query_params.get("wave") or "").strip()
        if q in waves:
            return waves.index(q)
    except Exception:
        pass
    if "w001" in waves:
        return waves.index("w001")
    return 0


def _set_view_shelf(name: str) -> None:
    if name in {"logs", "health", "status"}:
        st.query_params["shelf"] = name


def render_sidebar_buttons(root: Path, current_wave: str) -> None:
    st.sidebar.markdown("---")
    st.sidebar.markdown("**Views**")
    shelf = _active_shelf()
    b1, b2 = st.sidebar.columns(2)
    with b1:
        if st.button("Logs", use_container_width=True, type="primary" if shelf == "logs" else "secondary"):
            _set_view_shelf("logs")
            st.rerun()
    with b2:
        if st.button("Pipeline health", use_container_width=True, type="primary" if shelf == "health" else "secondary"):
            _set_view_shelf("health")
            st.rerun()

    if shelf == "status":
        st.sidebar.caption("Turn off **Status waves** (above) to return to the per-wave board.")
        return

    if shelf == "logs":
        alerts = collect_wave_signals(root)
        st.sidebar.markdown(render_signal_panel(alerts, current_wave), unsafe_allow_html=True)
        render_jsonl_cap_failures(root, current_wave)
        logs = collect_all_logs(root)
        st.sidebar.caption("All waves: `run_status.csv` + recent dead letters.")
        if logs.empty:
            st.sidebar.write("No logs yet.")
        else:
            show = logs.copy()
            if "wave" in show.columns:
                show["_here"] = show["wave"].astype(str).eq(current_wave)
                show = show.sort_values("_here", ascending=False)
            keep = [
                c
                for c in [
                    "wave",
                    "source",
                    "t_end",
                    "t_start",
                    "step",
                    "status",
                    "error_class",
                    "error",
                    "extra",
                    "n_failed",
                ]
                if c in show.columns
            ]
            st.sidebar.dataframe(show[keep].head(40), hide_index=True, use_container_width=True)
            if "status" in show.columns:
                trouble = show[show["status"].astype(str).str.lower().isin({"failed", "dead_letter"})]
                if not trouble.empty:
                    trouble = trouble[~trouble.apply(bio_row_waiting_turn, axis=1)]
                if not trouble.empty and "wave" in trouble.columns:
                    hit = sorted(trouble["wave"].astype(str).unique())
                    st.sidebar.markdown("Failed / dead-letter waves: **" + ", ".join(hit) + "**")
                    if current_wave in hit:
                        st.sidebar.warning(f"Selected **{current_wave}** is in that list.")
        return

    disk_sig = _wave_disk_signature(root)
    health = pipeline_health_cached(str(root), disk_sig)
    overall = health["overall"]
    st.sidebar.caption("Ingest/images from disk. Vertex Batch polled when Live refresh is on.")
    chips = []
    for wave in list_waves(root) or [current_wave]:
        mark = " ←" if wave == current_wave else ""
        sev = "green"
        for item in health["checks"].values():
            if wave in item["waves"]:
                if item["severity"] == "red":
                    sev = "red"
                    break
                if item["severity"] == "amber":
                    sev = "amber"
        chips.append(f"`{wave}` {DOT[sev]}{mark}")
    st.sidebar.markdown(" ".join(chips) if chips else "_no waves_")
    st.sidebar.markdown(f"**Overall** {DOT[overall]} {health['overall_detail']}")
    if current_wave in health["waves"]:
        st.sidebar.error(f"**{current_wave}** has a health issue — click Logs for the row.")
    for key in ("bucket", "vertex", "openai", "batch", "judge", "pre_finalize"):
        item = health["checks"][key]
        waves = ", ".join(item["waves"]) if item["waves"] else "—"
        st.sidebar.markdown(f"**{item['label']}** {DOT[item['severity']]} `{item['severity']}`")
        st.sidebar.caption(f"{item['detail']}  · waves: {waves}")
        extra = item.get("files") or []
        if extra and item["severity"] != "green":
            for line in extra[-6:]:
                st.sidebar.caption(f"• {line}")
    render_jsonl_cap_failures(root, current_wave)


def _sv_cell_html(name: str, kind: str, label: str, dur: str, rate: str) -> str:
    shown = rate or ("100%" if kind in {"ok", "skip"} else "—")
    return (
        f'<div class="sv-cell {kind}">'
        f'<div class="sv-name">{name}</div>'
        f'<div class="sv-time">{dur}</div>'
        f'<div class="sv-rate">{shown}</div>'
        f'<div class="sv-state">{label}</div>'
        f"</div>"
    )


def _classify_stage_cell(
    step: str,
    row: dict,
    *,
    step_now: str | None,
    alarm: str,
    wdir: Path | None,
    oai_fail: bool,
    sidecar: dict,
    progress_by_step: dict[str, str] | None,
    timings: pd.DataFrame,
    now: datetime,
) -> tuple[str, str, str, str]:
    status = str(row.get("status") or "").lower()
    if not row:
        kind, label = "pending", "not started"
    elif step == "bio-image" and bio_row_waiting_turn(row):
        dur = fmt_duration(step_elapsed_s(row, timings, now))
        groups = openai_job_groups(wdir) if wdir else {"inflight": [], "done": []}
        if groups["inflight"]:
            return "run", "GENERATION", dur, f"{len(groups['inflight'])} batch(es) at OpenAI"
        if groups["done"]:
            return "run", "DRAWN · collect at end", dur, f"{len(groups['done'])} batch(es) done"
        return "hold", "WAITING TURN", dur, "sends when OpenAI has room"
    elif oai_fail and step == "bio-image":
        kind, label = "bad", "FAILED"
    elif step == "bio-image" and status in {"running", "submitted"}:
        bio_phase, _ = describe_bio_phase(wdir, wave_id=wdir.name if wdir else "")
        if bio_phase == "upload":
            kind, label = "run", "UPLOADING"
        elif bio_phase == "wait_queue":
            kind, label = "run", "WAITING QUEUE"
        elif bio_phase == "generation":
            kind, label = "run", "GENERATION"
        elif bio_phase == "catchup":
            kind, label = "run", "CATCH-UP"
        elif bio_phase == "failed":
            kind, label = "bad", "FAILED"
        else:
            kind, label = "run", "IN PROGRESS"
    elif alarm and step == step_now and status in {"running", "submitted"}:
        kind, label = "bad", "STALLED"
    elif status == "running":
        kind, label = "run", "IN PROGRESS"
    elif status == "submitted":
        kind, label = "run", "waiting on Batch"
    elif status == "failed":
        kind, label = "bad", "failed"
    elif status == "partial":
        kind, label = "skip", "partial"
    elif status in {"ok", "merge_ok"}:
        kind, label = "ok", status
    elif status in {"skipped_all_ok", "dry_run", "empty"}:
        kind, label = "skip", status
    else:
        kind, label = "idle", status or "—"
    dur = fmt_duration(step_elapsed_s(row, timings, now) if row else None)
    rate = (progress_by_step or {}).get(step) or ""
    if step == "bio-image" and str(sidecar.get("step") or "") == "bio-image" and status in LIVE_STATUSES:
        phase = str(sidecar.get("phase") or "")
        done = sidecar.get("done")
        total = sidecar.get("total")
        if phase == "openai_upload":
            label = "UPLOADING"
            if done is not None and total:
                rate = f"{int(done):,}/{int(total):,} files"
        elif phase in {"openai_pack"}:
            label = "PACKING"
        elif phase in {"openai_batches", "openai_poll", "poll"}:
            label = "GENERATION"
            if done is not None and total:
                rate = rate or f"{int(done):,}/{int(total):,}"
    return kind, label, dur, rate


def _bio_image_ended_at(latest: dict) -> datetime | None:
    row = latest.get("bio-image") or {}
    ended = _parse_ts(row.get("t_end"))
    if ended is None:
        return None
    if ended.tzinfo is None:
        ended = ended.replace(tzinfo=timezone.utc)
    return ended


def _row_started_after(row: dict, after: datetime | None) -> bool:
    if not row or after is None:
        return False
    started = _parse_ts(row.get("t_start")) or _parse_ts(row.get("t_end"))
    if started is None:
        return False
    if started.tzinfo is None:
        started = started.replace(tzinfo=timezone.utc)
    return started > after


def _classify_bio_after_cell(
    step: str,
    latest: dict,
    *,
    wdir: Path | None,
    step_now: str | None,
    alarm: str,
    oai_fail: bool,
    sidecar: dict,
    progress_by_step: dict[str, str] | None,
    timings: pd.DataFrame,
    now: datetime,
) -> tuple[str, str, str, str]:
    """Place→LMM on the Bio row. PCM's same step names stay on the PCM row."""
    bio_row = latest.get("bio-image") or {}
    bio_status = str(bio_row.get("status") or "").lower()
    if not bio_row:
        return "pending", "waiting images", "—", "—"
    if bio_status in {"empty", "skipped_all_ok", "dry_run"}:
        return "skip", bio_status, "—", "—"
    if _overlap_pending_bio(wdir) or bio_status in {"running", "submitted"} or bio_row_waiting_turn(bio_row):
        return "pending", "waiting images", "—", "—"
    if _overlap_bio_awaiting_placement(wdir):
        return "hold", "HOLD — run later", "—", "—"
    row = latest.get(step) or {}
    if not _row_started_after(row, _bio_image_ended_at(latest)):
        return "hold", "HOLD — run later", "—", "—"
    return _classify_stage_cell(
        step,
        row,
        step_now=step_now,
        alarm=alarm,
        wdir=wdir,
        oai_fail=oai_fail,
        sidecar=sidecar,
        progress_by_step=progress_by_step,
        timings=timings,
        now=now,
    )


def is_bio_pass_row(row: dict, *, bio_end: datetime | None, overlap_pending: bool) -> bool:
    """True when a run_status line came from the `bio` pass (Place→LMM on the Bio row).

    Newer runners write track=bio|pcm. Older lines have no track: a Place→LMM line that
    started after Bio images were collected is the Bio pass (never while overlap still waits on Bio).
    """
    track = str(row.get("track") or "").strip().lower()
    if track in {"bio", "pcm"}:
        return track == "bio"
    if overlap_pending or str(row.get("step") or "") not in TRACK_BIO_AFTER:
        return False
    return _row_started_after(row, bio_end)


def split_latest_by_track(
    run_status: pd.DataFrame, *, bio_end: datetime | None, overlap_pending: bool
) -> tuple[dict[str, dict], dict[str, dict]]:
    """(latest PCM/shared line per step, latest Bio-pass line per step)."""
    pcm: dict[str, dict] = {}
    bio: dict[str, dict] = {}
    if run_status.empty or "step" not in run_status.columns:
        return pcm, bio
    for _, raw in run_status.iterrows():
        row = {k: raw.get(k, "") for k in run_status.columns}
        step = str(row.get("step") or "").strip()
        if not step:
            continue
        target = bio if is_bio_pass_row(row, bio_end=bio_end, overlap_pending=overlap_pending) else pcm
        target.setdefault(step, []).append(row)
    pcm_out = {step: _pick_display_step_row(rows) for step, rows in pcm.items()}
    bio_out = {step: _pick_display_step_row(rows) for step, rows in bio.items()}
    return pcm_out, bio_out


def _sv_track_html(track_id: str, title: str, cells: list[str]) -> str:
    return (
        f'<div class="sv-track sv-track-{track_id}">'
        f'<div class="sv-track-title">{title}</div>'
        f'<div class="sv-row">{"".join(cells)}</div>'
        f"</div>"
    )


def render_stage_view(
    run_status: pd.DataFrame,
    timings: pd.DataFrame,
    progress_by_step: dict[str, str] | None = None,
    wdir: Path | None = None,
) -> str:
    now = datetime.now(timezone.utc)
    latest = latest_by_step(run_status)
    pcm_latest, bio_latest = split_latest_by_track(
        run_status,
        bio_end=_bio_image_ended_at(latest),
        overlap_pending=_overlap_pending_bio(wdir) or _overlap_bio_awaiting_placement(wdir),
    )
    step_now, inferred, alarm = live_or_inferred_step(run_status, wdir)
    if inferred and step_now:
        prev_i = STEP_ORDER.index(step_now) - 1
        prev = latest.get(STEP_ORDER[prev_i]) or {} if prev_i >= 0 else {}
        start = _parse_ts(prev.get("t_end")) or now
        if start.tzinfo is None:
            start = start.replace(tzinfo=timezone.utc)
        latest[step_now] = {
            "step": step_now,
            "status": "running",
            "t_start": start.isoformat(),
        }
        if not bio_latest:
            pcm_latest[step_now] = latest[step_now]
    live = [step_now] if step_now else []
    oai_fail = openai_job_failed(wdir)
    sidecar = load_step_progress(wdir) if wdir else {}

    hb = load_heartbeat(wdir) if wdir else {}
    bio_live = str(hb.get("phase") or "") == "bio_track" or str(hb.get("extra") or "") == "bio_track"

    def cells_for(steps: tuple[str, ...], *, pcm_row: bool = False) -> list[str]:
        out = []
        for step in steps:
            row = (pcm_latest if pcm_row else latest).get(step) or {}
            kind, label, dur, rate = _classify_stage_cell(
                step,
                row,
                step_now=step_now,
                alarm=alarm,
                wdir=wdir,
                oai_fail=oai_fail,
                sidecar=sidecar,
                progress_by_step=progress_by_step,
                timings=timings,
                now=now,
            )
            if (
                pcm_row
                and bio_live
                and step in TRACK_BIO_AFTER
                and kind == "run"
            ):
                kind, label = "ok", "ok (PCM done)"
            out.append(_sv_cell_html(STEP_SHORT.get(step, step), kind, label, dur, rate))
        return out

    shared = cells_for(TRACK_SHARED)
    pcm = cells_for(TRACK_PCM, pcm_row=True)
    if wdir is not None:
        from secondary_duplicate_delivery import wave_secondary_copy_board_stats

        sc = wave_secondary_copy_board_stats(wdir, PROD_ROOT)
        if sc.duplicates > 0:
            if sc.copied_ok >= sc.duplicates:
                sc_kind, sc_label = "ok", f"{sc.copied_ok:,}/{sc.duplicates:,}"
            elif sc.copied_ok > 0:
                sc_kind, sc_label = "run", f"{sc.copied_ok:,}/{sc.duplicates:,}"
            elif not sc.has_eng_final:
                sc_kind, sc_label = "pending", "after LMM"
            else:
                sc_kind, sc_label = "hold", f"0/{sc.duplicates:,}"
            sc_rate = f"{sc.unique_primaries:,} prim · {sc.progress_pct:.0f}%"
            pcm.append(
                _sv_cell_html(
                    "P→S copy",
                    sc_kind,
                    sc_label,
                    "—",
                    sc_rate,
                )
            )
    bio = []
    kind, label, dur, rate = _classify_stage_cell(
        "bio-image",
        latest.get("bio-image") or {},
        step_now=step_now,
        alarm=alarm,
        wdir=wdir,
        oai_fail=oai_fail,
        sidecar=sidecar,
        progress_by_step=progress_by_step,
        timings=timings,
        now=now,
    )
    bio.append(_sv_cell_html("Bio image", kind, label, dur, rate))
    bio_view = dict(latest)
    for step in TRACK_BIO_AFTER:
        bio_view[step] = bio_latest.get(step) or {}
    for step in TRACK_BIO_AFTER:
        kind, label, dur, rate = _classify_bio_after_cell(
            step,
            bio_view,
            wdir=wdir,
            step_now=step_now,
            alarm=alarm,
            oai_fail=oai_fail,
            sidecar=sidecar,
            progress_by_step=None,
            timings=timings,
            now=now,
        )
        bio.append(_sv_cell_html("Bio " + STEP_SHORT.get(step, step), kind, label, dur, rate))

    running = live
    now_txt = (
        f'<span style="color:#991b1b"><b>Idle</b> — no worker is processing this wave.</span>'
        if alarm
        else (
            f"Now: <b>{running[-1]}</b> — yellow cell is the worker step."
            + (
                " PCM and Bio are separate rows. Bio image can stay yellow while PCM place/judge/LMM is live."
                if _overlap_pending_bio(wdir)
                else (
                    " PCM row can go green through LMM. Bio Place→LMM stays HOLD until you run those commands."
                    if _overlap_bio_awaiting_placement(wdir)
                    else " Yellow = live step. PCM and Bio boxes are independent."
                )
            )
            if running
            else "No step in progress. Green = done. Grey = not started. Orange HOLD = Bio place→LMM not run yet."
        )
    )
    return (
        f'<div class="sv-wrap"><div class="sv-now">{now_txt}</div>'
        + _sv_track_html("shared", "Shared", shared)
        + _sv_track_html("pcm", "PCM (Physics / Chemistry / Maths)", pcm)
        + _sv_track_html("bio", "Bio (images now · place → LMM later)", bio)
        + '<div class="sv-legend">'
        + '<span class="sv-cell ok mini">done</span>'
        + '<span class="sv-cell run mini">running / Batch</span>'
        + '<span class="sv-cell hold mini">Bio waiting turn / HOLD</span>'
        + '<span class="sv-cell skip mini">skipped</span>'
        + '<span class="sv-cell pending mini">not started</span>'
        + '<span class="sv-cell bad mini">failed</span>'
        + "</div></div>"
    )


def _series(df: pd.DataFrame, col: str) -> pd.Series:
    if col not in df.columns:
        return pd.Series([""] * len(df), index=df.index, dtype="object")
    return df[col].map(lambda v: normalize_field(v))


def _lower(df: pd.DataFrame, col: str) -> pd.Series:
    return _series(df, col).str.lower()


def identity_series(df: pd.DataFrame) -> pd.Series:
    if "batch_line_id" in df.columns:
        existing = _series(df, "batch_line_id")
        if existing.ne("").any():
            return existing
    return pd.Series(
        [batch_line_id(row, i) for i, row in df.iterrows()],
        index=df.index,
        dtype="object",
    )


def _wave_sort_key(wave_id: str) -> int:
    m = re.match(r"^w(\d+)$", (wave_id or "").strip().lower())
    return int(m.group(1)) if m else 10**9


def list_waves(root: Path) -> list[str]:
    """Canonical waves only: ``w001``…``w999`` with ``working.parquet`` (excludes typo ``w0010`` dirs)."""
    waves = waves_root_dir(root)
    if not waves.is_dir():
        return []
    names: list[str] = []
    for path in waves.iterdir():
        name = path.name
        if not path.is_dir() or name.startswith("_"):
            continue
        if len(name) != 4 or not name.startswith("w") or not name[1:].isdigit():
            continue
        if not (path / "working.parquet").is_file():
            continue
        names.append(name)
    return sorted(names, key=_wave_sort_key)


def load_csv(path: Path) -> pd.DataFrame:
    if not path.is_file():
        return pd.DataFrame()
    try:
        return pd.read_csv(path)
    except Exception:
        return pd.DataFrame()


def load_step_progress(wdir: Path) -> dict:
    path = wdir / "step_progress.json"
    if not path.is_file():
        return {}
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        return data if isinstance(data, dict) else {}
    except Exception:
        return {}


def count_local_pngs(wdir: Path) -> int:
    folder = wdir / "images" / "question_images"
    if not folder.is_dir():
        return 0
    return sum(1 for p in folder.iterdir() if p.suffix.lower() in {".png", ".jpg", ".jpeg", ".webp"})


def live_step_progress(
    wdir: Path,
    df: pd.DataFrame | None,
    run_status: pd.DataFrame,
) -> tuple[float, str, dict[str, str], str]:
    """Fraction 0–1 for the Streamlit bar, caption, per-cell % labels, and live step id."""
    labels: dict[str, str] = {}
    n = len(df) if df is not None else 0
    gcs_n = 0
    if df is not None and n:
        gcs_n = int(_series(df, "question_image_gcs_uri").str.startswith("gs://").sum())
        labels["ingest"] = f"{n:,}"
        labels["images"] = f"{gcs_n:,}/{n:,}"
    sidecar = load_step_progress(wdir)
    local_n = count_local_pngs(wdir)
    latest = latest_by_step(run_status)
    step_now, inferred, alarm = live_or_inferred_step(run_status, wdir)

    frac = 0.0
    caption = "No live step to measure yet."
    if alarm:
        return 0.0, alarm, labels, (latest_job(run_status).get("step") or "ingest")
    # Stale sidecar from images must not hide classifier Vertex progress.
    sidecar_step = str(sidecar.get("step") or "")
    vertex_sidecar = (
        sidecar.get("source") == "wave_board_vertex_poll"
        or str(sidecar.get("phase") or "") in {"vertex_poll", "vertex_done", "poll"}
        or sidecar.get("succeeded") is not None
    )
    if sidecar_step and step_now and sidecar_step != step_now and not vertex_sidecar:
        sidecar = {}
        sidecar_step = ""
    if sidecar.get("total") and sidecar_step and (not step_now or sidecar_step == step_now):
        try:
            done = int(sidecar.get("done") or 0)
            total = int(sidecar.get("total") or 0)
            frac = min(1.0, done / total) if total else 0.0
            phase = str(sidecar.get("phase") or "")
            failed = sidecar.get("failed")
            succeeded = sidecar.get("succeeded")
            extra = str(sidecar.get("extra") or "")
            if failed is not None or succeeded is not None:
                ok_n = int(succeeded or 0)
                fail_n = int(failed or 0)
                pending_n = int(sidecar.get("incomplete") or max(0, total - ok_n - fail_n))
                labels[sidecar_step] = f"{ok_n:,} ok · {fail_n:,} fail"
                if sidecar_step == "materialize":
                    caption = (
                        f"Materialize PCM PNG: **{ok_n:,} rendered**, **{fail_n:,} bad SVG** — "
                        f"{done:,} / {total:,} ({frac:.0%}). {extra}"
                    )
                elif sidecar_step == "bio-image":
                    labels[sidecar_step] = f"gen {ok_n:,} ok · {fail_n:,} fail"
                    caption = (
                        f"**Bio GENERATION** (OpenAI drawing PNGs): **{ok_n:,} ok**, **{fail_n:,} fail**, "
                        f"{pending_n:,} pending — {done:,}/{total:,} lines ({frac:.0%}). {extra}"
                    )
                else:
                    caption = (
                        f"`{sidecar_step}` live Batch: **{ok_n:,} succeeded**, **{fail_n:,} failed**, "
                        f"{pending_n:,} still pending — {done:,} / {total:,} processed ({frac:.0%}). "
                        "Same numbers Vertex Console shows while the job is Running. Funnel stays 0 until merge."
                    )
            elif sidecar_step == "bio-image" and phase == "openai_upload":
                labels[sidecar_step] = f"upload {done:,}/{total:,}"
                caption = (
                    f"**Bio UPLOAD** — sending question images to OpenAI Files "
                    f"(not drawing yet): **{done:,} / {total:,}** ({frac:.0%}). {extra}"
                )
            elif sidecar_step == "bio-image" and phase in {"openai_pack", "openai_batches"}:
                labels[sidecar_step] = f"batches {done:,}/{total:,}"
                caption = (
                    f"**Bio GENERATION batches** — upload finished. "
                    f"Shards submitted **{done:,} / {total:,}** ({frac:.0%}). {extra}"
                )
            else:
                labels[sidecar_step] = f"{sidecar.get('pct', round(frac * 100, 1))}%"
                caption = f"`{sidecar_step}` {phase}: {done:,} / {total:,} ({frac:.0%})"
            return frac, caption, labels, sidecar_step
        except (TypeError, ValueError):
            pass

    if step_now == "images":
        if n and local_n < n:
            frac = min(1.0, local_n / n)
            labels["images"] = f"disk {local_n:,}/{n:,}"
            caption = (
                f"Images — local download {local_n:,} / {n:,} ({frac:.0%}). "
                "GCS URIs appear in parquet only when the images step finishes."
            )
        elif n and gcs_n:
            frac = min(1.0, gcs_n / n)
            labels["images"] = f"gcs {gcs_n:,}/{n:,}"
            caption = f"Images — GCS URIs {gcs_n:,} / {n:,} ({frac:.0%})."
        elif n and local_n >= n and gcs_n < n:
            frac = 0.92
            labels["images"] = f"disk {local_n:,}/{n:,} · GCS…"
            caption = (
                f"Images — {local_n:,} files on disk. GCS PUT still running "
                "(parquet gs:// updates at the end)."
            )
        else:
            caption = "Images in progress. Waiting for local PNGs or parquet."
        return frac, caption, labels, "images"

    if step_now in BATCH_STEPS:
        hb = load_heartbeat(wdir)
        remote = str(hb.get("extra") or "").strip()
        row = latest.get(step_now) or {}
        start = _parse_ts(row.get("t_start")) or _parse_ts(hb.get("ts"))
        elapsed = "—"
        if start:
            if start.tzinfo is None:
                start = start.replace(tzinfo=timezone.utc)
            elapsed = fmt_duration(max(0.0, (datetime.now(timezone.utc) - start).total_seconds()))
        parts = [
            f"{STEP_SHORT.get(step_now, step_now)} is with the vendor (Vertex or OpenAI Batch).",
        ]
        if remote:
            parts.append(f"Remote state: {remote}.")
        if elapsed != "—":
            parts.append(f"Elapsed on this wave: {elapsed}.")
        parts.append(
            "Line counts appear here every poll (~30s) from the runner — Streamlit does not call Vertex."
        )
        return 0.0, " ".join(parts), labels, step_now

    if step_now:
        caption = f"Live step `{step_now}`."
        return 0.35, caption, labels, step_now

    last = latest_job(run_status)
    last_step = str(last.get("step") or "ingest")
    last_st = str(last.get("status") or "").lower()
    if last_st in DONE_STATUSES:
        frac = 1.0
        caption = f"Last finished step `{last_step}` is complete. No next step inferred."
        return frac, caption, labels, last_step
    if n and gcs_n:
        frac = min(1.0, gcs_n / n)
        caption = f"Question images in GCS: {gcs_n:,} / {n:,}."
        return frac, caption, labels, "images"
    return frac, caption, labels, last_step or "ingest"


def _parse_json_obj(raw: str) -> dict:
    text = (raw or "").strip()
    if not text:
        return {}
    try:
        payload = json.loads(text)
    except json.JSONDecodeError:
        return {}
    if isinstance(payload, list) and payload:
        payload = payload[0]
    return payload if isinstance(payload, dict) else {}


def _nested_yn(payload: dict, *path: str) -> str:
    cur: object = payload
    for key in path:
        if not isinstance(cur, dict):
            return ""
        cur = cur.get(key)
    return str(cur or "").strip().lower()


def quality_stats(df: pd.DataFrame) -> dict:
    required = _lower(df, "diagram_required")
    classified = required.isin(YES | NO)
    yes = required.isin(YES)
    n_cls = int(classified.sum())
    n_yes = int(yes.sum())
    yes_pct = (100.0 * n_yes / n_cls) if n_cls else None
    verd = _lower(df, "tech_judge_overall_verdict")
    verd_retry = _lower(df, "tech_judge_overall_verdict_after_retry")
    judged = yes & verd.isin(PASS | FAIL)
    n_judged = int(judged.sum())
    n_pass = int((yes & verd.isin(PASS)).sum())
    n_fail = int((yes & verd.isin(FAIL)).sum())
    fpy = (100.0 * n_pass / n_judged) if n_judged else None
    n_retry_done = int((yes & verd.isin(FAIL) & verd_retry.isin(PASS | FAIL)).sum())
    n_retry_pass = int((yes & verd.isin(FAIL) & verd_retry.isin(PASS)).sum())
    recovery = (100.0 * n_retry_pass / n_fail) if n_fail else None
    return {
        "n_cls": n_cls,
        "n_yes": n_yes,
        "yes_pct": yes_pct,
        "n_judged": n_judged,
        "n_pass": n_pass,
        "n_fail": n_fail,
        "fpy": fpy,
        "n_retry_done": n_retry_done,
        "n_retry_pass": n_retry_pass,
        "recovery": recovery,
    }


def classifier_yes_generation_mix(df: pd.DataFrame) -> tuple[pd.DataFrame, dict[str, int]]:
    """Yes rows by subject, plus how many will hit pcm-svg vs bio-image."""
    empty = pd.DataFrame(columns=["subject", "yes", "goes_to"])
    totals = {"n_cls": 0, "n_yes": 0, "n_pcm": 0, "n_bio": 0, "n_other": 0}
    if df.empty or "diagram_required" not in df.columns:
        return empty, totals
    required = _lower(df, "diagram_required")
    classified = required.isin(YES | NO)
    yes = required.isin(YES)
    totals["n_cls"] = int(classified.sum())
    totals["n_yes"] = int(yes.sum())
    if not classified.any():
        return empty, totals
    subj = _series(df, "subject").replace("", "(blank)")
    subj_l = subj.str.strip().str.lower()
    totals["n_bio"] = int((yes & (subj_l == "biology")).sum())
    totals["n_pcm"] = int((yes & subj_l.isin(PCM_SUBJECTS)).sum())
    totals["n_other"] = max(0, totals["n_yes"] - totals["n_pcm"] - totals["n_bio"])
    if not yes.any():
        return empty, totals

    def goes_to(name: str) -> str:
        sl = str(name).strip().lower()
        if sl == "biology":
            return "bio-image (OpenAI)"
        if sl in PCM_SUBJECTS:
            return "pcm-svg (Vertex)"
        return "(not generated)"

    counts = (
        subj[yes]
        .value_counts()
        .rename_axis("subject")
        .reset_index(name="yes")
    )
    counts["goes_to"] = counts["subject"].map(goes_to)
    return counts, totals


def judge_fail_pareto(df: pd.DataFrame) -> pd.DataFrame:
    """Fail rows broken down by frozen judge Yes/No checks — not invented label buckets."""
    required = _lower(df, "diagram_required")
    verd = _lower(df, "tech_judge_overall_verdict")
    fail = required.isin(YES) & verd.isin(FAIL)
    if not fail.any() or "tech_judge_json" not in df.columns:
        return pd.DataFrame(columns=["check", "n_failing"])
    counts = {
        "diagram_reflects_solution_content = No": 0,
        "labels_correct_and_placed = No": 0,
        "clean_construction = No": 0,
        "misleading_elements_present = Yes": 0,
        "judge JSON missing / unparsed": 0,
    }
    for raw in df.loc[fail, "tech_judge_json"].tolist():
        payload = _parse_json_obj(normalize_field(raw))
        if not payload:
            counts["judge JSON missing / unparsed"] += 1
            continue
        hit = False
        if _nested_yn(payload, "correctness", "diagram_reflects_solution_content") == "no":
            counts["diagram_reflects_solution_content = No"] += 1
            hit = True
        if _nested_yn(payload, "correctness", "labels_correct_and_placed") == "no":
            counts["labels_correct_and_placed = No"] += 1
            hit = True
        if _nested_yn(payload, "completeness", "clean_construction") == "no":
            counts["clean_construction = No"] += 1
            hit = True
        if _nested_yn(payload, "completeness", "misleading_elements_present") == "yes":
            counts["misleading_elements_present = Yes"] += 1
            hit = True
        if not hit:
            counts["judge JSON missing / unparsed"] += 1
    out = pd.DataFrame({"check": list(counts.keys()), "n_failing": list(counts.values())})
    return out[out["n_failing"] > 0].sort_values("n_failing", ascending=False)


def _lmm_reason(status: str, error: str) -> str:
    text = error or ""
    if "Request blocked" in text or "could not be satisfied" in text:
        return "CDN blocked (too much traffic)"
    m = re.search(r"HTTP (\d{3})", text)
    if m:
        return f"HTTP {m.group(1)} from LMM"
    if "timeout" in text.lower() or "timed out" in text.lower():
        return "timeout"
    if status == "pending_upload":
        return "not uploaded yet"
    return (text[:80] or status or "unknown")


def lmm_failure_summary(checkpoint: pd.DataFrame) -> dict:
    """LMM checkpoint after the step's own auto-retry rounds: what is still not on LMM, and why."""
    empty = {"ok": 0, "failed": 0, "manual_check": 0, "pending": 0, "reasons": pd.DataFrame(), "rows": pd.DataFrame()}
    if checkpoint.empty or "lmm_upload_status" not in checkpoint.columns:
        return empty
    status = _series(checkpoint, "lmm_upload_status").str.lower()
    errors = _series(checkpoint, "lmm_upload_error") if "lmm_upload_error" in checkpoint.columns else pd.Series(
        "", index=checkpoint.index
    )
    ok = status.isin(LMM_OK)
    pending = status.eq("pending_upload")
    bad = ~ok & ~pending
    cdn = errors.str.contains("Request blocked|could not be satisfied", regex=True)
    manual = bad & status.eq("bulk_create_failed") & ~cdn
    rows = checkpoint.loc[bad | pending].copy()
    rows["reason"] = [_lmm_reason(s, e) for s, e in zip(status[bad | pending], errors[bad | pending])]
    rows["needs"] = [
        "check LMM by hand (material may exist)" if m else "re-run LMM"
        for m in manual[bad | pending]
    ]
    keep = [c for c in ("gds_id", "batch_line_id", "material_id", "lmm_upload_status", "reason", "needs") if c in rows.columns]
    reasons = rows.groupby(["reason", "needs"]).size().reset_index(name="rows") if not rows.empty else pd.DataFrame()
    return {
        "ok": int(ok.sum()),
        "failed": int(bad.sum()),
        "manual_check": int(manual.sum()),
        "pending": int(pending.sum()),
        "reasons": reasons,
        "rows": rows[keep],
    }


def duplicates_count(wdir: Path) -> int:
    path = wdir / "duplicates.csv"
    if not path.is_file():
        return 0
    try:
        return len(pd.read_csv(path, usecols=[0]))
    except Exception:
        return 0


def secondary_mapping_skipped_count(wdir: Path) -> int:
    path = wdir / "secondary_mapping_skipped.csv"
    if not path.is_file():
        return 0
    try:
        return len(pd.read_csv(path, usecols=[0]))
    except Exception:
        return 0


def render_lmm_upload_section(checkpoint: pd.DataFrame, wave_id: str) -> None:
    summ = lmm_failure_summary(checkpoint)
    st.subheader("LMM upload")
    if not summ["ok"] and not summ["failed"] and not summ["pending"]:
        st.caption("LMM has not run for this wave yet.")
        return
    still = summ["failed"] + summ["pending"]
    l1, l2, l3 = st.columns(3)
    with l1:
        kpi("On LMM", f"{summ['ok']:,}", "Uploaded (PNG, or PNG + SVG)")
    with l2:
        kpi("Still failed", f"{still:,}", "After the automatic retry rounds")
    with l3:
        kpi("Check by hand", f"{summ['manual_check']:,}", "Create failed, material may exist")
    if still == 0:
        st.markdown('<div class="banner ok">Every LMM row is uploaded. Nothing to re-run.</div>', unsafe_allow_html=True)
        return
    rerun = still - summ["manual_check"]
    msg = f"**{still:,} row(s) are not on LMM yet.**"
    if rerun:
        msg += (
            f" {rerun:,} can be re-sent safely (only failed rows go again): "
            f"`python wave_runner.py run --wave {wave_id} --from lmm --to lmm`"
        )
    if summ["manual_check"]:
        msg += (
            f" {summ['manual_check']:,} failed while creating the material for a reason other than a CDN block; "
            "look them up in LMM before re-running so the question does not get a second material."
        )
    st.markdown(f'<div class="banner bad">{msg}</div>', unsafe_allow_html=True)
    if not summ["reasons"].empty:
        st.dataframe(summ["reasons"], hide_index=True, use_container_width=True)
    with st.expander(f"Rows not on LMM ({still:,})"):
        st.dataframe(summ["rows"], hide_index=True, use_container_width=True)


def render_pipeline_blockers_section(
    wdir: Path, df: pd.DataFrame, wave_id: str, *, blockers: pd.DataFrame, n_block: int
) -> None:
    from wave_health import assess_retry_track, format_retry_track_report

    st.subheader(f"Pre-finalize blockers (`{NON_WORKING_FAILURE_PARQUET}`)")
    st.caption(
        "Rows still blocked on ingest → retry (materialize, judge pending, parse ERROR, incomplete retry). "
        "Does **not** include judge quality **Fail** after a finished re-judge. "
        "`dead_letter.csv` is only pre-ingest drops."
    )
    summary = assess_retry_track(df)
    track_line = format_retry_track_report(wave_id, summary).splitlines()[0]
    if summary["complete"] and n_block == 0:
        st.markdown(
            f'<div class="banner ok">{track_line} · No pipeline blockers — OK to run <b>finalize → lmm</b>.</div>',
            unsafe_allow_html=True,
        )
    elif n_block:
        st.markdown(
            f'<div class="banner bad"><b>{n_block:,} blocker row(s)</b> — fix before finalize/LMM. {track_line}</div>',
            unsafe_allow_html=True,
        )
    else:
        st.markdown(
            f'<div class="banner wait">{track_line} — see retry track detail below.</div>',
            unsafe_allow_html=True,
        )
    with st.expander("Retry track detail (PCM Yes)"):
        st.text(format_retry_track_report(wave_id, summary))
    if n_block == 0:
        st.success(f"`waves/{wave_id}/{NON_WORKING_FAILURE_PARQUET}` is empty.")
        return
    if "pipeline_failure_reason" in blockers.columns:
        reasons = (
            blockers["pipeline_failure_reason"]
            .fillna("(unknown)")
            .astype(str)
            .value_counts()
            .rename_axis("pipeline_failure_reason")
            .reset_index(name="n")
        )
        st.bar_chart(reasons.set_index("pipeline_failure_reason"), color="#f59e0b", height=200)
    st.dataframe(blockers, hide_index=True, use_container_width=True)


def campaign_table(root: Path) -> pd.DataFrame:
    rows: list[dict] = []
    for wave_id in list_waves(root):
        wdir = waves_root_dir(root) / wave_id
        work = wdir / "working.parquet"
        rs = load_csv(wdir / "run_status.csv")
        dead = load_csv(wdir / "dead_letter.csv")
        ckpt = load_csv(wdir / "lmm_upload_checkpoint.csv")
        job = latest_job(rs)
        status = (job.get("status") or "idle").lower()
        step = job.get("step") or "—"
        n = classified = yes_n = pass_n = lmm_n = pipeline_blockers = 0
        if work.is_file():
            try:
                import pyarrow.parquet as pq

                n = int(pq.read_metadata(work).num_rows)
                df = read_working_parquet(wdir, WORKING_PIPELINE_STATUS_COLUMNS)
            except Exception:
                df = pd.DataFrame()
                n = len(df)
            if n and not df.empty:
                required = _lower(df, "diagram_required")
                classified = int(required.isin(YES | NO).sum())
                yes_n = int(required.isin(YES).sum())
                verd = _lower(df, "tech_judge_overall_verdict")
                verd_retry = _lower(df, "tech_judge_overall_verdict_after_retry")
                pass_n = int((required.isin(YES) & verd.isin(PASS)).sum())
                pass_n += int((required.isin(YES) & verd.isin(FAIL) & verd_retry.isin(PASS)).sum())
                pipeline_blockers = _campaign_table_blockers(wdir, df)
            if not ckpt.empty and "lmm_upload_status" in ckpt.columns:
                lmm_n = int(_series(ckpt, "lmm_upload_status").str.lower().isin(LMM_OK).sum())
        lmm_summ = lmm_failure_summary(ckpt)
        from secondary_duplicate_delivery import wave_secondary_copy_board_stats

        sc = wave_secondary_copy_board_stats(wdir, root)
        rows.append(
            {
                "wave": wave_id,
                "rows": n,
                "ingested": n,
                "classified": classified,
                "need_diagram": yes_n,
                "diagrams_approved": pass_n,
                "published_lmm": lmm_n,
                "lmm_still_failed": lmm_summ["failed"] + lmm_summ["pending"],
                "pipeline_blockers": pipeline_blockers,
                "duplicates_dropped": duplicates_count(wdir),
                "secondary_mapping_skipped": secondary_mapping_skipped_count(wdir),
                "primary_keys": sc.unique_primaries,
                "primary_copied_to_secondary": sc.copied_ok,
                "dead_letters": len(dead),
                "last_step": step,
                "status": status,
            }
        )
    out = pd.DataFrame(rows)
    if not out.empty and "wave" in out.columns:
        out = out.sort_values("wave", key=lambda s: s.map(_wave_sort_key)).reset_index(drop=True)
    return out


@st.cache_data(ttl=BOARD_PARQUET_CACHE_TTL, show_spinner=False)
def campaign_table_cached(root_s: str, disk_sig: tuple) -> pd.DataFrame:
    return campaign_table(Path(root_s))


@st.cache_data(ttl=BOARD_PARQUET_CACHE_TTL, show_spinner=False)
def pipeline_health_cached(root_s: str, disk_sig: tuple) -> dict:
    return pipeline_health(Path(root_s))


@st.cache_data(ttl=BOARD_PARQUET_CACHE_TTL, show_spinner=False)
def load_campaign_working_cached(root_s: str, disk_sig: tuple) -> pd.DataFrame:
    from campaign_status_board import load_campaign_working

    return load_campaign_working(Path(root_s))


def _file_if_exists(value: str, wdir: Path) -> Path | None:
    text = normalize_field(value)
    if not text:
        return None
    path = Path(text)
    if path.is_file():
        return path
    rel = wdir / text
    if rel.is_file():
        return rel
    return None


def diagram_image_paths(row: pd.Series, wdir: Path) -> list[Path]:
    found: list[Path] = []
    for col in (
        "gpt_image_path",
        "gpt_image_path_retry",
        "bio_solution_png_path",
        "bio_solution_png_path_retry",
    ):
        hit = _file_if_exists(str(row.get(col, "") or ""), wdir)
        if hit and hit not in found:
            found.append(hit)
    for col in ("pcm_diagram_paths", "pcm_diagram_paths_retry"):
        raw = normalize_field(row.get(col, ""))
        if not raw:
            continue
        try:
            parsed = json.loads(raw)
        except json.JSONDecodeError:
            parsed = [p.strip() for p in raw.split(",") if p.strip()]
        if isinstance(parsed, dict):
            parsed = list(parsed.values())
        if not isinstance(parsed, list):
            parsed = [parsed]
        for item in parsed:
            hit = _file_if_exists(str(item), wdir)
            if hit and hit not in found:
                found.append(hit)
    return found


def render_identity_card(row: pd.Series, wdir: Path) -> None:
    ident = normalize_field(row.get("_id")) or batch_line_id(row, 0)
    subject = normalize_field(row.get("subject")) or "—"
    required = normalize_field(row.get("diagram_required")) or "(not classified)"
    verd = normalize_field(row.get("tech_judge_overall_verdict")) or "—"
    verd_r = normalize_field(row.get("tech_judge_overall_verdict_after_retry"))
    stage = f"Judge {verd}" + (f" · retry {verd_r}" if verd_r else "")
    st.markdown(f"**{ident}** · {subject} · classifier **{required}** · {stage}")
    sol = (
        normalize_field(row.get("solution_with_image"))
        or normalize_field(row.get("bot_response_solution"))
        or "(no solution text on this row yet)"
    )
    payload = _parse_json_obj(normalize_field(row.get("tech_judge_json_after_retry"))) or _parse_json_obj(
        normalize_field(row.get("tech_judge_json"))
    )
    issues = ""
    if payload:
        issues = (
            normalize_field((payload.get("correctness") or {}).get("issues") if isinstance(payload.get("correctness"), dict) else "")
            or normalize_field((payload.get("completeness") or {}).get("issues") if isinstance(payload.get("completeness"), dict) else "")
        )
    c1, c2, c3 = st.columns(3)
    with c1:
        st.caption("Solution text")
        st.text_area("solution", sol[:8000], height=280, label_visibility="collapsed")
    with c2:
        st.caption("Question image / generated diagram")
        qimg = _file_if_exists(str(row.get("question_image_path", "") or ""), wdir)
        if not qimg:
            folder = wdir / "images" / "question_images"
            for ext in (".png", ".jpg", ".jpeg", ".webp"):
                cand = folder / f"{ident}{ext}"
                if cand.is_file():
                    qimg = cand
                    break
        if qimg:
            st.image(str(qimg), caption="Question PNG")
        else:
            st.info("No local question PNG yet (images step still writing, or path empty).")
        diagrams = diagram_image_paths(row, wdir)
        if diagrams:
            st.image(str(diagrams[0]), caption=diagrams[0].name)
        else:
            svg = normalize_field(row.get("svg_code_retry")) or normalize_field(row.get("svg_code"))
            if svg:
                st.code(svg[:2500], language="xml")
            else:
                st.caption("No generated diagram file yet (after pcm-svg / bio / materialize).")
    with c3:
        st.caption("Judge verdict & critique")
        if not payload:
            st.info("Judge JSON empty until the judge step merges.")
        else:
            st.markdown(f"**overall_verdict:** `{payload.get('overall_verdict') or verd}`")
            corr = payload.get("correctness") if isinstance(payload.get("correctness"), dict) else {}
            comp = payload.get("completeness") if isinstance(payload.get("completeness"), dict) else {}
            st.write(
                {
                    "diagram_reflects_solution_content": corr.get("diagram_reflects_solution_content"),
                    "labels_correct_and_placed": corr.get("labels_correct_and_placed"),
                    "clean_construction": comp.get("clean_construction"),
                    "misleading_elements_present": comp.get("misleading_elements_present"),
                }
            )
            if issues:
                st.markdown(issues)
            st.caption("No confidence score in the frozen judge JSON.")


def funnel_rows(
    df: pd.DataFrame,
    checkpoint: pd.DataFrame,
    *,
    wdir: Path | None = None,
    waves_root: Path | None = None,
) -> pd.DataFrame:
    n = len(df)
    subject = _lower(df, "subject")
    required = _lower(df, "diagram_required")
    classified = required.isin(YES | NO)
    yes = required.isin(YES)
    pcm = yes & subject.isin(PCM_SUBJECTS)
    bio = yes & (subject == "biology")
    pcm_svg_ok = _lower(df, "pcm_svg_batch_status") == "ok"
    if "svg_code" in df.columns:
        svg = _series(df, "svg_code")
        pcm_ready = pcm & (pcm_svg_ok | (svg.ne("") & ~svg.str.upper().str.startswith("ERROR")))
    else:
        pcm_ready = pcm & pcm_svg_ok
    bio_ready = bio & (
        _series(df, "gpt_image_gcs_uri").str.startswith("gs://")
        | _series(df, "gpt_image_path").ne("")
    )
    gcs_q = _series(df, "question_image_gcs_uri").str.startswith("gs://")
    if "solution_with_image" in df.columns:
        sol = _series(df, "solution_with_image").str.lower()
        placed = yes & sol.str.contains("<diagram_", regex=False)
    else:
        placed = yes & (_lower(df, "placement_batch_status") == "ok")
    verd = _lower(df, "tech_judge_overall_verdict")
    verd_retry = _lower(df, "tech_judge_overall_verdict_after_retry")
    judged_pass = yes & verd.isin(PASS)
    judged_fail = yes & verd.isin(FAIL)
    retry_done = judged_fail & verd_retry.isin(PASS | FAIL)
    finalized = _series(df, "pipeline_status").ne("")
    n_blockers = len(frame_pipeline_failures(df))

    lmm_ok = 0
    if not checkpoint.empty and "lmm_upload_status" in checkpoint.columns:
        lmm_ok = int(_series(checkpoint, "lmm_upload_status").str.lower().isin(LMM_OK).sum())

    stages = [
        ("In this wave", n, "Rows pulled from ClickHouse into this slice."),
        ("Question image in GCS", int(gcs_q.sum()), "Ready for Gemini Batch (gs:// URI)."),
        ("Classified Yes / No", int(classified.sum()), "Classifier merge has written a decision."),
        ("Needs a diagram (Yes)", int(yes.sum()), "These continue to PCM or Biology."),
        ("PCM SVG ready", int(pcm_ready.sum()), "Physics / Chemistry / Maths SVG on the row."),
        ("Biology PNG ready", int(bio_ready.sum()), "gpt-image-2 file or GCS URI present."),
        ("Placement in solution", int(placed.sum()), "Solution text contains a <diagram_…> tag."),
        ("Judge Pass", int(judged_pass.sum()), "First-pass technical judge."),
        ("Judge Fail", int(judged_fail.sum()), "Eligible for the retry step."),
        ("Retry judged", int(retry_done.sum()), "Fail rows that have a retry verdict."),
        (
            "Pipeline blockers (pre-finalize)",
            n_blockers,
            "Rows in non_working_failure.parquet — step/infra, not judge quality Fail.",
        ),
        ("Final status set", int(finalized.sum()), "finalize has written pipeline_status."),
        ("Uploaded to LMM", lmm_ok, "Verified PNGs in the LMM checkpoint."),
    ]
    if wdir is not None and waves_root is not None:
        from secondary_duplicate_delivery import wave_secondary_copy_board_stats

        sc = wave_secondary_copy_board_stats(wdir, waves_root)
        if sc.duplicates > 0:
            stages.extend(
                [
                    (
                        "Secondary duplicates (ingest skip)",
                        sc.duplicates,
                        "Rows in secondary_mapping_skipped.csv — need primary solution in Eng_final.",
                    ),
                    (
                        "Unique primary keys (for those dups)",
                        sc.unique_primaries,
                        "Distinct canonical primary question_id::version_id in the mapping file.",
                    ),
                    (
                        "Primary→secondary copied in Eng_final",
                        sc.copied_ok,
                        "Secondaries whose Eng_final solution matches the canonical primary delivery.",
                    ),
                    (
                        "Primary→secondary still pending",
                        sc.pending,
                        f"Run eng-final-secondary-copy after LMM ({sc.progress_pct:.0f}% done).",
                    ),
                ]
            )
    out = pd.DataFrame(stages, columns=["stage", "count", "meaning"])
    out["pct_of_wave"] = (out["count"] / n * 100).round(1) if n else 0.0
    return out


VERTEX_MAX_LINES = 200_000
VERTEX_MAX_BYTES = 1 * 1024**3
OPENAI_MAX_LINES = 50_000
OPENAI_MAX_BYTES = 200 * 1024**2
LINE_COUNT_MAX_BYTES = 32 * 1024**2


def _backend_for_jsonl(path: Path) -> str:
    folder = path.parent.name.lower()
    if "bio" in folder:
        return "openai"
    return "vertex"


def _count_jsonl_lines(path: Path) -> int | None:
    if path.stat().st_size > LINE_COUNT_MAX_BYTES:
        return None
    n = 0
    with path.open(encoding="utf-8", errors="replace") as fh:
        for line in fh:
            if line.strip():
                n += 1
    return n


def jsonl_limit_rows(wdir: Path) -> pd.DataFrame:
    """One row per Batch input JSONL: size vs Vertex 1 GB / OpenAI 200 MB."""
    jobs = wdir / "batch_jobs"
    rows: list[dict] = []
    if jobs.is_dir():
        files = sorted(jobs.rglob("input*.jsonl"))
    else:
        files = []
    for path in files:
        if not path.is_file() or ".audit." in path.name:
            continue
        backend = _backend_for_jsonl(path)
        max_lines = OPENAI_MAX_LINES if backend == "openai" else VERTEX_MAX_LINES
        max_bytes = OPENAI_MAX_BYTES if backend == "openai" else VERTEX_MAX_BYTES
        nbytes = path.stat().st_size
        sidecar = path.with_name(path.name + ".audit.json")
        lines = None
        notes = ""
        ts = ""
        if sidecar.is_file():
            try:
                payload = json.loads(sidecar.read_text(encoding="utf-8"))
                lines = int(payload.get("lines") or 0)
                notes = str(payload.get("notes") or "")
                ts = str(payload.get("ts") or "")
                if payload.get("backend"):
                    backend = str(payload["backend"])
                    max_lines = int(payload.get("max_lines") or max_lines)
                    max_bytes = int(payload.get("max_bytes") or max_bytes)
            except Exception:
                pass
        if lines is None:
            lines = _count_jsonl_lines(path)
        over_bytes = nbytes > max_bytes
        over_lines = lines is not None and lines > max_lines
        ok = not over_bytes and not over_lines
        pct_bytes = (nbytes / max_bytes * 100) if max_bytes else 0.0
        pct_lines = (lines / max_lines * 100) if lines is not None and max_lines else 0.0
        used = max(pct_bytes, pct_lines)
        try:
            rel = str(path.relative_to(wdir))
        except ValueError:
            rel = str(path)
        mb = nbytes / (1024**2)
        cap = f"{max_lines:,} lines / {max_bytes / 1024**2:.0f} MB"
        size = f"{mb:.2f} MB" if mb < 1024 else f"{nbytes / 1024**3:.3f} GB"
        rows.append(
            {
                "file": rel,
                "API": "OpenAI Batch" if backend == "openai" else "Vertex Batch",
                "lines": f"{lines:,}" if lines is not None else "(file >32 MB; dry-run for line count)",
                "size": size,
                "limit": cap,
                "used_%": round(used, 1),
                "verdict": "OK" if ok else "BLOCKED",
                "checked": ts[:19].replace("T", " ") if ts else "from disk (no dry-run yet)",
                "notes": notes,
            }
        )
    return pd.DataFrame(rows)


def latest_job(run_status: pd.DataFrame) -> dict[str, str]:
    if run_status.empty:
        return {}
    row = run_status.iloc[-1]
    return {k: str(row.get(k, "") or "") for k in run_status.columns}


def inject_css() -> None:
    st.markdown(
        """
<style>
@import url('https://fonts.googleapis.com/css2?family=DM+Sans:wght@400;500;600;700&family=JetBrains+Mono:wght@400;500&display=swap');
html, body, [class*="css"] { font-family: "DM Sans", sans-serif; }
.stApp { background: #fafafa; color: #09090b; }
#MainMenu, footer, header { visibility: hidden; }
div[data-testid="stToolbar"] { display: none; }
.block-container { padding-top: 1.4rem; max-width: 1320px; }
.kpi-card, .info-card {
  background: #fff;
  border: 1px solid #e4e4e7;
  border-radius: 12px;
  padding: 1.25rem 1.35rem;
  box-shadow: 0 1px 2px rgba(9,9,11,0.04);
  min-height: 6.2rem;
}
.kpi-label { color: #71717a; font-size: 0.8rem; font-weight: 500; letter-spacing: 0.02em; }
.kpi-value { font-family: "JetBrains Mono", monospace; font-size: 1.85rem; font-weight: 500; margin-top: 0.35rem; }
.kpi-hint { color: #71717a; font-size: 0.78rem; margin-top: 0.35rem; }
.banner {
  border-radius: 12px;
  padding: 0.95rem 1.2rem;
  margin: 0.4rem 0 1rem 0;
  border: 1px solid #e4e4e7;
  background: #fff;
}
.banner.wait { border-color: #f59e0b; background: #fffbeb; }
.banner.ok { border-color: #22c55e; background: #f0fdf4; }
.banner.bad { border-color: #ef4444; background: #fef2f2; }
.banner.idle { background: #fff; }
.sv-wrap { margin: 1.2rem 0 0.4rem 0; }
.sv-now { font-size: 0.95rem; margin-bottom: 0.65rem; }
.sv-track { margin: 0 0 0.75rem 0; }
.sv-track-title {
  font-size: 0.78rem; font-weight: 700; letter-spacing: 0.02em;
  color: #3f3f46; margin: 0 0 0.35rem 0;
}
.sv-track-pcm .sv-track-title { color: #1d4ed8; }
.sv-track-bio .sv-track-title { color: #9a3412; }
.sv-row {
  display: flex; gap: 6px; overflow-x: auto; padding-bottom: 6px;
}
.sv-cell {
  flex: 1 0 92px;
  min-height: 5.4rem;
  border-radius: 8px;
  border: 1px solid #e4e4e7;
  background: #f4f4f5;
  padding: 0.55rem 0.45rem;
  text-align: center;
}
.sv-cell.ok { background: #dcfce7; border-color: #86efac; }
.sv-cell.run { background: #fef3c7; border-color: #f59e0b; animation: svpulse 1.4s ease-in-out infinite; }
.sv-cell.hold { background: #ffedd5; border-color: #fdba74; color: #9a3412; }
.sv-cell.skip { background: #e0f2fe; border-color: #7dd3fc; }
.sv-cell.bad { background: #fee2e2; border-color: #fca5a5; }
.sv-cell.pending { background: #f4f4f5; color: #71717a; }
.sv-cell.idle { background: #fff; }
.sv-cell.mini { flex: 0 0 auto; min-height: 0; padding: 0.2rem 0.5rem; font-size: 0.72rem; }
.sv-name { font-size: 0.72rem; font-weight: 600; }
.sv-time { font-family: "JetBrains Mono", monospace; font-size: 1.05rem; margin: 0.25rem 0 0.1rem 0; }
.sv-state { font-size: 0.68rem; color: #52525b; word-break: break-word; }
.sv-legend { display: flex; gap: 8px; flex-wrap: wrap; margin-top: 8px; }
.sv-rate { font-family: "JetBrains Mono", monospace; font-size: 0.68rem; color: #18181b; min-height: 1.1rem; }
.sig-wrap {
  background: #fff; border: 1px solid #e4e4e7; border-radius: 12px;
  padding: 0.95rem 1.15rem; margin: 0 0 1rem 0;
}
.sig-title { font-weight: 600; margin-bottom: 0.5rem; }
.sig-chips { display: flex; gap: 8px; flex-wrap: wrap; margin-bottom: 0.65rem; }
.sig-chip {
  font-family: "JetBrains Mono", monospace; font-size: 0.85rem; font-weight: 600;
  padding: 0.25rem 0.65rem; border-radius: 999px; border: 1px solid #e4e4e7;
}
.sig-chip.green { background: #dcfce7; border-color: #86efac; }
.sig-chip.amber { background: #fef3c7; border-color: #f59e0b; }
.sig-chip.red { background: #fee2e2; border-color: #ef4444; color: #991b1b; }
.sig-chip.here { box-shadow: 0 0 0 3px #2563eb55; }
.sig-row { border-radius: 8px; padding: 0.55rem 0.7rem; margin: 0.35rem 0; font-size: 0.88rem; }
.sig-row.red { background: #fef2f2; border: 1px solid #fecaca; }
.sig-row.amber { background: #fffbeb; border: 1px solid #fde68a; }
.sig-row.info { background: #eff6ff; border: 1px solid #93c5fd; color: #1e3a8a; }
.sig-row.hi { outline: 2px solid #2563eb; }
.sig-detail { font-family: "JetBrains Mono", monospace; font-size: 0.75rem; color: #52525b; margin-top: 0.25rem; word-break: break-word; }
.sig-ok { color: #166534; margin: 0.2rem 0; }
.sig-note { color: #71717a; font-size: 0.75rem; margin: 0.5rem 0 0 0; }
@keyframes svpulse { 0%,100% { box-shadow: 0 0 0 0 rgba(245,158,11,0.35); } 50% { box-shadow: 0 0 0 4px rgba(245,158,11,0.12); } }
h1 { font-size: 1.55rem !important; font-weight: 700 !important; }
h2, h3 { font-weight: 600 !important; }
.mono { font-family: "JetBrains Mono", monospace; font-size: 0.85rem; }
</style>
        """,
        unsafe_allow_html=True,
    )


def kpi(label: str, value: str, hint: str) -> None:
    st.markdown(
        f'<div class="kpi-card"><div class="kpi-label">{label}</div>'
        f'<div class="kpi-value">{value}</div>'
        f'<div class="kpi-hint">{hint}</div></div>',
        unsafe_allow_html=True,
    )


def _load_campaign_status_board():
    """Import campaign_status_board; reload once if Streamlit still has a pre-edit module cached."""
    import importlib
    import sys

    mod_name = "campaign_status_board"
    csb = sys.modules.get(mod_name)
    if csb is None:
        import campaign_status_board as csb  # noqa: F401
    if not hasattr(csb, "summarize_pipeline_blockers"):
        csb = importlib.reload(csb)
    return csb


def render_campaign_status_waves(root: Path) -> None:
    try:
        csb = _load_campaign_status_board()
    except ImportError as exc:
        st.error(f"Cannot import campaign_status_board: {exc}")
        st.stop()
    if not hasattr(csb, "summarize_pipeline_blockers"):
        loaded = getattr(csb, "__file__", "(unknown)")
        st.error(
            "campaign_status_board in this Python process has no summarize_pipeline_blockers. "
            f"Loaded module: `{loaded}` · expected: `{_repo_root.PIPELINE_DIR / 'cli' / 'campaign_status_board.py'}`. "
            "**Stop and restart** the Streamlit process (Reload now is not enough)."
        )
        st.stop()

    st.title("Campaign status — all waves")
    st.caption(
        "Disk snapshot from `waves/wNNN/working.parquet` (slim columns only — still ~300k+ rows). "
        "Judge Pass/Fail on **diagram Yes** rows. LMM counts appear after `wave_runner.py lmm`. "
        "Turn **Status waves** off when you only need one wave — much faster."
    )
    waves = csb.list_wave_dirs(root)
    if not waves:
        st.warning("No `working.parquet` under waves/.")
        return

    disk_sig = _wave_disk_signature(root)
    with st.spinner("Loading campaign parquet…"):
        df = load_campaign_working_cached(str(root), disk_sig)

    st.subheader("Stream families (ingested working set)")
    stream_tbl = csb.summarize_stream_totals(df)
    st.dataframe(stream_tbl, hide_index=True, use_container_width=True)

    ch = csb.load_clickhouse_mapping_summary(root)
    if not ch.empty:
        st.caption("ClickHouse servable mix (JEE Mains stream — from `STREAM_JEE_MAINS_campaign_summary.csv`)")
        st.dataframe(ch, hide_index=True, use_container_width=True)

    ingest = csb.load_ingest_identity_summary(root)
    if not ingest.empty:
        st.caption("Campaign ingest: primary vs not-in-mapping vs duplicates removed")
        st.dataframe(ingest, hide_index=True, use_container_width=True)

    st.subheader("Per wave (all subjects)")
    subject_df = csb.summarize_subject_block(df)
    wave_tbl = csb.summarize_wave_totals(subject_df)
    st.dataframe(wave_tbl, hide_index=True, use_container_width=True)

    st.subheader("Per wave × subject")
    st.dataframe(subject_df, hide_index=True, use_container_width=True)

    st.subheader("Work remaining")
    rem = csb.work_remaining_summary(df)
    p_pending = rem.get("pipeline_pending", 0)
    p_block = rem.get("pipeline_blockers", 0)
    k1, k2, k3, k4 = st.columns(4)
    with k1:
        p_net = rem.get("pipeline_pending_excl_blockers", p_pending)
        kpi(
            "Pipeline pending",
            f"{p_pending:,}",
            f"In-flight (≈{p_net:,} excl. rows also in blockers)",
        )
    with k2:
        kpi("Pipeline blockers", f"{p_block:,}", "Fix before finalize / LMM")
    with k3:
        kpi("LMM not started", f"{rem.get('lmm_not_started', 0):,}", "Empty lmm_upload_status")
    with k4:
        kpi("Diagram Yes total", f"{rem.get('diagram_yes_total', 0):,}", "Classifier Yes across campaign")

    st.markdown("**Pipeline pending by subject**")
    st.caption(
        "Rows where `pipeline_status` is **pending** (mostly Bio not started yet on PCM-first overlap, "
        "plus judge/materialize not finished). Not the same as blockers below."
    )
    pend_tbl = csb.summarize_pipeline_pending_by_subject(df)
    if pend_tbl.empty:
        st.success("No diagram-Yes rows in pipeline pending.")
    else:
        st.dataframe(pend_tbl, hide_index=True, use_container_width=True)

    st.markdown("**Pipeline blockers**")
    st.caption(
        "Same set as each wave’s `non_working_failure.parquet` — infrastructure / step failures only "
        "(e.g. materialize missing PNG, incomplete retry after judge Fail)."
    )
    block_tbl = csb.summarize_pipeline_blockers(df)
    if block_tbl.empty:
        st.success("No pipeline blockers across waves.")
    else:
        if "pipeline_failure_reason" in block_tbl.columns:
            reason_counts = (
                block_tbl.groupby(["pipeline_failure_reason", "blocker_message"], dropna=False)
                .size()
                .reset_index(name="n_rows")
                .sort_values("n_rows", ascending=False)
            )
            st.dataframe(reason_counts, hide_index=True, use_container_width=True)
        st.dataframe(block_tbl, hide_index=True, use_container_width=True)

    with st.expander("Work remaining (raw counts)"):
        st.json(rem)

    st.subheader("LMM URL hygiene")
    st.caption(
        "**Public in solution** = `lmm-bucket-public` URLs embedded in `solution_final`. "
        "**SVG sidecar** = `lmm_diagram_svg_url` on row (may not be in solution text). "
        "**Duplicate PNG URL** = same `lmm_diagram_png_url` on multiple question keys."
    )
    dup = csb.duplicate_lmm_png_urls(df)
    if dup.empty:
        st.success("No duplicate `lmm_diagram_png_url` values across rows (or LMM not run yet).")
    else:
        st.dataframe(dup, hide_index=True, use_container_width=True)

    st.caption(f"Waves included: {', '.join(waves)} · {len(df):,} total rows")


def _init_board_product() -> str:
    if "wave_board_product" not in st.session_state:
        raw = (os.environ.get("SVG_PIPELINE_PRODUCT") or "jee_mains").strip().lower()
        st.session_state.wave_board_product = raw if raw in CAMPAIGN_DIRS else "jee_mains"
    product = st.session_state.wave_board_product
    os.environ["SVG_PIPELINE_PRODUCT"] = product
    return product


def _render_campaign_stream_picker() -> str:
    """Choose JEE / Pre Medical / PNCF — same board, different waves_* directory."""
    product = _init_board_product()
    labels = [label for label, _ in BOARD_CAMPAIGN_STREAMS]
    keys = [key for _, key in BOARD_CAMPAIGN_STREAMS]
    try:
        active_label = labels[keys.index(product)]
    except ValueError:
        active_label = product
        st.session_state.wave_board_product = "jee_mains"
        product = _init_board_product()

    st.sidebar.markdown("**Campaign stream**")
    wroot = waves_root_dir(PROD_ROOT, product)
    st.sidebar.caption(
        f"Active: **{active_label}** · `{wroot.relative_to(PROD_ROOT)}`"
    )
    if st.sidebar.toggle(
        "Switch stream",
        value=False,
        help="Show JEE Mains, Pre Medical, and PNCF Prenurture buttons (like picking a reload target).",
    ):
        c1, c2, c3 = st.sidebar.columns(3)
        for col, (label, key) in zip((c1, c2, c3), BOARD_CAMPAIGN_STREAMS, strict=True):
            if col.button(
                label,
                key=f"wave_board_stream_{key}",
                use_container_width=True,
                type="primary" if key == product else "secondary",
            ):
                if st.session_state.wave_board_product != key:
                    st.session_state.wave_board_product = key
                    os.environ["SVG_PIPELINE_PRODUCT"] = key
                    st.cache_data.clear()
                    st.rerun()
    return product


def main() -> None:
    st.set_page_config(page_title="SVG wave board", layout="wide", initial_sidebar_state="expanded")
    try:
        from dotenv import load_dotenv

        load_dotenv(PROD_ROOT.parent.parent / ".env")
        load_dotenv(PROD_ROOT / ".env")
    except ImportError:
        pass
    inject_css()

    _render_campaign_stream_picker()
    st.sidebar.markdown("**Wave board**")
    waves = list_waves(PROD_ROOT)
    if not waves:
        waves = ["w001"]
    wave_id = st.sidebar.selectbox("Wave", waves, index=_default_wave_index(waves))
    status_shelf_on = _active_shelf() == "status"
    campaign_status = st.sidebar.toggle(
        "Status waves",
        value=status_shelf_on,
        help="On: campaign-wide status tables. Off: per-wave board for the wave selected above.",
    )
    if campaign_status != status_shelf_on:
        _set_view_shelf("status" if campaign_status else "logs")
        st.rerun()
    last_wave = st.session_state.get("wave_board_last_wave")
    if last_wave is None:
        st.session_state.wave_board_last_wave = wave_id
    elif status_shelf_on and last_wave != wave_id:
        st.session_state.wave_board_last_wave = wave_id
        _set_view_shelf("logs")
        st.rerun()
    else:
        st.session_state.wave_board_last_wave = wave_id
    try:
        if str(st.query_params.get("wave") or "") != wave_id:
            st.query_params["wave"] = wave_id
    except Exception:
        pass
    if "wave_board_show_campaign_table" not in st.session_state:
        st.session_state.wave_board_show_campaign_table = False
    st.sidebar.toggle(
        "Campaign table (all waves)",
        key="wave_board_show_campaign_table",
        help="Per-wave rows / classified / diagrams / LMM / status (one table). Turn off if the board feels slow.",
    )
    live_refresh = st.sidebar.toggle(
        f"Live refresh ({BOARD_AUTO_REFRESH_S}s)",
        value=False,
        help="Poll Vertex Batch for the selected wave only (off = faster load).",
    )
    poll_errors: list[str] = []
    if live_refresh:
        poll_errors = _throttled_vertex_poll(PROD_ROOT, [wave_id])
    if poll_errors:
        st.sidebar.error(
            "**Vertex live poll failed** — progress bar will not match GCP console until this is fixed:\n\n"
            + poll_errors[0][:400]
        )
    if st.sidebar.button("Reload now", use_container_width=True):
        st.rerun()
    if live_refresh:
        now = time.time()
        last = st.session_state.get("board_auto_ts")
        if last is None:
            st.session_state.board_auto_ts = now
        elif now - float(last) >= BOARD_AUTO_REFRESH_S:
            st.session_state.board_auto_ts = now
            st.rerun()
        wait = max(0.0, BOARD_AUTO_REFRESH_S - (now - float(st.session_state.get("board_auto_ts", now))))
        st.sidebar.caption(f"Vertex Batch polled live · next refresh ~{wait:.0f}s")
    else:
        st.sidebar.caption("Live refresh off — Reload now to poll Vertex once for this wave.")
    q = st.sidebar.text_input("Find question", placeholder="question_id or qid__version_id")
    render_sidebar_buttons(PROD_ROOT, wave_id)

    if _active_shelf() == "status":
        render_campaign_status_waves(PROD_ROOT)
        return

    wdir = waves_root_dir(PROD_ROOT) / wave_id
    work_path = wdir / "working.parquet"
    run_status = load_csv(wdir / "run_status.csv")
    dead = load_csv(wdir / "dead_letter.csv")
    checkpoint = load_csv(wdir / "lmm_upload_checkpoint.csv")
    timings = load_csv(wdir / "batch_stage_timings.csv")

    st.title("Bot solution diagrams")
    st.caption(
        "Production wave view for managers. Each row is one ClickHouse "
        f"`question_id{IDENTITY_SEP}version_id`. Models are frozen; this page only shows progress."
    )

    job = latest_job(run_status)
    status = (job.get("status") or "").lower()
    step = job.get("step") or "—"
    step_now, inferred_now, stop_alarm = live_or_inferred_step(run_status, wdir)
    oai = load_openai_job(wdir)
    oai_fail = openai_job_failed(wdir)
    if not work_path.is_file():
        cls = "idle"
        msg = (
            f"No `working.parquet` for **{wave_id}** yet. On Chinmay run "
            f"`python wave_runner.py ingest --wave {wave_id} --limit 50` then refresh."
        )
    elif oai_fail:
        cls = "bad"
        _, bio_md = describe_bio_phase(wdir, wave_id=wave_id)
        msg = bio_md or (
            f"**OpenAI Bio Batch FAILED** (`{oai.get('batch_id') or 'unknown'}`). "
            f"{oai.get('error') or oai.get('status')}."
        )
    elif stop_alarm:
        if (step_now or step) == "bio-image" or str(job.get("step") or "") == "bio-image":
            phase, bio_md = describe_bio_phase(wdir, wave_id=wave_id)
            hb = load_heartbeat(wdir)
            if heartbeat_pid_alive(hb) or phase in {"upload", "wait_queue", "generation", "catchup"}:
                cls = "wait"
                msg = bio_md or (
                    "**Bio worker is alive.** Generation may not have started yet (upload or org queue)."
                )
            else:
                cls = "bad"
                msg = bio_md or stop_alarm
        else:
            cls = "bad"
            msg = stop_alarm
    elif status == "failed":
        cls = "bad"
        msg = f"**Last step failed:** `{step}`. Open dead letters below. Other rows may still be fine."
    elif step_now:
        cls = "wait"
        msg = (
            f"**Now running: `{step_now}`**"
            + (" (inferred: last `run_status` row is still the previous step)." if inferred_now else ".")
            + " Yellow cell at the bottom is this step."
        )
        if step_now == "bio-image":
            _, bio_md = describe_bio_phase(wdir, wave_id=wave_id)
            if bio_md:
                msg = bio_md
        elif _overlap_pending_bio(wdir) and step_now in {"pcm-svg", "materialize", "placement", "judge", "retry", "finalize", "lmm"}:
            msg += (
                " **Overlap is on:** Bio images may still be in OpenAI or already caught up. "
                "This track is PCM (through LMM). Bio placement/judge is not started."
            )
    elif status == "running":
        cls = "wait"
        elapsed = fmt_duration(step_elapsed_s(job, timings, datetime.now(timezone.utc)))
        msg = f"**Now running: `{step}`** ({elapsed} so far). Yellow cell at the bottom is this step."
    elif bio_row_waiting_turn(job):
        cls = "wait"
        msg = BIO_WAITING_TURN_MD
    elif status == "submitted":
        cls = "wait"
        msg = (
            f"**Vertex Batch running** (`{step}`) — live succeeded/failed counts under **Live progress** "
            "(polled from GCP every ~30s). Yes/No funnel updates after **merge-only**."
        )
    elif status in {"ok", "merge_ok", "skipped_all_ok", "dry_run"}:
        cls = "ok"
        msg = f"Last recorded step: **{step}** ({job.get('status') or 'ok'})."
        if _overlap_bio_awaiting_placement(wdir):
            cls = "wait"
            msg = (
                "**PCM path is through LMM. Bio is images only.** "
                "Start Bio placement → LMM when you want: "
                + _bio_after_pcm_lmm_commands(wave_id)
            )
    else:
        cls = "idle"
        msg = f"Wave **{wave_id}**. Run a step in tmux; this page will catch up on refresh."
    st.markdown(f'<div class="banner {cls}">{msg}</div>', unsafe_allow_html=True)

    df_preview = None
    if work_path.is_file():
        try:
            df_preview = read_working_parquet(wdir, WORKING_PIPELINE_STATUS_COLUMNS)
        except Exception:
            df_preview = None
    frac, prog_caption, progress_labels, live_step = live_step_progress(wdir, df_preview, run_status)
    pct = int(round(min(1.0, max(0.0, float(frac))) * 100))
    step_name = STEP_SHORT.get(live_step, live_step or "Ingest")
    step_why = STEP_EXPLAIN.get(live_step, "runs this pipeline stage for the selected wave")
    batch_live = (not stop_alarm) and live_step in BATCH_STEPS
    sidecar_now = load_step_progress(wdir)
    sidecar_matches = str(sidecar_now.get("step") or "") == str(live_step or "")
    live_failed = sidecar_now.get("failed") if sidecar_matches else None
    live_ok = sidecar_now.get("succeeded") if sidecar_matches else None
    live_pending = sidecar_now.get("incomplete") if sidecar_matches else None
    live_total = sidecar_now.get("total") if sidecar_matches else None
    st.subheader("Live progress")
    if stop_alarm:
        st.markdown("**Job idle.** Stage completion is unchanged until a worker is started again.")
    elif batch_live:
        bio_phase = str(sidecar_now.get("phase") or "") if sidecar_matches else ""
        if live_step == "bio-image" and bio_phase == "openai_upload":
            st.markdown("**In progress — Bio UPLOAD** (question PNGs → OpenAI Files). Not generating yet.")
            u1, u2 = st.columns(2)
            with u1:
                kpi("Uploaded", f"{int(sidecar_now.get('done') or 0):,}", "Rows processed")
            with u2:
                kpi("Of", f"{int(sidecar_now.get('total') or 0):,}", "Biology Yes this wave")
        elif live_step == "bio-image" and bio_phase in {"openai_pack", "openai_batches"}:
            st.markdown("**In progress — Bio GENERATION batches** (upload finished).")
            u1, u2 = st.columns(2)
            with u1:
                kpi("Shards in", f"{int(sidecar_now.get('done') or 0):,}", "Submitted to OpenAI")
            with u2:
                kpi("Shards total", f"{int(sidecar_now.get('total') or 0):,}", "After pack")
        elif live_step == "bio-image":
            phase_id, bio_md = describe_bio_phase(wdir, wave_id=wave_id)
            st.markdown(bio_md or f"**In progress** — **{step_name}** ({step_why}).")
            if phase_id == "wait_queue":
                st.caption("Generation has not started on this wave. Other waves still occupy the shared 1M gpt-image-2 queue.")
        else:
            st.markdown(f"**In progress** — **{step_name}** ({step_why}).")
        if live_ok is not None or live_failed is not None:
            m1, m2, m3, m4 = st.columns(4)
            with m1:
                kpi("Succeeded", f"{int(live_ok or 0):,}", "Vendor line ok")
            with m2:
                kpi("Failed", f"{int(live_failed or 0):,}", "Same as Console failed")
            with m3:
                kpi("Pending", f"{int(live_pending or 0):,}", "Not finished yet")
            with m4:
                kpi("Submitted", f"{int(live_total or 0):,}", "This Batch job")
    else:
        st.markdown(
            f"**{pct}%** percentage completed for step — **{step_name}** ({step_why})."
        )
    if not stop_alarm and (not batch_live or (live_total and int(live_total) > 0)):
        st.progress(min(1.0, max(0.0, float(frac))))
    st.caption(prog_caption)
    oai_live = load_openai_jobs(wdir)
    if oai_live and (live_step == "bio-image" or any(str(j.get("status") or "").lower() in {"in_progress", "validating", "finalizing"} for j in oai_live)):
        bits = []
        for job in oai_live:
            bid = str(job.get("batch_id") or "")
            if not bid:
                continue
            bits.append(f"`{bid}` {job.get('status') or ''} {job.get('jsonl') or ''}".strip())
        if bits:
            st.caption("OpenAI batches: " + " · ".join(bits))

    if st.session_state.get("wave_board_show_campaign_table"):
        camp = campaign_table_cached(str(PROD_ROOT), _wave_disk_signature(PROD_ROOT))
        if not camp.empty:
            pulled = int(camp["rows"].sum())
            campaign_frac = min(1.0, pulled / CAMPAIGN_TARGET_ROWS) if CAMPAIGN_TARGET_ROWS else 0.0
            st.subheader("Campaign (all waves on disk)")
            st.caption(
                f"Pulled into wave folders: **{pulled:,}** / **{CAMPAIGN_TARGET_ROWS:,}** servable rows "
                f"({campaign_frac:.1%}). This is files on Chinmay, not a live ClickHouse remaining-count. "
                "**Published** = LMM checkpoint, not `processing_status`."
            )
            st.progress(campaign_frac)
            st.caption(
                "**primary_keys** = unique canonical primaries for this wave's secondary_mapping_skipped rows. "
                "**primary_copied_to_secondary** = secondaries already matching primary delivery in Eng_final "
                "(run `eng-final-secondary-copy` after LMM to raise this)."
            )
            st.dataframe(camp, hide_index=True, use_container_width=True)
    else:
        st.caption(
            "Per-wave summary table is hidden — enable **Campaign table (all waves)** in the sidebar to show it again."
        )

    if not work_path.is_file():
        st.info("After ingest you will see KPIs, a funnel, the job log, and failures.")
        jsonl_tbl = jsonl_limit_rows(wdir)
        if not jsonl_tbl.empty:
            st.subheader("JSONL vs Batch limits")
            st.dataframe(jsonl_tbl, hide_index=True, use_container_width=True)
        show_vendor_batch_ids(wdir, timings, run_status)
        st.subheader("Step timeline")
        st.caption(
            "Jenkins-style boxes: Shared, then a PCM row and a Bio row. "
            "**P→S copy** = primary→secondary Eng_final solution copy (after LMM). "
            "Overlap PCM place/judge/LMM does not turn Bio Place→LMM green."
        )
        st.markdown(render_stage_view(run_status, timings, progress_labels, wdir), unsafe_allow_html=True)
        show_vertex_batch_call_note(wdir, live_step, stalled=bool(stop_alarm))
        return

    if df_preview is not None:
        df = df_preview
    else:
        df = read_working_parquet(wdir, WORKING_PIPELINE_STATUS_COLUMNS)
    df = df.copy()
    df["_id"] = identity_series(df)
    funnel = funnel_rows(df, checkpoint, wdir=wdir, waves_root=PROD_ROOT)
    n = len(df)
    yes_n = int(funnel.loc[funnel["stage"] == "Needs a diagram (Yes)", "count"].iloc[0])
    pass_n = int(funnel.loc[funnel["stage"] == "Judge Pass", "count"].iloc[0])
    lmm_n = int(funnel.loc[funnel["stage"] == "Uploaded to LMM", "count"].iloc[0])
    fail_n = len(dead)
    n_block, blockers_df = wave_blockers_export(wdir, df)

    c1, c2, c3, c4, c5 = st.columns(5)
    with c1:
        kpi("Rows in wave", f"{n:,}", str(wdir.relative_to(PROD_ROOT)))
    with c2:
        kpi("Need a diagram", f"{yes_n:,}", "Classifier = Yes")
    with c3:
        kpi("Judge Pass", f"{pass_n:,}", "First-pass verdict")
    with c4:
        kpi("Pipeline blockers", f"{n_block:,}", NON_WORKING_FAILURE_PARQUET)
    with c5:
        kpi("Dead letters", f"{fail_n:,}", "Pre-ingest drops only")
    n_dups = duplicates_count(wdir)
    n_sec_skip = secondary_mapping_skipped_count(wdir)
    if n_dups:
        st.caption(
            f"Ingest dropped **{n_dups:,}** repeated question(s) (same question_id + version_id). "
            f"Full rows: `waves/{wave_id}/duplicates.csv`."
        )
    if n_sec_skip:
        st.caption(
            f"Ingest skipped **{n_sec_skip:,}** secondary duplicate-mapping id(s). "
            f"Full list: `waves/{wave_id}/secondary_mapping_skipped.csv`."
        )

    render_lmm_upload_section(checkpoint, wave_id)
    render_pipeline_blockers_section(wdir, df, wave_id, blockers=blockers_df, n_block=n_block)

    qs = quality_stats(df)
    st.subheader("Classifier Yes-rate and judge yield")
    st.caption(
        "Yes-rate is the cost driver (PCM / Bio / judge / retry). "
        f"Expected band until we have a baseline: **{EXPECTED_YES_BAND[0]:.0f}–{EXPECTED_YES_BAND[1]:.0f}%** "
        f"(memo used {EXPECTED_YES_PCT:.0f}%). Token/latency totals are in `wave_usage.csv` below "
        "(not on the parquet). FPY and retry recovery appear after judge / retry merge."
    )
    q1, q2, q3, q4 = st.columns(4)
    with q1:
        if qs["yes_pct"] is None:
            kpi("Yes rate", "—", "After classifier merge")
        else:
            kpi("Yes rate", f"{qs['yes_pct']:.1f}%", f"{qs['n_yes']:,} Yes / {qs['n_cls']:,} classified")
    with q2:
        if qs["fpy"] is None:
            kpi("First-pass yield", "—", "After judge merge")
        else:
            kpi("First-pass yield", f"{qs['fpy']:.1f}%", f"{qs['n_pass']:,} Pass / {qs['n_judged']:,} judged")
    with q3:
        if qs["n_fail"] == 0:
            kpi("Retry recovery", "—", "No first-pass Fail yet")
        elif qs["recovery"] is None:
            kpi("Retry recovery", "—", f"{qs['n_fail']:,} Fail; retry not merged")
        else:
            kpi("Retry recovery", f"{qs['recovery']:.1f}%", f"{qs['n_retry_pass']:,} recovered / {qs['n_fail']:,} Fail")
    with q4:
        kpi("Retry judged", f"{qs['n_retry_done']:,}", "Fail rows with a retry verdict")
    if qs["yes_pct"] is not None and not (EXPECTED_YES_BAND[0] <= qs["yes_pct"] <= EXPECTED_YES_BAND[1]):
        st.warning(
            f"Yes-rate {qs['yes_pct']:.1f}% is outside {EXPECTED_YES_BAND[0]:.0f}–{EXPECTED_YES_BAND[1]:.0f}%. "
            "That changes Vertex/OpenAI load for this wave. Confirm classifier merge before assuming a bug."
        )
    if qs["recovery"] is not None and qs["n_fail"] >= 20 and qs["recovery"] < 15:
        st.warning("Retry recovery is under 15% with a meaningful Fail count — retry may be burning Batch without fixing diagrams.")
    pareto = judge_fail_pareto(df)
    if pareto.empty and qs.get("n_fail", 0) > 0 and "tech_judge_json" not in df.columns:
        try:
            pareto = judge_fail_pareto(
                pd.read_parquet(work_path, columns=["diagram_required", "tech_judge_overall_verdict", "tech_judge_json"])
            )
        except Exception:
            pass
    if not pareto.empty:
        st.caption("Judge Fail by frozen JSON checks (a row can count in more than one bar).")
        st.bar_chart(pareto.set_index("check"), color="#ef4444", height=220)

    jsonl_tbl = jsonl_limit_rows(wdir)
    st.subheader("JSONL vs Batch limits")
    st.caption(
        "Each Batch **job** cap: Vertex **200,000 lines / 1 GB** per file; OpenAI **50,000 / 200 MB**. "
        "PNGs are not inside this file (gs:// URIs). **BLOCKED** = would not submit. "
        "Size is from disk now; **OK/BLOCKED** uses line count from a dry-run sidecar when present."
    )
    if jsonl_tbl.empty:
        st.info("No `batch_jobs/*/input*.jsonl` yet. Run `classifier --dry-run` (or later PCM/bio) then refresh.")
    else:
        blocked = jsonl_tbl["verdict"].eq("BLOCKED").any()
        if blocked:
            st.error("At least one JSONL is over the API cap. Do not live-submit that file. Cut `--limit`.")
        else:
            st.success("All JSONL files on disk are under the Batch caps.")
        st.dataframe(jsonl_tbl, hide_index=True, use_container_width=True)

    show_vendor_batch_ids(wdir, timings, run_status)

    st.subheader("Funnel")
    st.caption("Counts are identities that already have that column filled. Empty bar = not merged yet, or not applicable (e.g. Biology rows never get PCM SVG).")
    chart_df = funnel.set_index("stage")[["count"]]
    st.bar_chart(chart_df, color="#2563eb", height=360)
    st.dataframe(
        funnel.rename(columns={"stage": "Stage", "count": "Count", "pct_of_wave": "% of wave", "meaning": "What it means"}),
        hide_index=True,
        use_container_width=True,
    )

    left, right = st.columns(2)
    with left:
        st.subheader("Mix in this wave")
        mix_cols = st.columns(2)
        with mix_cols[0]:
            if "diagram_required" in df.columns:
                vc = _series(df, "diagram_required").replace("", "(blank)").value_counts().rename_axis("diagram_required").reset_index(name="n")
                st.caption("Classifier")
                st.dataframe(vc, hide_index=True, use_container_width=True)
                yes_tbl, yes_tot = classifier_yes_generation_mix(df)
                if yes_tot["n_cls"]:
                    st.caption("Classifier Yes → generation")
                    if yes_tbl.empty:
                        st.caption("No Yes rows — nothing queued for PCM or Bio.")
                    else:
                        st.dataframe(yes_tbl, hide_index=True, use_container_width=True)
                    extra = f" · other Yes {yes_tot['n_other']}" if yes_tot["n_other"] else ""
                    st.caption(
                        f"Will generate: **pcm-svg {yes_tot['n_pcm']}** · "
                        f"**bio-image {yes_tot['n_bio']}** · Yes total {yes_tot['n_yes']}"
                        f"{extra}"
                    )
        with mix_cols[1]:
            if "subject" in df.columns:
                vc = _series(df, "subject").replace("", "(blank)").value_counts().rename_axis("subject").reset_index(name="n")
                st.caption("Subject")
                st.dataframe(vc, hide_index=True, use_container_width=True)
        if "pipeline_status" in df.columns:
            vc = _series(df, "pipeline_status").replace("", "(blank)").value_counts().rename_axis("pipeline_status").reset_index(name="n")
            st.caption("Final pipeline_status")
            st.dataframe(vc, hide_index=True, use_container_width=True)

    with right:
        st.subheader("Job log (`run_status.csv`)")
        st.caption(
            "Overlap: Bio submit, PCM through LMM, then Bio collect (last). "
            "Bio placement→LMM is the `bio` command. "
            "`running` = live. `submitted` = Batch still polling. `held` = Bio waiting its turn at OpenAI (not a failure). "
            "`partial` = some rows failed, parquet was written. "
            "`extra` holds queue / token_limit notes. `n_skipped` = skip-if-ok."
        )
        if run_status.empty:
            st.write("No steps recorded yet.")
        else:
            show = run_status.copy()
            now = datetime.now(timezone.utc)
            durs = []
            for _, row in show.iterrows():
                durs.append(fmt_duration(step_elapsed_s(row.to_dict(), timings, now)))
            show["took"] = durs
            keep = [
                c
                for c in [
                    "took",
                    "t_start",
                    "t_end",
                    "step",
                    "status",
                    "n_in",
                    "n_ok",
                    "n_failed",
                    "n_skipped",
                    "dry_run",
                    "job_name",
                    "error",
                    "extra",
                ]
                if c in show.columns
            ]
            st.dataframe(show[keep].tail(30), hide_index=True, use_container_width=True)
        usage = load_csv(wdir / "wave_usage.csv")
        st.subheader("Tokens and latency (`wave_usage.csv`)")
        st.caption(
            "Written by the runner. Vertex rows have input/output/thinking tokens. "
            "Bio enqueue_est is the 1M-queue estimate. `vendor=wall` is step wall-clock. "
            "Scale with `python wave_runner.py estimate --wave "
            + wave_id
            + " --target-n 600000`."
        )
        if usage.empty:
            st.write("No usage rows yet — they appear after the first finished step.")
        else:
            u_keep = [
                c
                for c in [
                    "ts",
                    "stage",
                    "vendor",
                    "n_rows",
                    "n_ok",
                    "elapsed_s",
                    "input_tokens",
                    "output_tokens",
                    "thinking_tokens",
                    "total_tokens",
                    "enqueue_tokens_est",
                    "n_images",
                    "token_source",
                ]
                if c in usage.columns
            ]
            st.dataframe(usage[u_keep].tail(40), hide_index=True, use_container_width=True)

    st.subheader("Ingest dead letters (`dead_letter.csv`)")
    st.caption("Identities dropped during ingest (never entered `working.parquet`). Mid-pipeline gaps are in the blockers section above.")
    if dead.empty:
        st.success("No dead letters in this wave.")
    else:
        if "error_class" in dead.columns:
            pie = dead["error_class"].fillna("(none)").astype(str).value_counts().rename_axis("error_class").reset_index(name="n")
            st.bar_chart(pie.set_index("error_class"), color="#ef4444", height=220)
        st.dataframe(dead.tail(100), hide_index=True, use_container_width=True)

    st.subheader("Look up an identity")
    st.caption(
        f"Type in the left **Find question** box (`question_id` or `qid{IDENTITY_SEP}vid`). "
        "Card uses local files only; judge pane stays empty until judge merge."
    )
    needle = (q or "").strip()
    if needle:
        lookup = df
        if "solution_with_image" not in df.columns:
            try:
                lookup = pd.read_parquet(work_path)
                lookup["_id"] = identity_series(lookup)
            except Exception:
                lookup = df
        id_col = lookup["_id"].astype(str)
        qid = _series(lookup, "question_id") if "question_id" in lookup.columns else pd.Series("", index=lookup.index)
        hit = lookup[
            id_col.str.contains(needle, case=False, na=False) | qid.astype(str).str.contains(needle, case=False, na=False)
        ]
        if hit.empty:
            st.warning("No match in this wave.")
        else:
            options = hit["_id"].astype(str).tolist()
            pick = options[0] if len(options) == 1 else st.selectbox("Match", options)
            row = hit[hit["_id"].astype(str) == pick].iloc[0]
            render_identity_card(row, wdir)
            cols = [
                c
                for c in [
                    "_id",
                    "question_id",
                    "version_id",
                    "subject",
                    "diagram_required",
                    "pipeline_status",
                    "tech_judge_overall_verdict",
                    "question_image_gcs_uri",
                ]
                if c in hit.columns or c == "_id"
            ]
            st.dataframe(hit[cols].head(50), hide_index=True, use_container_width=True)

    if not checkpoint.empty:
        st.subheader("LMM checkpoint")
        st.dataframe(checkpoint.tail(50), hide_index=True, use_container_width=True)

    st.subheader("Step timeline")
    st.caption(
        "Jenkins-style boxes split by track: Shared, PCM, Bio. "
        "**P→S copy** after LMM shows primary→secondary Eng_final progress (dup count / primaries / %). "
        "Yellow = running. Green = finished. Orange HOLD = Bio place→LMM not started. "
        "Time is wall-clock for that step."
    )
    st.markdown(render_stage_view(run_status, timings, progress_labels, wdir), unsafe_allow_html=True)
    show_vertex_batch_call_note(wdir, live_step, stalled=bool(stop_alarm))

    st.markdown(
        f'<p class="mono">GCS prefix: svg_batch_778k/{wave_id}/ &nbsp;|&nbsp; '
        "manual refresh &nbsp;|&nbsp; does not write ClickHouse</p>",
        unsafe_allow_html=True,
    )


if __name__ == "__main__":
    main()
