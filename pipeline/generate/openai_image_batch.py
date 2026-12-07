"""OpenAI Batch API for gpt-image-2 generate/edit (50% off, 24h window)."""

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

import base64
import json
import os
import time
import urllib.request
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Iterator

from openai import OpenAI

from wave_campaign import waves_root_dir

from jsonl_pack import (
    audit_batch_jsonl,
    estimated_jsonl_line_enqueue_tokens,
    jsonl_utf8_line,
    jsonl_custom_ids,
    resolve_openai_edit_source,
    openai_image_enqueue_token_limit,
    openai_pack_limits,
    pack_serialized_records,
    split_records_by_estimated_enqueue_tokens,
    unique_openai_batch_lines,
    write_jsonl_bytes,
    write_payload_too_large_file,
)


_OAI_FAIL = {"failed", "cancelled", "canceled", "expired"}
_OAI_INFLIGHT = {"validating", "in_progress", "finalizing", "cancelling"}


def openai_batch_is_inflight(status: str) -> bool:
    return str(status or "").lower() in _OAI_INFLIGHT


def openai_batch_is_terminal(status: str) -> bool:
    st = str(status or "").lower()
    return st == "completed" or st in _OAI_FAIL


def batch_has_partial_output(batch: Any) -> bool:
    """Cancelled/expired batches still bill (and return) every request that finished."""
    st = str(getattr(batch, "status", "") or "")
    return st in _OAI_FAIL and bool(getattr(batch, "output_file_id", None))


# One gpt-image-2 shard while request_counts.total is still 0 (not the 1M org cap).
_UNKNOWN_JOB_TOKENS_DEFAULT = 150_000
UNSUBMITTED_SHARDS_NAME = "openai_unsubmitted.json"


def openai_org_enqueue_token_cap() -> int:
    return max(1, int((os.getenv("OPENAI_IMAGE_ORG_ENQUEUE_TOKENS") or "1000000").strip()))


def openai_tokens_per_image_line() -> int:
    return max(1, int((os.getenv("OPENAI_IMAGE_TOKENS_PER_LINE") or "2200").strip()))


def openai_unknown_job_tokens() -> int:
    """Tokens assumed for an inflight job with total=0 (validating). One shard, not 1M."""
    raw = (os.getenv("OPENAI_IMAGE_UNKNOWN_JOB_TOKENS") or str(_UNKNOWN_JOB_TOKENS_DEFAULT)).strip()
    return max(1, int(raw))


def openai_queue_wait_sec() -> float:
    """Max seconds to wait for org room. 0 = wait until room (unattended catch-up)."""
    raw = (os.getenv("OPENAI_IMAGE_QUEUE_WAIT_SEC") or "0").strip()
    return max(0.0, float(raw))


def openai_wait_other_wave_inflight() -> bool:
    raw = (os.getenv("OPENAI_WAIT_OTHER_WAVE") or "1").strip().lower()
    return raw in {"1", "true", "yes", "on"}


def openai_image_quality() -> str:
    raw = (os.getenv("OPENAI_IMAGE_QUALITY") or "low").strip().lower()
    if raw not in {"low", "medium", "high", "auto"}:
        return "low"
    return raw


@contextmanager
def openai_org_submit_lock() -> Iterator[None]:
    """Serialize Batch create across waves so two processes cannot race the 1M cap."""
    import fcntl

    root = _repo_root.REPO_ROOT
    path = Path((os.getenv("OPENAI_SUBMIT_LOCK") or "").strip() or (waves_root_dir(root) / ".openai_submit.lock"))
    path.parent.mkdir(parents=True, exist_ok=True)
    fh = path.open("a+")
    try:
        fcntl.flock(fh.fileno(), fcntl.LOCK_EX)
        yield
    finally:
        try:
            fcntl.flock(fh.fileno(), fcntl.LOCK_UN)
        except Exception:
            pass
        fh.close()


def estimate_jsonl_file_enqueue_tokens(path: Path | str) -> int:
    path = Path(path)
    if not path.is_file():
        return 0
    total = 0
    for line in path.read_text(encoding="utf-8").splitlines():
        if line.strip():
            total += estimated_jsonl_line_enqueue_tokens((line + "\n").encode("utf-8"))
    return total


def mark_openai_job_harvested(stage_dir: Path | str, batch_id: str) -> None:
    """Skip repeat API harvest for batches already downloaded or error-recorded."""
    stage_dir = Path(stage_dir)
    bid = str(batch_id or "").strip()
    if not bid:
        return
    list_path = stage_dir / "openai_jobs.json"
    if not list_path.is_file():
        return
    try:
        raw = json.loads(list_path.read_text(encoding="utf-8"))
    except Exception:
        return
    jobs = raw if isinstance(raw, list) else [raw] if isinstance(raw, dict) else []
    changed = False
    for job in jobs:
        if not isinstance(job, dict):
            continue
        if str(job.get("batch_id") or "").strip() != bid:
            continue
        job["local_harvested"] = True
        job["local_harvested_ts"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        changed = True
        break
    if not changed:
        return
    tmp = list_path.with_suffix(list_path.suffix + ".tmp")
    tmp.write_text(json.dumps(jobs, ensure_ascii=False), encoding="utf-8")
    tmp.replace(list_path)


def reconcile_openai_bio_jobs(
    client: OpenAI,
    stage_dir: Path | str,
    dest_dir: Path | str,
    wdir: Path | str,
    done_ids: set[str] | None = None,
) -> tuple[dict[str, Path], dict[str, str], set[str]]:
    """Refresh registry vs API; harvest terminal batches not yet local_harvested; return ids still in flight."""
    done = set(done_ids or ())
    stage_dir = Path(stage_dir)
    inflight_bids, _done_bids = refresh_openai_job_sidecars(client, stage_dir)
    targets: set[str] = set(inflight_bids)
    for job in load_openai_jobs_list(stage_dir):
        bid = str(job.get("batch_id") or "").strip()
        if not bid or job.get("local_harvested"):
            continue
        if openai_batch_is_terminal(str(job.get("status") or "")):
            targets.add(bid)
    if not targets:
        return {}, {}, set()
    saved, errors, still_ids, _ = harvest_openai_image_jobs(
        client,
        stage_dir,
        dest_dir,
        wdir,
        only_batch_ids=targets,
        done_ids=done,
    )
    return saved, errors, still_ids


def load_openai_jobs_list(stage_dir: Path) -> list[dict[str, Any]]:
    list_path = Path(stage_dir) / "openai_jobs.json"
    if not list_path.is_file():
        return []
    try:
        raw = json.loads(list_path.read_text(encoding="utf-8"))
    except Exception:
        return []
    if isinstance(raw, list):
        return [x for x in raw if isinstance(x, dict)]
    if isinstance(raw, dict):
        return [raw]
    return []


def estimate_inflight_job_enqueue_tokens(
    status: str,
    request_total: int | None,
    *,
    per_line: int | None = None,
    unknown_job_tokens: int | None = None,
) -> int:
    """Tokens one org-queue job occupies.

    OpenAI often reports request_counts.total=0 while status is validating.
    Treat that as a full shard, not 1 line (~2200 tok).
    """
    st = str(status or "").strip().lower()
    if st not in _OAI_INFLIGHT:
        return 0
    per = int(per_line if per_line is not None else openai_tokens_per_image_line())
    unknown = int(unknown_job_tokens if unknown_job_tokens is not None else openai_unknown_job_tokens())
    try:
        n = int(request_total or 0)
    except (TypeError, ValueError):
        n = 0
    if n <= 0:
        return max(1, unknown)
    return n * max(1, per)


def enqueue_block_reason(
    *,
    queued: int,
    shard_tok: int,
    cap: int,
    n_jobs: int,
    other_wave_jobs: int = 0,
    wait_other: bool = False,
    list_error: str = "",
    shard_name: str = "",
) -> str:
    """Empty = create is allowed. Non-empty = hold (wait or persist leftovers)."""
    if str(list_error or "").strip():
        return f"enqueue_list_failed: {str(list_error).strip()[:300]}"
    if wait_other and int(other_wave_jobs or 0) > 0:
        return (
            f"other_wave_inflight: {int(other_wave_jobs)} job(s) on another wave. "
            f"Not creating {shard_name or 'shard'}."
        )
    if int(queued) + int(shard_tok) > int(cap):
        return (
            f"token_limit_held: org queue ~{int(queued):,} + shard ~{int(shard_tok):,} > {int(cap):,}. "
            f"{int(n_jobs)} in_progress job(s). Not creating {shard_name or 'shard'}."
        )
    return ""


def iter_listed_batches(pager: Any) -> Iterator[Any]:
    """Walk OpenAI batch list pages (SDK auto-pager or .data / get_next_page)."""
    if pager is None:
        return
    auto = getattr(pager, "auto_paging_iter", None)
    if callable(auto):
        yield from auto()
        return
    page: Any = pager
    safety = 0
    while page is not None and safety < 200:
        safety += 1
        items = getattr(page, "data", None)
        if items is not None:
            yield from items
            has_next = getattr(page, "has_next_page", None)
            get_next = getattr(page, "get_next_page", None)
            if callable(has_next) and callable(get_next) and has_next():
                page = get_next()
                continue
            break
        if hasattr(page, "__iter__") and not isinstance(page, (str, bytes, dict)):
            yield from page
        break


def count_local_inflight_openai_jobs(
    waves_root: Path | str,
    *,
    exclude_wave: str = "",
    live_batch_ids: set[str] | None = None,
) -> int:
    """Sidecar inflight jobs on other waves. If live_batch_ids is set, ignore stale sidecars."""
    root = Path(waves_root)
    if not root.is_dir():
        return 0
    n = 0
    live = {str(x) for x in live_batch_ids} if live_batch_ids is not None else None
    for wdir in sorted(root.iterdir()):
        if not wdir.is_dir() or wdir.name.startswith("."):
            continue
        if exclude_wave and wdir.name == exclude_wave:
            continue
        for folder in ("bio_image", "bio_retry"):
            for job in load_openai_jobs_list(wdir / "batch_jobs" / folder):
                st = str(job.get("status") or "").lower()
                if st not in _OAI_INFLIGHT:
                    continue
                bid = str(job.get("batch_id") or "")
                if live is not None and (not bid or bid not in live):
                    continue
                n += 1
    return n


def save_unsubmitted_shards(stage_dir: Path | str, jobs: list[tuple[str, str]]) -> Path:
    path = Path(stage_dir) / UNSUBMITTED_SHARDS_NAME
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = [{"endpoint": ep, "path": str(p)} for ep, p in jobs]
    path.write_text(json.dumps(payload, indent=2), encoding="utf-8")
    return path


def load_unsubmitted_shards(stage_dir: Path | str) -> list[tuple[str, str]]:
    path = Path(stage_dir) / UNSUBMITTED_SHARDS_NAME
    if not path.is_file():
        return []
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return []
    if not isinstance(raw, list):
        return []
    out: list[tuple[str, str]] = []
    for row in raw:
        if not isinstance(row, dict):
            continue
        ep = str(row.get("endpoint") or "")
        p = str(row.get("path") or "")
        if p:
            out.append((ep, p))
    return out


def inflight_enqueue_tokens_from_openai(client: OpenAI) -> tuple[int, int, str, list[str]]:
    """Estimate org queue. Returns (tokens, job_count, list_error, live_batch_ids)."""
    jobs = 0
    tokens = 0
    live_ids: list[str] = []
    per = openai_tokens_per_image_line()
    unknown = openai_unknown_job_tokens()
    try:
        pager = client.batches.list(limit=100)
        for batch in iter_listed_batches(pager):
            st = str(getattr(batch, "status", "") or "")
            counts = getattr(batch, "request_counts", None)
            n = int(getattr(counts, "total", 0) or 0) if counts is not None else 0
            job_tok = estimate_inflight_job_enqueue_tokens(
                st, n, per_line=per, unknown_job_tokens=unknown
            )
            if not job_tok:
                continue
            jobs += 1
            tokens += job_tok
            bid = str(getattr(batch, "id", "") or "")
            if bid:
                live_ids.append(bid)
    except Exception as exc:
        print(f"[openai] could not list batches for enqueue estimate: {exc}", flush=True)
        return 0, 0, str(exc), []
    return tokens, jobs, "", live_ids


def refresh_openai_job_sidecars(
    client: OpenAI, stage_dir: Path | str, *, step: str = "bio-image"
) -> tuple[set[str], set[str]]:
    """Re-read every registered job that is not terminal. Returns (inflight batch ids, done batch ids)."""
    stage_dir = Path(stage_dir)
    inflight: set[str] = set()
    done: set[str] = set()
    for job in load_openai_jobs_list(stage_dir):
        bid = str(job.get("batch_id") or "").strip()
        if not bid:
            continue
        st = str(job.get("status") or "").lower()
        if st in {"completed", "expired"} | _OAI_FAIL:
            done.add(bid)
            continue
        try:
            batch = client.batches.retrieve(bid)
        except Exception as exc:
            print(f"[openai] {bid} status check failed: {str(exc)[:200]}", flush=True)
            inflight.add(bid)
            continue
        try:
            write_openai_job_sidecar(batch, jsonl_path=job.get("jsonl") or None, stage_dir=stage_dir, step=step)
        except Exception:
            pass
        if openai_batch_is_inflight(str(getattr(batch, "status", "") or "")):
            inflight.add(bid)
        else:
            done.add(bid)
    return inflight, done


def wait_openai_jobs_terminal(
    client: OpenAI,
    stage_dir: Path | str,
    *,
    interval_s: float = 30.0,
    timeout_s: float = 0.0,
    on_tick: Any = None,
) -> set[str]:
    """Wait until no registered job is validating / in_progress / finalizing.

    Returns the batch ids that were still running when this call started, so the
    caller can download only those. timeout_s 0 = wait until the 24h window ends.
    """
    first, _ = refresh_openai_job_sidecars(client, stage_dir)
    running = set(first)
    deadline = time.time() + timeout_s if timeout_s > 0 else None
    while running:
        print(f"[openai] waiting on {len(running)} Bio batch(es) still at OpenAI", flush=True)
        if callable(on_tick):
            try:
                on_tick(len(running))
            except Exception:
                pass
        if deadline is not None and time.time() >= deadline:
            print("[openai] Bio collect wait deadline reached; leaving the rest in flight", flush=True)
            break
        time.sleep(max(5.0, float(interval_s)))
        running, _ = refresh_openai_job_sidecars(client, stage_dir)
    return first


def harvest_openai_image_jobs(
    client: OpenAI,
    stage_dir: Path,
    dest_dir: Path,
    wdir: Path,
    *,
    only_batch_ids: set[str] | None = None,
    done_ids: set[str] | None = None,
) -> tuple[dict[str, Path], dict[str, str], set[str], list[str]]:
    """Poll known batch ids: download completed PNGs; return ids still in the org queue.

    done_ids already have an image in the parquet: never returned again (first image wins),
    and a batch made only of them is not re-downloaded (nor its usage re-logged).
    """
    done = set(done_ids or ())
    saved: dict[str, Path] = {}
    errors: dict[str, str] = {}
    inflight_ids: set[str] = set()
    job_ids: list[str] = []
    dest_dir = Path(dest_dir)
    dest_dir.mkdir(parents=True, exist_ok=True)
    wdir = Path(wdir)
    jobs = load_openai_jobs_list(stage_dir)
    if only_batch_ids is not None:
        jobs = [j for j in jobs if str(j.get("batch_id") or "").strip() in only_batch_ids]
    print(f"[openai harvest] {len(jobs)} registered job(s) in {Path(stage_dir).name}", flush=True)
    for job in jobs:
        bid = str(job.get("batch_id") or "").strip()
        if not bid:
            continue
        job_ids.append(bid)
        jsonl = str(job.get("jsonl") or "")
        jsonl_path = Path(jsonl) if jsonl else None
        if jsonl_path and not jsonl_path.is_file():
            alt = wdir / jsonl
            jsonl_path = alt if alt.is_file() else jsonl_path
        ids = [str(x) for x in (job.get("custom_ids") or []) if str(x).strip()]
        if not ids and jsonl_path and jsonl_path.is_file():
            ids = jsonl_custom_ids(jsonl_path)
        if job.get("local_harvested") and ids and done.issuperset(ids):
            continue
        if ids and done.issuperset(ids):
            mark_openai_job_harvested(stage_dir, bid)
            continue
        try:
            batch = client.batches.retrieve(bid)
        except Exception as exc:
            print(f"[openai harvest] {bid} retrieve failed: {exc}", flush=True)
            inflight_ids.update(ids)
            continue
        try:
            write_openai_job_sidecar(batch, jsonl_path=jsonl_path)
        except Exception:
            pass
        st = str(getattr(batch, "status", "") or "")
        print(f"[openai harvest] {bid} {st} ids={len(ids)} jsonl={Path(jsonl).name if jsonl else ''}", flush=True)
        if openai_batch_is_inflight(st):
            inflight_ids.update(ids)
            continue
        if st == "completed" or batch_has_partial_output(batch):
            try:
                part, err = download_batch_images(client, batch, dest_dir)
                for cid, path in part.items():
                    if cid not in done and cid not in saved:
                        saved[cid] = path
                errors.update(err)
            except Exception as exc:
                # Billed already: hold these ids (like in-flight) so nothing re-draws them; next harvest retries.
                print(f"[openai harvest] {bid} download failed: {exc}", flush=True)
                inflight_ids.update(cid for cid in ids if cid not in done)
                continue
            mark_openai_job_harvested(stage_dir, bid)
            if st == "completed":
                continue
        if st in _OAI_FAIL:
            err = openai_batch_error_text(batch) or st
            # Unpaid create-then-fail at the 1M enqueue cap: leave ids unmarked so catch-up /
            # background re-queue can redraw; do not treat as a permanent row error.
            if batch_is_empty_enqueue_token_limit_fail(batch, err):
                continue
            for cid in ids:
                if cid not in saved and cid not in done:
                    errors[cid] = err[:500]
            mark_openai_job_harvested(stage_dir, bid)
    for cid in list(errors):
        if cid in saved or cid in done:
            errors.pop(cid)
    return saved, errors, inflight_ids, job_ids


def openai_batch_error_text(batch: Any) -> str:
    err = getattr(batch, "errors", None)
    if err is None:
        return ""
    data = getattr(err, "data", None)
    if data:
        parts = []
        for item in data:
            parts.append(str(getattr(item, "message", None) or item))
        return " | ".join(parts)[:2000]
    if isinstance(err, dict):
        return json.dumps(err, ensure_ascii=False)[:2000]
    return str(err)[:2000]


def _error_text_is_enqueue_token_limit(text: str) -> bool:
    low = str(text or "").lower()
    return "enqueued token" in low or "token_limit" in low


def batch_request_total(batch: Any) -> int:
    counts = getattr(batch, "request_counts", None)
    if counts is None and isinstance(batch, dict):
        try:
            return int(batch.get("total") or 0)
        except (TypeError, ValueError):
            return 0
    try:
        return int(getattr(counts, "total", 0) or 0) if counts is not None else 0
    except (TypeError, ValueError):
        return 0


def batch_is_empty_enqueue_token_limit_fail(batch: Any, error_text: str | None = None) -> bool:
    """True when create was accepted then Failed with 0 lines (org 1M queue) — unpaid, safe to re-send."""
    if isinstance(batch, dict):
        st = str(batch.get("status") or "").lower()
        err = error_text if error_text is not None else str(batch.get("error") or "")
        total = batch_request_total(batch)
    else:
        st = str(getattr(batch, "status", "") or "").lower()
        err = error_text if error_text is not None else openai_batch_error_text(batch)
        total = batch_request_total(batch)
    if st not in _OAI_FAIL:
        return False
    if total > 0:
        return False
    if getattr(batch, "output_file_id", None) if not isinstance(batch, dict) else batch.get("output_file_id"):
        return False
    return _error_text_is_enqueue_token_limit(err)


def _resolve_job_jsonl_path(stage_dir: Path, job: dict[str, Any]) -> Path | None:
    raw = str(job.get("jsonl") or "").strip()
    if not raw:
        return None
    path = Path(raw)
    if path.is_file():
        return path
    wdir = Path(stage_dir).parent.parent
    alt = wdir / raw
    if alt.is_file():
        return alt
    name = Path(raw).name
    local = Path(stage_dir) / name
    return local if local.is_file() else None


def _jsonl_has_live_or_paid_batch(jobs: list[dict[str, Any]], jsonl_path: Path) -> bool:
    """True if a later/other job for this shard is still drawing or already produced output."""
    want = {str(jsonl_path.resolve()), jsonl_path.name, str(jsonl_path)}
    for job in jobs:
        raw = str(job.get("jsonl") or "")
        if not raw:
            continue
        if raw not in want and Path(raw).name not in want and str(Path(raw).resolve()) not in want:
            try:
                if Path(raw).resolve() != jsonl_path.resolve():
                    continue
            except Exception:
                continue
        st = str(job.get("status") or "").lower()
        if st in _OAI_INFLIGHT:
            return True
        if st == "completed":
            return True
        total = 0
        try:
            total = int(job.get("total") or 0)
        except (TypeError, ValueError):
            total = 0
        if total > 0 and st not in _OAI_FAIL:
            return True
        if total > 0 and bool(job.get("output_file_id")):
            return True
    return False


def requeue_empty_enqueue_token_limit_shards(
    stage_dir: Path | str,
    *,
    client: Any | None = None,
) -> int:
    """Put Failed+0/0 enqueue-limit shards back on openai_unsubmitted.json for background retry.

    Returns how many shards were newly added to the held list.
    """
    stage_dir = Path(stage_dir)
    jobs = load_openai_jobs_list(stage_dir)
    if not jobs:
        return 0
    if client is not None:
        for job in jobs:
            bid = str(job.get("batch_id") or "").strip()
            if not bid:
                continue
            st = str(job.get("status") or "").lower()
            try:
                total = int(job.get("total") or 0)
            except (TypeError, ValueError):
                total = 0
            # Refresh validating/in_progress and empty fails (may lack error text yet).
            if st in _OAI_INFLIGHT or st in {"", "validating"} or (st in _OAI_FAIL and total == 0):
                try:
                    batch = client.batches.retrieve(bid)
                except Exception:
                    continue
                try:
                    write_openai_job_sidecar(
                        batch,
                        jsonl_path=_resolve_job_jsonl_path(stage_dir, job),
                        stage_dir=stage_dir,
                        step=str(job.get("step") or "bio-image"),
                    )
                except Exception:
                    pass
        jobs = load_openai_jobs_list(stage_dir)

    pending = load_unsubmitted_shards(stage_dir)
    pending_paths = set()
    for _, p in pending:
        try:
            pending_paths.add(str(Path(p).resolve()))
        except Exception:
            pending_paths.add(str(p))
        pending_paths.add(Path(p).name)

    added = 0
    for job in jobs:
        if not batch_is_empty_enqueue_token_limit_fail(job):
            continue
        path = _resolve_job_jsonl_path(stage_dir, job)
        if path is None or not path.is_file():
            continue
        try:
            resolved = str(path.resolve())
        except Exception:
            resolved = str(path)
        if resolved in pending_paths or path.name in pending_paths:
            continue
        if _jsonl_has_live_or_paid_batch(jobs, path):
            continue
        endpoint = str(job.get("endpoint") or "") or "/v1/images/edits"
        pending.append((endpoint, resolved))
        pending_paths.add(resolved)
        pending_paths.add(path.name)
        added += 1
    if added:
        save_unsubmitted_shards(stage_dir, pending)
    return added


def write_openai_job_sidecar(
    batch: Any,
    *,
    jsonl_path: str | Path | None = None,
    stage_dir: str | Path | None = None,
    step: str | None = None,
) -> None:
    """Board reads openai_jobs.json — one row per OpenAI batch id (same idea as Vertex job_name).

    Pass stage_dir from a background thread: WAVE_CURRENT_STEP is process-wide and can
    name a PCM step while Bio shards are being created.
    """
    if stage_dir is not None:
        stage_dir = Path(stage_dir)
        wdir = stage_dir.parent.parent
        step = step or "bio-image"
        hb = str(wdir / "heartbeat.json")
    else:
        hb = (os.getenv("WAVE_HEARTBEAT") or "").strip()
        if not hb:
            return
        step = step or os.getenv("WAVE_CURRENT_STEP") or "bio-image"
        folder = {"bio-image": "bio_image", "retry": "bio_retry"}.get(step, str(step).replace("-", "_"))
        wdir = Path(hb).parent
        stage_dir = wdir / "batch_jobs" / folder
    latest_path = stage_dir / "openai_job.json"
    list_path = stage_dir / "openai_jobs.json"
    counts = getattr(batch, "request_counts", None)
    bid = str(getattr(batch, "id", "") or "")
    jsonl = str(jsonl_path or "")
    if jsonl:
        try:
            jsonl = str(Path(jsonl).resolve().relative_to(wdir.resolve()))
        except ValueError:
            jsonl = str(jsonl)
    payload = {
        "ts": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "step": step,
        "batch_id": bid,
        "status": str(getattr(batch, "status", "") or ""),
        "endpoint": str(getattr(batch, "endpoint", "") or ""),
        "jsonl": jsonl,
        "error": openai_batch_error_text(batch),
        "completed": int(getattr(counts, "completed", 0) or 0) if counts is not None else 0,
        "failed": int(getattr(counts, "failed", 0) or 0) if counts is not None else 0,
        "total": int(getattr(counts, "total", 0) or 0) if counts is not None else 0,
        "metadata": dict(getattr(batch, "metadata", None) or {}),
        "custom_ids": [],
    }
    if jsonl_path:
        src = Path(jsonl_path)
        if not src.is_file() and hb:
            alt = Path(hb).parent / str(jsonl)
            if alt.is_file():
                src = alt
        if src.is_file():
            payload["custom_ids"] = jsonl_custom_ids(src)
    stage_dir.mkdir(parents=True, exist_ok=True)
    tmp = latest_path.with_suffix(latest_path.suffix + ".tmp")
    tmp.write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")
    tmp.replace(latest_path)
    jobs: list[dict[str, Any]] = []
    if list_path.is_file():
        try:
            raw = json.loads(list_path.read_text(encoding="utf-8"))
            if isinstance(raw, list):
                jobs = [x for x in raw if isinstance(x, dict)]
            elif isinstance(raw, dict):
                jobs = [raw]
        except Exception:
            jobs = []
    merged = False
    for i, old in enumerate(jobs):
        if str(old.get("batch_id") or "") == bid and bid:
            keep_jsonl = payload.get("jsonl") or str(old.get("jsonl") or "")
            keep_ids = payload["custom_ids"] or list(old.get("custom_ids") or [])
            jobs[i] = {**old, **payload, "jsonl": keep_jsonl, "custom_ids": keep_ids}
            merged = True
            break
    if not merged:
        jobs.append(payload)
    tmp2 = list_path.with_suffix(list_path.suffix + ".tmp")
    tmp2.write_text(json.dumps(jobs, ensure_ascii=False), encoding="utf-8")
    tmp2.replace(list_path)


def openai_client() -> OpenAI:
    key = os.getenv("OPENAI_API_KEY")
    if not key:
        raise ValueError("Set OPENAI_API_KEY for Biology image Batch")
    return OpenAI(api_key=key, timeout=120)


def write_jsonl(path: Path, rows: list[dict[str, Any]]) -> Path:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as fh:
        for row in rows:
            fh.write(json.dumps(row, ensure_ascii=False) + "\n")
    return path


def upload_image_file(client: OpenAI, local_path: Path) -> str:
    """Upload PNG/JPEG for /v1/images/edits in Batch — not purpose=batch (JSONL only)."""
    path = Path(local_path)
    with path.open("rb") as fh:
        uploaded = client.files.create(file=fh, purpose="vision")
    return uploaded.id


def build_image_batch_line(
    *,
    custom_id: str,
    prompt: str,
    model: str = "gpt-image-2",
    size: str = "1024x1024",
    quality: str | None = None,
    image_file_id: str | None = None,
    image_url: str | None = None,
) -> dict[str, Any]:
    """Prefer /v1/images/edits when a question image exists, else generations.

    quality from OPENAI_IMAGE_QUALITY (low|medium|high|auto), default low.
    """
    quality = (quality or openai_image_quality()).strip().lower()
    if image_file_id or image_url:
        body: dict[str, Any] = {
            "model": model,
            "prompt": prompt,
            "n": 1,
            "size": size,
            "quality": quality,
        }
        if image_file_id:
            body["images"] = [{"file_id": image_file_id}]
        elif image_url:
            body["images"] = [{"image_url": image_url}]
        return {
            "custom_id": custom_id,
            "method": "POST",
            "url": "/v1/images/edits",
            "body": body,
        }
    return {
        "custom_id": custom_id,
        "method": "POST",
        "url": "/v1/images/generations",
        "body": {
            "model": model,
            "prompt": prompt,
            "n": 1,
            "size": size,
            "quality": quality,
        },
    }


def openai_batch_metadata(jsonl_path: str | Path | None = None, *, step: str | None = None) -> dict[str, str]:
    """Shown on the Batch object (API). The batch_ id is assigned by OpenAI and cannot be set."""
    name = Path(jsonl_path).name if jsonl_path else ""
    wave = (os.getenv("WAVE_ID") or "").strip()
    if not wave and jsonl_path:
        for part in Path(jsonl_path).parts:
            if len(part) >= 4 and part[0] == "w" and part[1:].isdigit():
                wave = part
                break
    meta = {
        "wave": wave[:64],
        "step": (step if step is not None else (os.getenv("WAVE_CURRENT_STEP") or ""))[:64],
        "jsonl": name[:512],
    }
    return {k: v for k, v in meta.items() if v}


def submit_image_batch(
    client: OpenAI, jsonl_path: Path, *, endpoint: str | None = None, step: str | None = None
) -> Any:
    """endpoint None lets OpenAI infer from JSONL urls (edits vs generations mixed)."""
    jsonl_path = Path(jsonl_path)
    with jsonl_path.open("rb") as fh:
        batch_file = client.files.create(file=fh, purpose="batch")
    use_endpoint = endpoint or "/v1/images/generations"
    meta = openai_batch_metadata(jsonl_path, step=step)
    kwargs: dict[str, Any] = {
        "input_file_id": batch_file.id,
        "endpoint": use_endpoint,
        "completion_window": "24h",
    }
    if meta:
        kwargs["metadata"] = meta
    return client.batches.create(**kwargs)


def poll_image_batch(client: OpenAI, batch_id: str, *, interval_s: float = 30.0, timeout_s: float = 86400.0):
    deadline = time.time() + timeout_s
    batch = client.batches.retrieve(batch_id)
    try:
        write_openai_job_sidecar(batch)
    except Exception:
        pass
    if openai_batch_is_terminal(str(getattr(batch, "status", "") or "")):
        return batch
    done = {"completed", "failed", "cancelled", "canceled", "expired"}
    finalizing_since: float | None = None
    finalize_cap = max(
        300.0,
        float((os.getenv("OPENAI_BATCH_FINALIZING_MAX_SEC") or "1800").strip() or "1800"),
    )
    while time.time() < deadline:
        from batch_live import extract_openai_line_counts, publish_batch_poll

        try:
            write_openai_job_sidecar(batch)
        except Exception:
            pass
        counts = extract_openai_line_counts(batch)
        publish_batch_poll(
            step=os.getenv("WAVE_CURRENT_STEP") or "bio-image",
            state=str(batch.status),
            counts=counts,
        )
        st = str(getattr(batch, "status", "") or "")
        if st in done:
            return batch
        if st == "finalizing":
            if finalizing_since is None:
                finalizing_since = time.time()
            elif time.time() - finalizing_since >= finalize_cap:
                print(
                    f"[openai] batch {batch_id} stuck finalizing ≥{int(finalize_cap)}s; treating as terminal for harvest",
                    flush=True,
                )
                return batch
        else:
            finalizing_since = None
        time.sleep(interval_s)
        batch = client.batches.retrieve(batch_id)
    raise TimeoutError(f"OpenAI batch {batch_id} still {batch.status} after {timeout_s}s")


def _image_bytes_from_body(body: dict[str, Any]) -> bytes:
    data = body.get("data") or []
    if not data:
        raise ValueError(f"No image data in batch output: {list(body)[:8]}")
    item = data[0]
    if item.get("b64_json"):
        return base64.b64decode(item["b64_json"])
    url = item.get("url")
    if url:
        with urllib.request.urlopen(url, timeout=120) as resp:
            return resp.read()
    raise ValueError("Image output had neither b64_json nor url")


def parse_openai_batch_output(text: str) -> tuple[dict[str, dict[str, Any]], dict[str, str]]:
    """Map custom_id → response body (ok) or error message."""
    ok: dict[str, dict[str, Any]] = {}
    errors: dict[str, str] = {}
    for line in text.splitlines():
        if not line.strip():
            continue
        obj = json.loads(line)
        custom_id = str(obj.get("custom_id") or "")
        if not custom_id:
            continue
        if obj.get("error"):
            err = obj["error"]
            errors[custom_id] = err if isinstance(err, str) else json.dumps(err, ensure_ascii=False)
            continue
        resp = obj.get("response") or {}
        if isinstance(resp, dict) and resp.get("status_code", 200) >= 400:
            errors[custom_id] = json.dumps(resp, ensure_ascii=False)[:2000]
            continue
        body = resp.get("body") or resp
        ok[custom_id] = body if isinstance(body, dict) else {}
    return ok, errors


def audit_openai_batch_predictions(
    stage: str,
    expected_ids: list[str],
    ok_ids: set[str],
    error_map: dict[str, str],
) -> Any:
    from vertex_batch import BatchPredictionAudit

    error_ids = [cid for cid in expected_ids if cid in error_map]
    ok_list = [cid for cid in expected_ids if cid in ok_ids and cid not in error_map]
    missing_ids = [cid for cid in expected_ids if cid not in ok_ids and cid not in error_map]
    return BatchPredictionAudit(
        stage=stage,
        expected_ids=list(expected_ids),
        ok_ids=ok_list,
        error_ids=error_ids,
        missing_ids=missing_ids,
        error_details=dict(error_map),
    )


def write_openai_batch_failure_report(stage_dir: Path, audit: Any) -> Path:
    from vertex_batch import write_batch_failure_report

    return write_batch_failure_report(stage_dir, audit)


def _batch_file_text(client: OpenAI, file_id: str) -> str:
    content = client.files.content(file_id)
    return content.text if hasattr(content, "text") else content.read().decode("utf-8")


def download_batch_images(
    client: OpenAI,
    batch,
    dest_dir: Path,
) -> tuple[dict[str, Path], dict[str, str]]:
    """Map custom_id → local PNG path; second map is custom_id → error."""
    dest_dir = Path(dest_dir)
    dest_dir.mkdir(parents=True, exist_ok=True)
    out_file_id = getattr(batch, "output_file_id", None)
    err_id = getattr(batch, "error_file_id", None)
    if not out_file_id and not err_id:
        raise RuntimeError(
            f"OpenAI batch {batch.id} status={batch.status} has no output_file_id "
            f"(error_file_id={err_id})"
        )
    ok_bodies: dict[str, dict[str, Any]] = {}
    errors: dict[str, str] = {}
    if out_file_id:
        part_ok, part_err = parse_openai_batch_output(_batch_file_text(client, out_file_id))
        ok_bodies.update(part_ok)
        errors.update(part_err)
    if err_id:
        _, part_err = parse_openai_batch_output(_batch_file_text(client, err_id))
        for cid, msg in part_err.items():
            if cid not in ok_bodies:
                errors[cid] = msg
    saved: dict[str, Path] = {}
    for custom_id, body in ok_bodies.items():
        try:
            png = _image_bytes_from_body(body)
        except (ValueError, OSError) as exc:
            errors[custom_id] = str(exc)
            continue
        out_path = dest_dir / f"{custom_id}.png"
        if out_path.is_file() and out_path.stat().st_size > 0:
            saved[custom_id] = out_path
            continue
        out_path.write_bytes(png)
        saved[custom_id] = out_path
    try:
        from usage_log import format_usage_line, record_usage, sum_openai_body_usage

        totals = sum_openai_body_usage(ok_bodies.values())
        totals.n_images = len(saved)
        print(format_usage_line(os.getenv("WAVE_CURRENT_STEP") or "bio-image", totals, n_rows=len(ok_bodies)), flush=True)
        wdir = (os.getenv("WAVE_USAGE_DIR") or "").strip()
        if wdir:
            record_usage(
                wdir,
                wave_id=os.getenv("WAVE_ID") or "",
                run_id=os.getenv("WAVE_RUN_ID") or "",
                stage=os.getenv("WAVE_CURRENT_STEP") or "bio_image",
                vendor="openai",
                n_rows=len(ok_bodies),
                n_ok=len(saved),
                totals=totals,
                extra=str(getattr(batch, "id", "") or ""),
            )
    except Exception as exc:
        print(f"[usage] openai images: could not parse tokens ({exc})", flush=True)
    return saved, errors


def split_jsonl_by_endpoint(jsonl_path: Path) -> dict[str, Path]:
    """Write one JSONL per Batch endpoint (generations vs edits). Does not pack by size."""
    jsonl_path = Path(jsonl_path)
    buckets: dict[str, list[dict[str, Any]]] = {}
    for line in jsonl_path.read_text(encoding="utf-8").splitlines():
        if not line.strip():
            continue
        obj = json.loads(line)
        url = obj.get("url") or "/v1/images/generations"
        buckets.setdefault(url, []).append(obj)
    written: dict[str, Path] = {}
    for url, rows in buckets.items():
        slug = "edits" if url.endswith("edits") else "generations"
        out = jsonl_path.with_name(f"{jsonl_path.stem}_{slug}.jsonl")
        write_jsonl(out, rows)
        written[url] = out
    return written


def _openai_endpoint_slug(url: str) -> str:
    return "edits" if str(url).endswith("edits") else "generations"


def prepare_openai_batch_files(
    lines: list[dict[str, Any]],
    dest_dir: Path,
    *,
    stem: str = "input",
    stage: str = "bio_image",
    raise_on_fail: bool = True,
) -> tuple[list[tuple[str, Path]], list[str]]:
    """Split by endpoint, pack under 50k / 200 MB, then split again under enqueue-token cap.

    Does not write a combined over-cap `input.jsonl`. Returns (endpoint, jsonl) jobs to submit
    and custom_ids skipped because a single line exceeded the hard byte cap.
    """
    dest_dir = Path(dest_dir)
    dest_dir.mkdir(parents=True, exist_ok=True)
    lines = unique_openai_batch_lines(lines)
    max_lines, pack_bytes, hard_bytes = openai_pack_limits()
    buckets: dict[str, list[dict[str, Any]]] = {}
    for obj in lines:
        url = obj.get("url") or "/v1/images/generations"
        buckets.setdefault(url, []).append(obj)

    jobs: list[tuple[str, Path]] = []
    oversized_ids: list[str] = []
    for url, rows in buckets.items():
        slug = _openai_endpoint_slug(url)
        records = []
        for obj in rows:
            raw = jsonl_utf8_line(obj)
            cid = str(obj.get("custom_id") or "")
            records.append((obj, raw, cid))
        shards, oversized = pack_serialized_records(
            records, max_lines=max_lines, pack_bytes=pack_bytes, hard_bytes=hard_bytes
        )
        token_cap = openai_image_enqueue_token_limit()
        token_shards: list[list[tuple[Any, bytes, str]]] = []
        for shard_recs in shards:
            token_shards.extend(
                split_records_by_estimated_enqueue_tokens(shard_recs, max_tokens=token_cap)
            )
        shards = token_shards
        est_total = sum(estimated_jsonl_line_enqueue_tokens(raw) for _, raw, _ in records)
        oversized_ids.extend(cid for _, _, cid in oversized if cid)
        if oversized:
            write_payload_too_large_file(
                dest_dir / f"payload_too_large_{slug}.jsonl",
                oversized,
                hard_bytes=hard_bytes,
                id_key="custom_id",
            )
        print(
            f"[batch shard] {stage}/{slug}: {len(rows)} requests → {len(shards)} shard(s) "
            f"(≤{max_lines} lines, ≤{pack_bytes / 1024**2:.0f} MB, "
            f"≤{token_cap:,} est. enqueued tokens/shard, ~{est_total:,} est. total); "
            f"{len(oversized)} payload_too_large skipped",
            flush=True,
        )
        multi = len(shards) > 1 or len(buckets) > 1
        for shard_i, shard_recs in enumerate(shards):
            if not multi:
                out = dest_dir / f"{stem}.jsonl"
            elif len(shards) == 1:
                out = dest_dir / f"{stem}_{slug}.jsonl"
            else:
                out = dest_dir / f"{stem}_{slug}_shard_{shard_i:03d}.jsonl"
            write_jsonl_bytes(out, (raw for _, raw, _ in shard_recs))
            audit_name = f"{stage}_{slug}" if len(shards) == 1 else f"{stage}_{slug}_shard_{shard_i:03d}"
            audit_batch_jsonl(out, stage=audit_name, backend="openai", raise_on_fail=raise_on_fail)
            jobs.append((url, out))
    return jobs, oversized_ids
