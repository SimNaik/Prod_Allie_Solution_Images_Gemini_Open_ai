"""Parse live Batch line counts from Vertex / OpenAI job objects (no network)."""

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

from wave_io import write_heartbeat, write_step_progress

_VERTEX_OK = ("successful_count", "successfulCount")
_VERTEX_FAIL = ("failed_count", "failedCount")
_VERTEX_INC = ("incomplete_count", "incompleteCount")


def _as_int(value: Any) -> int | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _plain(obj: Any, depth: int = 0) -> Any:
    if obj is None or isinstance(obj, (str, int, float, bool)):
        return obj
    if depth > 8:
        return None
    if isinstance(obj, dict):
        return {str(k): _plain(v, depth + 1) for k, v in obj.items()}
    if isinstance(obj, (list, tuple)):
        return [_plain(v, depth + 1) for v in obj[:40]]
    for name in ("model_dump", "to_dict"):
        fn = getattr(obj, name, None)
        if callable(fn):
            try:
                dumped = fn()
            except TypeError:
                try:
                    dumped = fn(mode="python")
                except Exception:
                    dumped = None
            except Exception:
                dumped = None
            if dumped is not None:
                return _plain(dumped, depth + 1)
    out: dict[str, Any] = {}
    for attr in (
        "completion_stats",
        "completionStats",
        "request_counts",
        "state",
        "status",
        "dest",
    ):
        if hasattr(obj, attr):
            try:
                out[attr] = _plain(getattr(obj, attr), depth + 1)
            except Exception:
                continue
    return out


def _first_int(mapping: dict[str, Any], keys: tuple[str, ...]) -> int | None:
    for key in keys:
        n = _as_int(mapping.get(key))
        if n is not None:
            return n
    return None


def _find_stats_map(tree: Any) -> dict[str, Any]:
    if isinstance(tree, dict):
        if any(k in tree for k in (*_VERTEX_OK, *_VERTEX_FAIL, *_VERTEX_INC, "completed", "total")):
            return tree
        for key in ("completion_stats", "completionStats", "request_counts", "stats"):
            nested = tree.get(key)
            if isinstance(nested, dict):
                found = _find_stats_map(nested)
                if found:
                    return found
        for val in tree.values():
            found = _find_stats_map(val)
            if found:
                return found
    return {}


def extract_vertex_line_counts(job: Any) -> dict[str, int]:
    stats = _find_stats_map(_plain(job))
    succeeded = _first_int(stats, _VERTEX_OK) or 0
    failed = _first_int(stats, _VERTEX_FAIL) or 0
    incomplete = _first_int(stats, _VERTEX_INC) or 0
    total = succeeded + failed + incomplete
    return {
        "succeeded": succeeded,
        "failed": failed,
        "incomplete": incomplete,
        "total": total,
        "processed": succeeded + failed,
    }


def extract_openai_line_counts(batch: Any) -> dict[str, int]:
    stats = _find_stats_map(_plain(batch))
    succeeded = _as_int(stats.get("completed")) or _as_int(stats.get("succeeded")) or 0
    failed = _as_int(stats.get("failed")) or 0
    total = _as_int(stats.get("total")) or (succeeded + failed)
    incomplete = max(0, total - succeeded - failed)
    return {
        "succeeded": succeeded,
        "failed": failed,
        "incomplete": incomplete,
        "total": total,
        "processed": succeeded + failed,
    }


def format_live_counts(state: str, counts: dict[str, int]) -> str:
    ok = int(counts.get("succeeded") or 0)
    fail = int(counts.get("failed") or 0)
    pending = int(counts.get("incomplete") or 0)
    total = int(counts.get("total") or 0)
    if total or ok or fail:
        return f"{state} | {ok} ok / {fail} fail / {pending} pending of {total}"
    return str(state or "")


def publish_batch_poll(*, step: str, state: str, counts: dict[str, int]) -> None:
    extra = format_live_counts(state, counts)
    try:
        write_heartbeat(step=step, phase="poll", extra=extra)
    except Exception:
        pass
    total = int(counts.get("total") or 0)
    processed = int(counts.get("processed") or 0)
    if not total and not processed:
        return
    try:
        write_step_progress(
            step=step,
            phase="poll",
            done=processed,
            total=total or processed,
            extra=extra,
            succeeded=int(counts.get("succeeded") or 0),
            failed=int(counts.get("failed") or 0),
            incomplete=int(counts.get("incomplete") or 0),
        )
    except Exception:
        pass
