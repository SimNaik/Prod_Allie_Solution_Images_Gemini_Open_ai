"""Non-overlapping ClickHouse ingest slices for multiple waves (parallel-safe ingest)."""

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
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from gds_schema import batch_line_id, normalize_field
from wave_io import PROD_ROOT, validate_wave_id
from wave_campaign import waves_root_dir

DEFAULT_PLAN_PATH = waves_root_dir(PROD_ROOT) / "ingest_plan.json"


@dataclass
class IngestSlice:
    after_id: str
    limit: int


def load_ingest_plan(path: Path | None = None) -> dict[str, Any]:
    path = Path(path or DEFAULT_PLAN_PATH)
    if not path.is_file():
        raise FileNotFoundError(f"Ingest plan not found: {path} (run plan-ingest first)")
    with path.open(encoding="utf-8") as fh:
        return json.load(fh)


def save_ingest_plan(plan: dict[str, Any], path: Path | None = None) -> Path:
    path = Path(path or DEFAULT_PLAN_PATH)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as fh:
        json.dump(plan, fh, indent=2)
        fh.write("\n")
    return path


def merge_ingest_plan(plan: dict[str, Any], path: Path | None = None) -> Path:
    """Merge wave entries into an existing plan (per-wave plan-ingest + materialize)."""
    path = Path(path or DEFAULT_PLAN_PATH)
    if path.is_file():
        existing = load_ingest_plan(path)
        waves = dict(existing.get("waves") or {})
        waves.update(plan.get("waves") or {})
        merged = {**existing, **{k: v for k, v in plan.items() if k != "waves"}}
        merged["waves"] = waves
        plan = merged
    return save_ingest_plan(plan, path)


def after_id_for_next_wave(plan: dict[str, Any], prev_wave_id: str) -> str:
    """CH cursor to start the wave after ``prev_wave_id`` (from plan or working.parquet)."""
    from gds_schema import batch_line_id

    prev_wave_id = validate_wave_id(prev_wave_id)
    waves = plan.get("waves") or {}
    spec = waves.get(prev_wave_id) or {}
    end = normalize_field(spec.get("end_after_id"))
    if end:
        return end
    start = normalize_field(spec.get("after_id"))
    wdir = waves_root_dir(PROD_ROOT) / prev_wave_id
    pq = wdir / "working.parquet"
    if not pq.is_file():
        raise SystemExit(
            f"Cannot chain after {prev_wave_id}: missing end_after_id in ingest_plan.json "
            f"and no {pq}. Re-run plan-ingest --materialize for {prev_wave_id}."
        )
    import pandas as pd

    df = pd.read_parquet(pq)
    if df.empty:
        raise SystemExit(f"{pq} is empty")
    if "question_id" in df.columns and "version_id" in df.columns:
        df = df.sort_values(["question_id", "version_id"])
    last = df.iloc[-1]
    fallback = batch_line_id(last, len(df) - 1)
    if start:
        import sys

        print(
            f"warning: {prev_wave_id} has no end_after_id in plan; "
            f"using last kept row in working.parquet as --after-id ({fallback!r})",
            file=sys.stderr,
            flush=True,
        )
    return fallback


def slice_for_wave(plan: dict[str, Any], wave_id: str) -> IngestSlice:
    wave_id = validate_wave_id(wave_id)
    waves = plan.get("waves") or {}
    if wave_id not in waves:
        raise KeyError(f"Wave {wave_id} not in ingest plan (waves: {sorted(waves)})")
    raw = waves[wave_id]
    return IngestSlice(
        after_id=normalize_field(raw.get("after_id")),
        limit=int(raw["limit"]),
    )


def apply_plan_to_ingest_args(args, plan_path: Path | None = None) -> IngestSlice:
    """Set stream, after_id, limit on argparse namespace from plan."""
    plan = load_ingest_plan(plan_path)
    sl = slice_for_wave(plan, validate_wave_id(args.wave))
    plan_stream = normalize_field(plan.get("stream"))
    if plan_stream:
        cli_stream = normalize_field(getattr(args, "stream", ""))
        if cli_stream and cli_stream != plan_stream:
            raise SystemExit(
                f"ingest --from-plan: --stream {cli_stream!r} does not match plan stream {plan_stream!r}"
            )
        args.stream = plan_stream
    args.after_id = sl.after_id
    args.limit = sl.limit
    return sl


def build_ingest_plan(
    wave_ids: list[str],
    *,
    stream: str,
    limit_per_wave: int,
    require_vtag: bool = False,
    pull_chunk: int | None = None,
    materialize: bool = False,
    product: str | None = None,
    force: bool = False,
    initial_after_id: str | None = None,
) -> dict[str, Any]:
    """
    One serial CH walk: assign each wave a distinct (after_id, limit) slice.

    After this, run ``ingest --from-plan`` on any wave in any order (parallel ok).

    With ``materialize=True``, also write each wave's ``working.parquet`` in the same walk
    (skips a second full CH pass for ingest when waves are filled sequentially).
    """
    from bot_agent_clickhouse import load_servable_for_ingest, load_servable_for_ingest_plan
    from gds_schema import batch_line_id, map_gds_dataframe, split_duplicate_questions
    from wave_runner import (
        INGEST_CH_MAX_RETRIES,
        INGEST_CH_PULL_CHUNK,
        INGEST_CH_RETRY_SLEEP_SEC,
        PLAN_INGEST_CH_CHUNK_PAUSE_SEC,
        _drop_blobs,
        _ingest_scan_frame,
        _is_clickhouse_memory_error,
    )

    waves = [validate_wave_id(w) for w in wave_ids]
    if not waves:
        raise ValueError("wave_ids is empty")
    if limit_per_wave <= 0:
        raise ValueError("limit_per_wave must be positive")
    if materialize and not (product or "").strip():
        raise ValueError("materialize requires product (set --product or SVG_PIPELINE_PRODUCT)")

    class _Args:
        pass

    args = _Args()
    args.stream = stream
    args.require_vtag = require_vtag

    chunk = int(pull_chunk or INGEST_CH_PULL_CHUNK)
    plan_waves: dict[str, dict[str, Any]] = {}
    ch_cursor = normalize_field(initial_after_id or "")

    def _load_plan_page(after_id: str | None):
        last_err: BaseException | None = None
        loader = load_servable_for_ingest if materialize else load_servable_for_ingest_plan
        for attempt in range(1, INGEST_CH_MAX_RETRIES + 1):
            try:
                return loader(
                    limit=int(chunk),
                    stream=args.stream or None,
                    require_vtag=args.require_vtag,
                    after_id=after_id or None,
                )
            except Exception as exc:
                if not _is_clickhouse_memory_error(exc):
                    raise
                last_err = exc
                wait = INGEST_CH_RETRY_SLEEP_SEC * attempt
                print(
                    f"plan-ingest: ClickHouse memory limit (241), "
                    f"retry {attempt}/{INGEST_CH_MAX_RETRIES} in {wait:.0f}s "
                    f"(cursor={after_id or '(start)'}, pull={chunk})",
                    flush=True,
                )
                time.sleep(wait)
        assert last_err is not None
        raise last_err

    for wave_id in waves:
        print(f"plan-ingest: scanning CH slice for {wave_id} ...", flush=True)
        plan_waves[wave_id] = {
            "after_id": ch_cursor,
            "limit": int(limit_per_wave),
        }
        kept = 0
        last_ch_cursor = ch_cursor
        dead: list[dict] = []
        secondary_skipped: list[dict] = []
        rejections: list[dict] = []
        pages = 0
        kept_parts: list = []
        ingest_source_identity_keys: set[str] = set()

        while kept < limit_per_wave:
            page = _load_plan_page(ch_cursor or None)
            if page.empty:
                break
            ch_rows = len(page)
            raw = map_gds_dataframe(page)
            raw = _drop_blobs(raw)
            raw, _dups = split_duplicate_questions(raw)
            keep_idx, last_ch_cursor, _examined = _ingest_scan_frame(
                raw,
                wave_id=wave_id,
                dead=dead,
                secondary_skipped=secondary_skipped,
                rejections=rejections,
                keep_target=limit_per_wave,
                already_kept=kept,
                source_identity_keys_acc=ingest_source_identity_keys,
            )
            if keep_idx:
                if materialize:
                    kept_parts.append(raw.loc[keep_idx])
                kept += len(keep_idx)
            pages += 1
            if pages == 1 or pages % 25 == 0 or kept >= limit_per_wave:
                print(
                    f"plan-ingest: {wave_id} kept {kept:,}/{limit_per_wave:,} "
                    f"({pages} CH pages)",
                    flush=True,
                )
            if last_ch_cursor:
                ch_cursor = last_ch_cursor
            # End of CH ordering only when the server returned fewer than LIMIT rows (not after dedup).
            if ch_rows < chunk:
                break
            if PLAN_INGEST_CH_CHUNK_PAUSE_SEC > 0:
                time.sleep(PLAN_INGEST_CH_CHUNK_PAUSE_SEC)

        if kept < limit_per_wave:
            plan_waves[wave_id]["warning"] = (
                f"only {kept:,} rows available in CH slice (wanted {limit_per_wave:,})"
            )
        plan_waves[wave_id]["expected_rows"] = kept
        if kept > 0 and last_ch_cursor:
            ch_cursor = last_ch_cursor
        if ch_cursor:
            plan_waves[wave_id]["end_after_id"] = ch_cursor
            print(
                f"plan-ingest: {wave_id} end_after_id={ch_cursor!r} "
                f"(use as --after-id for the next wave)",
                flush=True,
            )

        if materialize and kept_parts and product:
            import pandas as pd

            from wave_io import PROD_ROOT, save_working, wave_dir, working_path

            wdir = wave_dir(PROD_ROOT, wave_id, product=product)
            wdir.mkdir(parents=True, exist_ok=True)
            dest = working_path(wdir)
            if dest.is_file() and not force:
                raise SystemExit(
                    f"plan-ingest --materialize: {dest} exists (use --force or remove wave dir)"
                )
            data = pd.concat(kept_parts, ignore_index=True).head(limit_per_wave)
            data["batch_line_id"] = [batch_line_id(row, i) for i, row in data.iterrows()]
            save_working(data, wdir)
            print(f"plan-ingest: materialized {dest} ({len(data):,} rows)", flush=True)

    return {
        "version": 1,
        "stream": stream,
        "limit_per_wave": int(limit_per_wave),
        "created_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "waves": plan_waves,
    }


def warn_if_unplanned_parallel_ingest(args) -> None:
    """If a multi-wave plan exists, block ingest without --from-plan or --after-id."""
    if getattr(args, "source", "clickhouse") == "csv":
        return
    if getattr(args, "from_plan", False):
        return
    if normalize_field(getattr(args, "after_id", "")):
        return
    from wave_campaign import resolve_product

    plan_path = waves_root_dir(PROD_ROOT, resolve_product(getattr(args, "product", None))) / "ingest_plan.json"
    if not plan_path.is_file():
        return
    try:
        plan = load_ingest_plan(plan_path)
    except OSError:
        return
    waves = plan.get("waves") or {}
    if len(waves) < 2:
        return
    wave_id = validate_wave_id(args.wave)
    if wave_id not in waves:
        return
    raise SystemExit(
        f"ingest for {wave_id}: {plan_path.name} defines {len(waves)} non-overlapping slices. "
        "Parallel ingest without a cursor would duplicate questions.\n"
        "  Run: python wave_runner.py plan-ingest --wave w001 --waves w001,w002,... --stream ... --limit N\n"
        "  Then: python wave_runner.py ingest --wave <id> --from-plan --force"
    )
