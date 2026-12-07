#!/usr/bin/env python3
"""Production wave runner. Contract: WAVE_RUNNER_SPEC.md"""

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
import atexit
import html
import json
import os
import signal
import sys
import time
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any

import pandas as pd
from dotenv import load_dotenv

PROD_ROOT = _repo_root.REPO_ROOT
sys.path.insert(0, str(PROD_ROOT))

from batch_stages import (  # noqa: E402
    bio_image_prompt,
    bio_retry_prompt,
    bio_yes_mask,
    pcm_yes_mask,
    build_classifier_requests,
    build_judge_requests,
    build_pcm_retry_requests,
    build_pcm_svg_requests,
    build_placement_requests,
    build_output_final,
    materialize_bio_solution_pngs,
    materialize_pcm,
    preflight_pcm_rows_for_placement,
    write_materialize_batch_reports,
    merge_classifier_responses,
    merge_judge_responses,
    apply_openai_image_batch_status,
    merge_openai_image_paths,
    merge_placement_responses,
    hydrate_diagram_gcs_map,
    merge_text_column,
    report_batch_merge,
    report_openai_batch_merge,
    retry_judge_frame,
    save_classifier_outputs,
)
from duplicate_mapping import ensure_mapping_loaded  # noqa: E402
from identity_exports import write_filter_rejected_identities, write_completed_identities_triples  # noqa: E402
from ingest_gates import (  # noqa: E402
    build_rejection_record,
    classify_ingest_rejection,
)
from download_question_images import download_question_images, pick_question_image_url  # noqa: E402
from gds_schema import (  # noqa: E402
    take_per_track,
    batch_line_id,
    load_input_clickhouse,
    load_input_csv,
    map_gds_dataframe,
    normalize_field,
    split_duplicate_questions,
)
from jsonl_pack import jsonl_custom_ids, note_openai_vendor_fail  # noqa: E402
from skip_ok import work_frame  # noqa: E402
from solution_png_export import load_pcm_diagram_png_paths  # noqa: E402
from judge_parse import salvage_judge_dataframe  # noqa: E402
from subject_map import (  # noqa: E402
    SERVED_SUBJECTS,
    assert_biology_only_working,
    is_biology_only_product,
)
from vertex_batch import (  # noqa: E402
    StageTiming,
    append_timing,
    apply_pcm_gcs_uris,
    gcs_prefix,
    list_all_stage_prediction_files,
    parse_batch_output_jsonl,
    run_vertex_stage,
    stage_paths,
    upload_local_images,
    upload_pcm_diagram_paths,
    upload_pcm_named_paths,
    utc_now,
    download_gcs_file,
)
from usage_log import (  # noqa: E402
    UsageTotals,
    build_scale_estimate,
    format_scale_report,
    format_usage_line,
    record_usage,
    write_scale_estimate,
)
from wave_campaign import CAMPAIGN_DIRS, resolve_product, waves_root_dir  # noqa: E402
from wave_io import (  # noqa: E402
    append_dead_letter,
    append_run_status,
    is_bio_turn_hold,
    load_diagram_gcs_map,
    write_overlap_state,
    load_working,
    log_event,
    mark_open_run_status,
    merge_diagram_gcs_map,
    save_diagram_gcs_map,
    save_working,
    set_wave_gcs_prefix,
    utc_iso,
    utc_stamp,
    validate_wave_id,
    wave_dir,
    working_path,
    write_heartbeat,
    write_step_progress,
)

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

# After classifier, Bio and PCM do not share a generator. Overlap: submit Bio, finish
# PCM (svg → PNG → place → judge) while OpenAI works, catch up Bio PNGs, then PCM
# retry/finalize/lmm. Bio placement/judge is later: `bio --from bio-placement`.
_PCM_AFTER_SVG = ("materialize", "placement", "judge")
_PCM_TAIL = ("retry", "finalize", "lmm")
BIO_TRACK_STEPS = ("placement", "judge", "retry", "finalize", "lmm")
BIO_CLI_ALIASES = {
    "bio-placement": "placement",
    "bio-judge": "judge",
    "bio-retry": "retry",
    "bio-finalize": "finalize",
    "bio-lmm": "lmm",
}


@dataclass(frozen=True)
class RunAction:
    step: str
    no_poll: bool | None = None
    force: bool | None = None
    continue_on_partial: bool = False
    continue_on_nonzero: bool = False
    label: str = ""


def resolve_pipeline_step(name: str) -> str:
    raw = str(name or "").strip()
    return BIO_CLI_ALIASES.get(raw, raw)


def build_bio_run_actions(step_from: str, step_to: str) -> list[RunAction]:
    """Linear Bio place → LMM. Not overlap. PCM skip-if-ok stays in place."""
    start_s = resolve_pipeline_step(step_from)
    end_s = resolve_pipeline_step(step_to)
    if start_s not in BIO_TRACK_STEPS or end_s not in BIO_TRACK_STEPS:
        raise ValueError(
            "bio only accepts placement/judge/retry/finalize/lmm "
            "(or bio-placement / bio-judge / bio-retry / bio-finalize / bio-lmm)"
        )
    start = BIO_TRACK_STEPS.index(start_s)
    end = BIO_TRACK_STEPS.index(end_s)
    if end < start:
        raise ValueError("bio --to must be at or after --from")
    return [
        RunAction(step, continue_on_partial=True, label="bio_track")
        for step in BIO_TRACK_STEPS[start : end + 1]
    ]


def should_overlap_pcm_bio(step_from: str, step_to: str, *, serial_bio: bool = False) -> bool:
    """True when this `run` would otherwise poll Bio before PCM materialize."""
    if serial_bio:
        return False
    start = STEP_ORDER.index(step_from)
    end = STEP_ORDER.index(step_to)
    window = set(STEP_ORDER[start : end + 1])
    return "pcm-svg" in window and "bio-image" in window


def build_overlap_run_actions(
    step_from: str, step_to: str, *, no_poll: bool = False
) -> list[RunAction]:
    """Bio submit → PCM through LMM → Bio collect. PCM never waits on Bio. No Bio place/judge."""
    start = STEP_ORDER.index(step_from)
    end = STEP_ORDER.index(step_to)

    def _in(step: str) -> bool:
        i = STEP_ORDER.index(step)
        return start <= i <= end

    pcm_i = STEP_ORDER.index("pcm-svg")
    actions: list[RunAction] = []
    for step in STEP_ORDER[start:end + 1]:
        if STEP_ORDER.index(step) < pcm_i:
            actions.append(RunAction(step, label="prefix"))

    actions.append(
        RunAction(
            "bio-image",
            no_poll=True,
            continue_on_partial=True,
            continue_on_nonzero=True,
            label="bio_submit",
        )
    )
    actions.append(RunAction("pcm-svg", continue_on_partial=True, label="pcm_generate"))
    for step in _PCM_AFTER_SVG:
        if _in(step):
            actions.append(RunAction(step, continue_on_partial=True, label="pcm_track"))

    if no_poll:
        return actions

    for step in _PCM_TAIL:
        if _in(step) or (step == "lmm" and _in("finalize")):
            actions.append(RunAction(step, force=False, continue_on_partial=True, label="pcm_tail"))
    actions.append(
        RunAction(
            "bio-image",
            no_poll=False,
            force=False,
            continue_on_partial=True,
            continue_on_nonzero=True,
            label="bio_catchup",
        )
    )
    return actions

MODELS = {
    "classifier": "gemini-3.1-flash-lite",
    "pcm_svg": "gemini-3.7-flash",
    "placement": "gemini-3.1-flash-lite",
    "judge": "gemini-3-flash-preview",
    "pcm_retry": "gemini-3.7-flash",
    "bio_image": "gpt-image-2",
}

BLOB_COLS = ("meta_process_response", "bot_get_solution_response", "job_meta")

_STEP_GUARD = {"wdir": None, "open": False}


def _arm_step(wdir: Path) -> None:
    _STEP_GUARD["wdir"] = wdir
    _STEP_GUARD["open"] = True


def _disarm_step() -> None:
    _STEP_GUARD["open"] = False


def _interrupt_open_step(*_args) -> None:
    if not _STEP_GUARD["open"] or not _STEP_GUARD["wdir"]:
        return
    try:
        n = mark_open_run_status(_STEP_GUARD["wdir"])
        if n:
            print(f"[run_status] marked {n} running row(s) interrupted", flush=True)
    except Exception as exc:
        print(f"[run_status] interrupt mark failed: {exc}", flush=True)
    _STEP_GUARD["open"] = False


def _install_step_guards() -> None:
    atexit.register(_interrupt_open_step)

    def _handle(signum, frame):
        _interrupt_open_step()
        raise SystemExit(128 + int(signum))

    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            signal.signal(sig, _handle)
        except Exception:
            pass
    if hasattr(signal, "SIGTSTP"):
        def _handle_tstp(signum, frame):
            try:
                write_heartbeat(step=os.getenv("WAVE_CURRENT_STEP") or "", phase="paused", extra="SIGTSTP")
            except Exception:
                pass
            signal.signal(signal.SIGTSTP, signal.SIG_DFL)
            os.kill(os.getpid(), signal.SIGTSTP)

        try:
            signal.signal(signal.SIGTSTP, _handle_tstp)
        except Exception:
            pass


def _load_env() -> None:
    bots_root = PROD_ROOT.parent.parent
    load_dotenv(bots_root / ".env")
    load_dotenv(PROD_ROOT / ".env")
    os.environ.setdefault("VERTEX_AI_PROJECT", os.getenv("VERTEX_AI_PROJECT", "llm-sandbox-426711"))
    os.environ.setdefault("VERTEX_AI_REGION", os.getenv("VERTEX_AI_REGION", "global"))
    os.environ["USE_VERTEX_AI"] = "1"
    # Per-wave prefix is set in _ctx via set_wave_gcs_prefix(product=…).
    os.environ.setdefault("VERTEX_COST_LABEL_KEY", "svg_pipeline")
    os.environ.setdefault("VERTEX_COST_LABEL_VALUE", "inline-solution-images")


def _drop_blobs(df: pd.DataFrame) -> pd.DataFrame:
    drop = [c for c in BLOB_COLS if c in df.columns]
    return df.drop(columns=drop) if drop else df


# Raw ClickHouse rows per ingest iteration when --limit is post-filter (subject + secondary + …).
INGEST_CH_PULL_CHUNK = int(os.getenv("INGEST_CH_PULL_CHUNK", "30000"))
INGEST_CH_RETRY_SLEEP_SEC = float(os.getenv("INGEST_CH_RETRY_SLEEP_SEC", "45"))
INGEST_CH_MAX_RETRIES = int(os.getenv("INGEST_CH_MAX_RETRIES", "20"))
INGEST_CH_CHUNK_PAUSE_SEC = float(os.getenv("INGEST_CH_CHUNK_PAUSE_SEC", "3"))
# plan-ingest: no pause by default (read-only CH walk); use smaller pull if 241s return.
PLAN_INGEST_CH_CHUNK_PAUSE_SEC = float(os.getenv("PLAN_INGEST_CH_CHUNK_PAUSE_SEC", "0"))
PLAN_INGEST_CH_PULL_CHUNK = int(os.getenv("PLAN_INGEST_CH_PULL_CHUNK", "5000"))


def _ingest_row_rejected(
    row,
    idx,
    *,
    wave_id: str,
    dead: list[dict],
    secondary_skipped: list[dict],
    rejections: list[dict],
    source_identity_keys: frozenset[str] | None = None,
    allow_secondary_mapping_rows: bool = False,
) -> bool:
    """Apply ingest gates. True = reject (append dead-letter / rejection audit)."""
    error_class, error = classify_ingest_rejection(
        row,
        idx,
        source_identity_keys=source_identity_keys,
        allow_secondary_mapping_rows=allow_secondary_mapping_rows,
    )
    if error_class is None:
        return False
    ts = utc_iso()
    rejections.append(
        build_rejection_record(
            row,
            idx,
            error_class=error_class,
            error=error,
            wave_id=wave_id,
            dropped_at=ts,
        )
    )
    payload_ref = ""
    if error_class == "secondary_duplicate_mapping":
        from duplicate_mapping import mapping_identity_key, primary_key_for_secondary

        qid = normalize_field(row.get("question_id")) or normalize_field(row.get("id"))
        vid = normalize_field(row.get("version_id"))
        identity = mapping_identity_key(qid, vid)
        primary = primary_key_for_secondary(qid, vid)
        payload_ref = identity
        secondary_skipped.append(
            {
                "wave_id": wave_id,
                "identity_key": identity,
                "primary_key": primary,
                "question_id": qid,
                "version_id": vid,
                "batch_line_id": batch_line_id(row, idx),
                "dropped_at": ts,
            }
        )
    dead.append(
        {
            "wave_id": wave_id,
            "id": batch_line_id(row, idx),
            "step": "ingest",
            "error_class": error_class,
            "error": error,
            "payload_ref": payload_ref,
            "retry_eligible": False,
            "ts": ts,
        }
    )
    return True


def _ingest_scan_frame(
    raw: pd.DataFrame,
    *,
    wave_id: str,
    dead: list[dict],
    secondary_skipped: list[dict],
    rejections: list[dict],
    keep_target: int | None,
    already_kept: int,
    source_identity_keys_acc: set[str] | None = None,
    allow_secondary_mapping_rows: bool = False,
    dedupe_identity_keys: set[str] | None = None,
) -> tuple[list[int], str, int]:
    """Scan rows in order; return indices to keep, last CH cursor, rows examined."""
    from ingest_gates import identity_key_from_row, source_identity_keys_from_frame

    if allow_secondary_mapping_rows:
        pair_keys: frozenset[str] | None = None
    else:
        chunk_keys = source_identity_keys_from_frame(raw)
        if source_identity_keys_acc is not None:
            source_identity_keys_acc.update(chunk_keys)
            pair_keys = frozenset(source_identity_keys_acc)
        else:
            pair_keys = chunk_keys if chunk_keys else None

    keep_idx: list[int] = []
    last_cursor = ""
    examined = 0
    for idx, row in raw.iterrows():
        examined += 1
        last_cursor = batch_line_id(row, idx)
        id_key = identity_key_from_row(row)
        if dedupe_identity_keys is not None and id_key and id_key in dedupe_identity_keys:
            continue
        if _ingest_row_rejected(
            row,
            idx,
            wave_id=wave_id,
            dead=dead,
            secondary_skipped=secondary_skipped,
            rejections=rejections,
            source_identity_keys=pair_keys,
            allow_secondary_mapping_rows=allow_secondary_mapping_rows,
        ):
            continue
        keep_idx.append(idx)
        if dedupe_identity_keys is not None and id_key:
            dedupe_identity_keys.add(id_key)
        if keep_target is not None and already_kept + len(keep_idx) >= keep_target:
            break
    return keep_idx, last_cursor, examined


def _load_clickhouse_for_ingest(
    args,
    *,
    after_id: str | None,
    pull: int,
) -> pd.DataFrame:
    """Fetch CH servable rows; map columns; ingest gates apply subject/secondary (no pre-filter)."""
    from bot_agent_clickhouse import load_servable_for_ingest

    return map_gds_dataframe(
        load_servable_for_ingest(
            limit=int(pull),
            stream=args.stream or None,
            require_vtag=args.require_vtag,
            after_id=after_id,
        )
    )


def _is_clickhouse_memory_error(exc: BaseException) -> bool:
    text = str(exc)
    return "MEMORY_LIMIT" in text or "Code: 241" in text


def _load_clickhouse_for_ingest_retry(
    args,
    *,
    after_id: str | None,
    pull: int,
) -> pd.DataFrame:
    """Retry CH page fetch on server memory limit (241) with backoff."""
    last_err: BaseException | None = None
    for attempt in range(1, INGEST_CH_MAX_RETRIES + 1):
        try:
            return _load_clickhouse_for_ingest(args, after_id=after_id, pull=pull)
        except Exception as exc:
            if not _is_clickhouse_memory_error(exc):
                raise
            last_err = exc
            wait = INGEST_CH_RETRY_SLEEP_SEC * attempt
            print(
                f"ingest: ClickHouse memory limit (241), "
                f"retry {attempt}/{INGEST_CH_MAX_RETRIES} in {wait:.0f}s "
                f"(cursor={after_id or '(start)'}, pull={pull})",
                flush=True,
            )
            time.sleep(wait)
    assert last_err is not None
    raise last_err


def _only_batch_ids(args) -> set[str] | None:
    raw = normalize_field(getattr(args, "only_ids", "") or "")
    path = getattr(args, "only_ids_file", None)
    if path:
        p = Path(path)
        if p.is_file():
            file_ids = {
                line.strip()
                for line in p.read_text(encoding="utf-8").splitlines()
                if line.strip() and not line.strip().startswith("#")
            }
            if raw:
                parts = {x.strip() for x in raw.replace("\n", ",").split(",") if x.strip()}
                return parts | file_ids
            return file_ids or None
    if not raw:
        return None
    parts = {p.strip() for p in raw.replace("\n", ",").split(",") if p.strip()}
    return parts or None


def _filter_work_by_only_ids(work: pd.DataFrame, only: set[str] | None) -> pd.DataFrame:
    if not only or work is None or work.empty:
        return work
    keep = [idx for idx, row in work.iterrows() if batch_line_id(row, idx) in only]
    if not keep:
        print(f"[only-ids] no rows matched from {len(only)} id(s) in work frame", flush=True)
        return work.iloc[0:0].copy()
    print(f"[only-ids] scoped to {len(keep)} row(s)", flush=True)
    return work.loc[keep].copy()


def _load_ingest_cohort(path: Path) -> tuple[frozenset[tuple[str, str]], frozenset[str]]:
    """Allow-list (question_id, version_id) tuples and ``::`` keys for paired secondary skip."""
    from duplicate_mapping import mapping_identity_key

    df = pd.read_parquet(path)
    if "question_id" not in df.columns or "version_id" not in df.columns:
        raise SystemExit(f"--cohort-parquet must have question_id and version_id: {path}")
    tuples: set[tuple[str, str]] = set()
    mapping_keys: set[str] = set()
    for _, row in df.iterrows():
        q = normalize_field(row.get("question_id"))
        v = normalize_field(row.get("version_id"))
        if not q or not v:
            continue
        tuples.add((q, v))
        mapping_keys.add(mapping_identity_key(q, v))
    if not tuples:
        raise SystemExit(f"--cohort-parquet has no identities: {path}")
    return frozenset(tuples), frozenset(mapping_keys)


def _filter_frame_to_cohort(raw: pd.DataFrame, cohort: frozenset[tuple[str, str]]) -> pd.DataFrame:
    if raw is None or raw.empty or not cohort:
        return raw.iloc[0:0].copy() if raw is not None else pd.DataFrame()
    keep = []
    for idx, row in raw.iterrows():
        q = normalize_field(row.get("question_id")) or normalize_field(row.get("id"))
        v = normalize_field(row.get("version_id"))
        if q and v and (q, v) in cohort:
            keep.append(idx)
    return raw.loc[keep].copy() if keep else raw.iloc[0:0].copy()


def _biology_only_working_guard(data: pd.DataFrame, product: str, step: str) -> None:
    assert_biology_only_working(data, product, context=f"{step}")


def _ctx(args):
    wave_id = validate_wave_id(args.wave)
    run_id = args.run_id or utc_stamp()
    product = resolve_product(getattr(args, "product", None))
    os.environ["SVG_PIPELINE_PRODUCT"] = product
    wdir = wave_dir(PROD_ROOT, wave_id, product=product)
    prefix = set_wave_gcs_prefix(wave_id, product=product)
    print(f"[gcs] product={product} BATCH_GCS_PREFIX={prefix}", flush=True)
    os.environ["VERTEX_MAX_LINES"] = str(args.max_vertex_lines)
    os.environ["VERTEX_MAX_BYTES"] = str(int(args.max_vertex_mb * 1024**2))
    os.environ["OPENAI_MAX_LINES"] = str(args.max_openai_lines)
    os.environ["OPENAI_MAX_BYTES"] = str(int(args.max_openai_mb * 1024**2))
    os.environ["BATCH_JSONL_AUDIT_CSV"] = str(wdir / "batch_jsonl_audit.csv")
    os.environ["WAVE_STEP_PROGRESS"] = str(wdir / "step_progress.json")
    os.environ["WAVE_HEARTBEAT"] = str(wdir / "heartbeat.json")
    step = getattr(args, "step", "") or ""
    os.environ["WAVE_CURRENT_STEP"] = step
    os.environ["WAVE_ID"] = wave_id
    os.environ["WAVE_RUN_ID"] = run_id
    os.environ["WAVE_USAGE_DIR"] = str(wdir)
    log_path = PROD_ROOT / "logs" / f"{run_id}.jsonl"
    ctx = {
        "wave_id": wave_id,
        "product": product,
        "run_id": run_id,
        "wdir": wdir,
        "prefix": prefix,
        "log_path": log_path,
        "work_dir": wdir / "batch_jobs",
        "images": wdir / "images",
        "timing": wdir / "batch_stage_timings.csv",
        "write_csv": args.write_csv,
        "dry_run": args.dry_run,
        "poll": not args.no_poll,
        "merge_only": args.merge_only,
        "force": args.force,
        "cleanup": args.cleanup_local,
        "poll_interval": args.poll_interval,
        "t_start": utc_iso(),
    }
    step = getattr(args, "step", "") or ""
    if step in STEP_ORDER:
        append_run_status(
            wdir,
            {
                "run_id": run_id,
                "wave_id": wave_id,
                "step": step,
                "t_start": ctx["t_start"],
                "t_end": "",
                "status": "running",
                "dry_run": args.dry_run,
                "track": _run_track(step),
            },
        )
        write_heartbeat(step=step, phase="step_start")
        _arm_step(wdir)
    return ctx


def _log(ctx, **payload):
    log_event(ctx["log_path"], {"run_id": ctx["run_id"], "wave_id": ctx["wave_id"], **payload})


def _run_track(step: str) -> str:
    """Which board row a run_status line belongs to: `bio` pass, the Bio image step, or PCM/shared."""
    if step == "bio-image":
        return "bio"
    return "bio" if os.getenv("WAVE_TRACK") == "bio" else "pcm"


def _finish(ctx, step, *, status, n_in=0, n_ok=0, n_failed=0, n_skipped=0, n_retried=0, job_name="", error="", extra="", t0=None, fail_exits=True):
    _disarm_step()
    append_run_status(
        ctx["wdir"],
        {
            "run_id": ctx["run_id"],
            "wave_id": ctx["wave_id"],
            "step": step,
            "t_start": ctx.get("t_start") or "",
            "t_end": utc_iso(),
            "status": status,
            "n_in": n_in,
            "n_ok": n_ok,
            "n_failed": n_failed,
            "n_skipped": n_skipped,
            "n_retried": n_retried,
            "job_name": job_name,
            "dry_run": ctx["dry_run"],
            "error": error,
            "extra": extra,
            "track": _run_track(step),
        },
    )
    _log(ctx, step=step, event="step_end", status=status, n_in=n_in, n_ok=n_ok, n_failed=n_failed)
    elapsed = round(time.time() - t0, 2) if t0 is not None else 0.0
    if t0 is not None:
        append_timing(
            ctx["timing"],
            StageTiming(
                stage=step,
                n_rows=n_in,
                t_merged=utc_now(),
                elapsed_s=elapsed,
                job_name=job_name,
                status=status,
                extra=extra,
            ),
        )
        try:
            record_usage(
                ctx["wdir"],
                wave_id=ctx["wave_id"],
                run_id=ctx["run_id"],
                stage=step,
                vendor="wall",
                n_rows=n_in,
                n_ok=n_ok,
                elapsed_s=elapsed,
                extra=f"{status};{extra}"[:500],
            )
        except Exception as exc:
            print(f"[usage] {step}: wall log failed ({exc})", flush=True)
    if n_failed and fail_exits:
        return 3
    return 0


def _honest_status(*, dry_run: bool, submitted: bool, n_ok: int, n_failed: int) -> str:
    if dry_run:
        return "dry_run"
    if submitted:
        return "submitted"
    if n_failed:
        return "partial" if n_ok else "failed"
    return "ok"


def _status_counts(data: pd.DataFrame, col: str) -> tuple[int, int]:
    if col not in data.columns:
        return 0, 0
    s = data[col].astype(str)
    n_ok = int((s == "ok").sum())
    n_fail = int(s.isin({"error", "missing"}).sum())
    return n_ok, n_fail


def _pcm_svg_empty_fails(data: pd.DataFrame) -> int:
    """Yes∩PCM with status ok but no usable svg_code."""
    if "pcm_svg_batch_status" not in data.columns:
        return 0
    n = 0
    for _, row in data.loc[pcm_yes_mask(data)].iterrows():
        st = normalize_field(row.get("pcm_svg_batch_status")).lower()
        if st != "ok":
            continue
        svg = normalize_field(row.get("svg_code"))
        if not svg or svg.upper().startswith("ERROR"):
            n += 1
    return n


def cmd_estimate(args) -> int:
    """Scale this trial's tokens + wall time to --target-n (default 6 lakh)."""
    waves = [validate_wave_id(args.wave)]
    extra = (getattr(args, "also_waves", "") or "").strip()
    for part in extra.split(","):
        part = part.strip()
        if part:
            waves.append(validate_wave_id(part))
    product = resolve_product(getattr(args, "product", None))
    dirs = [wave_dir(PROD_ROOT, wid, product=product) for wid in waves]
    target = int(getattr(args, "target_n", 0) or 600_000)
    report = build_scale_estimate(dirs, target_n=target)
    print(format_scale_report(report), flush=True)
    dest = (
        dirs[0] / "scale_estimate.json"
        if len(dirs) == 1
        else waves_root_dir(PROD_ROOT, product) / "scale_estimate.json"
    )
    write_scale_estimate(report, dest)
    print(f"wrote {dest}", flush=True)
    return 0


def cmd_status(args) -> int:
    from wave_health import retry_track_report

    ctx = _ctx(args)
    path = working_path(ctx["wdir"])
    print("wave:", ctx["wave_id"])
    print("dir:", ctx["wdir"])
    print("gcs prefix:", ctx["prefix"])
    print("working:", path, "exists" if path.is_file() else "MISSING")
    exit_code = 0
    if path.is_file():
        df = load_working(ctx["wdir"])
        print("rows:", len(df))
        if "diagram_required" in df.columns:
            print(df["diagram_required"].astype(str).str.strip().value_counts(dropna=False).to_string())
        if "pipeline_status" in df.columns:
            print(df["pipeline_status"].astype(str).str.strip().value_counts(dropna=False).to_string())
        print()
        print(retry_track_report(ctx["wave_id"], df))
        from wave_health import assess_retry_track

        _refresh_failure_export(ctx, df)
        if not assess_retry_track(df)["complete"]:
            exit_code = 2
    rs = ctx["wdir"] / "run_status.csv"
    if rs.is_file():
        print("\nrun_status (last 12):")
        print(pd.read_csv(rs).tail(12).to_string(index=False))
    return exit_code


def cmd_plan_ingest(args) -> int:
    """Assign each wave a non-overlapping CH slice (run once; then ingest --from-plan in parallel)."""
    from gds_schema import normalize_field
    from ingest_wave_plan import build_ingest_plan, merge_ingest_plan
    from subject_map import served_subjects

    product = resolve_product(getattr(args, "product", None))
    os.environ["SVG_PIPELINE_PRODUCT"] = product
    from clickhouse_subject import ch_subject_prefilter_enabled

    print(f"plan-ingest: served subjects for {product}: {', '.join(served_subjects(product))}")
    if ch_subject_prefilter_enabled(product):
        if os.environ.get("INGEST_CH_DISABLE_SUBJECT_PREFILTER", "").strip().lower() in (
            "1",
            "true",
            "yes",
        ):
            print(
                "plan-ingest: CH subject pre-filter OFF (INGEST_CH_DISABLE_SUBJECT_PREFILTER); "
                "Phy/Chem only in Python gates — simpler CH queries, more rows scanned"
            )
        else:
            print("plan-ingest: ClickHouse WHERE pre-filter on meta_process_response subject (Phy/Chem)")

    waves_raw = (getattr(args, "waves", "") or "").strip() or args.wave
    wave_ids = [w.strip() for w in waves_raw.split(",") if w.strip()]
    if not wave_ids:
        raise SystemExit("plan-ingest: pass --waves w001,w002,... (comma-separated)")
    if not (args.stream or "").strip():
        raise SystemExit("plan-ingest: --stream is required (e.g. STREAM_JEE_MAINS)")
    if args.limit is None:
        raise SystemExit("plan-ingest: --limit is required (rows kept per wave after ingest gates)")
    if args.pull is not None:
        pull_chunk = int(args.pull)
    elif ch_subject_prefilter_enabled(product):
        pull_chunk = PLAN_INGEST_CH_PULL_CHUNK
    else:
        pull_chunk = INGEST_CH_PULL_CHUNK
    materialize = bool(getattr(args, "materialize", False))
    from duplicate_mapping import ensure_mapping_loaded

    ensure_mapping_loaded()
    if materialize:
        print("plan-ingest: --materialize (one CH walk → ingest_plan.json + working.parquet per wave)")
    print(
        f"plan-ingest: CH pull={pull_chunk:,} page_pause={PLAN_INGEST_CH_CHUNK_PAUSE_SEC}s "
        f"(override: --pull, PLAN_INGEST_CH_PULL_CHUNK, PLAN_INGEST_CH_CHUNK_PAUSE_SEC)",
        flush=True,
    )
    initial_after = normalize_field(getattr(args, "after_id", "") or "")
    if initial_after:
        print(f"plan-ingest: CH walk starts after_id={initial_after!r}", flush=True)
    plan = build_ingest_plan(
        wave_ids,
        stream=args.stream.strip(),
        limit_per_wave=int(args.limit),
        require_vtag=args.require_vtag,
        pull_chunk=pull_chunk,
        materialize=materialize,
        product=product,
        force=bool(getattr(args, "force", False)),
        initial_after_id=initial_after or None,
    )
    path = merge_ingest_plan(plan, waves_root_dir(PROD_ROOT, product) / "ingest_plan.json")
    print(f"wrote {path}\n")
    for wid in wave_ids:
        spec = plan["waves"][wid]
        start = spec.get("after_id") or "(start of CH ordering)"
        exp = spec.get("expected_rows", "?")
        warn = spec.get("warning", "")
        line = f"  {wid}: after_id={start!r} limit={spec['limit']} (~{exp} rows kept)"
        if warn:
            line += f"  WARNING: {warn}"
        print(line)
    if materialize:
        print(
            "\nNext: verify slices (working.parquet written during this run):\n"
            f"  python wave_runner.py verify-ingest --wave w001 --waves {','.join(wave_ids)} "
            f"--product {product}"
        )
    else:
        print(
            "\nNext: ingest each wave with --from-plan (parallel ok), or plan-ingest --materialize --force:\n"
            f"  python wave_runner.py ingest --wave w001 --from-plan --force --product {product}\n"
            "\nAfter all ingests finish, verify slices (must pass before images/classifier):\n"
            f"  python wave_runner.py verify-ingest --wave w001 --waves {','.join(wave_ids)} "
            f"--product {product}"
        )
    return 0


def cmd_verify_ingest(args) -> int:
    from ingest_chain_verify import format_report, run_verify

    waves_raw = (getattr(args, "waves", "") or "").strip()
    if not waves_raw:
        raise SystemExit("verify-ingest: pass --waves w001,w002,... (same order as plan-ingest)")
    wave_ids = [w.strip() for w in waves_raw.split(",") if w.strip()]
    product = resolve_product(getattr(args, "product", None))
    report = run_verify(waves_root_dir(PROD_ROOT, product), wave_ids)
    print(format_report(report))
    return 1 if report.failed else 0


def cmd_ingest(args) -> int:
    from ingest_wave_plan import apply_plan_to_ingest_args, warn_if_unplanned_parallel_ingest
    from subject_map import served_subjects

    product = resolve_product(getattr(args, "product", None))
    os.environ["SVG_PIPELINE_PRODUCT"] = product
    if is_biology_only_product(product) and args.pcm_n is not None:
        raise SystemExit(
            "ingest: --pcm-n is not allowed for Biology-only product "
            f"{product} (Physics/Chemistry/Maths are blocked at ingest)."
        )

    if getattr(args, "from_plan", False):
        sl = apply_plan_to_ingest_args(args)
        print(f"ingest: plan slice after_id={sl.after_id or '(start)'} limit={sl.limit}")
    else:
        warn_if_unplanned_parallel_ingest(args)

    ctx = _ctx(args)
    t0 = time.time()
    dest = working_path(ctx["wdir"])
    append_ingest = bool(getattr(args, "append_ingest", False))
    if dest.is_file() and not args.force and not append_ingest:
        df = load_working(ctx["wdir"])
        print(f"skip-ok: {dest} already has {len(df)} rows (use --force to replace or --append)")
        return _finish(ctx, "ingest", status="skipped_all_ok", n_in=len(df), n_skipped=len(df), t0=t0)

    mapping_path = ensure_mapping_loaded()
    print(f"ingest: duplicate mapping loaded from {mapping_path}")
    from clickhouse_subject import ch_subject_prefilter_enabled

    print(f"ingest: served subjects for {product}: {', '.join(served_subjects(product))}")
    if product == "jee_mains":
        print(
            "ingest: JEE Mains keeps rows whose job_meta diagram_required "
            "is neither true nor false"
        )
    if ch_subject_prefilter_enabled(product):
        print("ingest: ClickHouse WHERE pre-filter on meta_process_response subject (Phy/Chem)")

    cohort_allow: frozenset[tuple[str, str]] | None = None
    cohort_path = getattr(args, "cohort_parquet", None)
    if cohort_path:
        cp = Path(cohort_path)
        if not cp.is_file():
            raise SystemExit(f"ingest: --cohort-parquet not found: {cp}")
        cohort_allow, cohort_mapping_keys = _load_ingest_cohort(cp)
        print(
            f"ingest: cohort allow-list {len(cohort_allow):,} identities from {cp}",
            flush=True,
        )

    quota = args.bio_n is not None or args.pcm_n is not None
    post_filter_limit: int | None = None
    if args.source == "csv":
        if not args.csv:
            raise SystemExit("--csv is required with --source csv")
        raw = load_input_csv(args.csv)
        if args.limit is not None and not args.all:
            post_filter_limit = int(args.limit)
    if cohort_allow is not None:
        if args.source != "clickhouse":
            raise SystemExit("ingest: --cohort-parquet requires --source clickhouse")
        cap = getattr(args, "cohort_max_rows", None)
        if args.limit is not None and not args.all:
            post_filter_limit = int(args.limit)
        elif cap is not None:
            post_filter_limit = int(cap)
        else:
            post_filter_limit = len(cohort_allow)
    elif args.source != "csv":
        if not args.all and args.limit is None and not quota:
            raise SystemExit("ingest: pass --limit N, --all, or --bio-n / --pcm-n")
        if not args.all and not quota and args.limit is not None:
            post_filter_limit = int(args.limit)

    dup_path = ctx["wdir"] / "duplicates.csv"
    sec_path = ctx["wdir"] / "secondary_mapping_skipped.csv"
    dead: list[dict] = []
    secondary_skipped: list[dict] = []
    ingest_rejections: list[dict] = []
    reject_path = ctx["wdir"] / "ingest_rejections.csv"
    dups_all: list[pd.DataFrame] = []
    kept_parts: list[pd.DataFrame] = []
    n_fetched = 0
    ch_cursor = (args.after_id or "").strip()
    last_ch_cursor = ""
    ingest_source_identity_keys: set[str] = set()
    if cohort_allow is not None:
        ingest_source_identity_keys.update(cohort_mapping_keys)

    ch_ingest_loop = args.source == "clickhouse" and (
        post_filter_limit is not None or cohort_allow is not None
    )
    if ch_ingest_loop:
        pull_chunk = int(args.pull) if args.pull is not None else INGEST_CH_PULL_CHUNK
        print(
            f"ingest: target {post_filter_limit:,} rows after subject + secondary + ingest gates "
            f"(CH pull chunk={pull_chunk:,})"
        )
        while sum(len(p) for p in kept_parts) < post_filter_limit:
            chunk = _load_clickhouse_for_ingest_retry(
                args, after_id=ch_cursor or None, pull=pull_chunk
            )
            if chunk.empty:
                print("ingest: ClickHouse returned no more rows for this stream/cursor")
                break
            chunk = _drop_blobs(chunk)
            n_fetched += len(chunk)
            chunk, dups = split_duplicate_questions(chunk)
            if not dups.empty:
                dups_all.append(dups)
            if cohort_allow is not None:
                chunk = _filter_frame_to_cohort(chunk, cohort_allow)
            keep_target = post_filter_limit
            if keep_target is None and cohort_allow is not None:
                keep_target = len(cohort_allow)
            keep_idx, last_ch_cursor, _ = _ingest_scan_frame(
                chunk,
                wave_id=ctx["wave_id"],
                dead=dead,
                secondary_skipped=secondary_skipped,
                rejections=ingest_rejections,
                keep_target=keep_target,
                already_kept=sum(len(p) for p in kept_parts),
                source_identity_keys_acc=ingest_source_identity_keys,
            )
            if keep_idx:
                kept_parts.append(chunk.loc[keep_idx])
            if last_ch_cursor:
                ch_cursor = last_ch_cursor
            n_kept = sum(len(p) for p in kept_parts)
            if keep_target is not None and n_kept >= keep_target:
                break
            if cohort_allow is not None and n_kept >= len(cohort_allow):
                break
            if INGEST_CH_CHUNK_PAUSE_SEC > 0:
                time.sleep(INGEST_CH_CHUNK_PAUSE_SEC)
        data = pd.concat(kept_parts, ignore_index=True) if kept_parts else pd.DataFrame()
        if post_filter_limit is not None and not data.empty:
            data = data.head(post_filter_limit)
    else:
        if args.source == "clickhouse":
            limit = None if (args.all or quota) else int(args.limit) if args.limit is not None else None
            pull = args.pull
            if quota and pull is None:
                pull = 8 * ((args.bio_n or 0) + (args.pcm_n or 0)) or None
            raw = load_input_clickhouse(
                limit=limit,
                stream=args.stream or None,
                require_vtag=args.require_vtag,
                after_id=args.after_id or None,
                pull=pull,
            )
        raw = _drop_blobs(raw)
        n_fetched = len(raw)
        raw, dups = split_duplicate_questions(raw)
        if not dups.empty:
            dups_all.append(dups)
        if cohort_allow is not None:
            raw = _filter_frame_to_cohort(raw, cohort_allow)
        if args.source != "csv" and quota:
            raw = take_per_track(raw, bio_n=args.bio_n, pcm_n=args.pcm_n)
            print(f"ingest: per-track quota Bio={args.bio_n} PCM={args.pcm_n} → {raw['subject'].value_counts().to_dict()}")
        keep_idx, last_ch_cursor, _ = _ingest_scan_frame(
            raw,
            wave_id=ctx["wave_id"],
            dead=dead,
            secondary_skipped=secondary_skipped,
            rejections=ingest_rejections,
            keep_target=post_filter_limit,
            already_kept=0,
            source_identity_keys_acc=(
                ingest_source_identity_keys if args.source == "clickhouse" else None
            ),
        )
        data = raw.loc[keep_idx].reset_index(drop=True) if keep_idx else pd.DataFrame()

    dups = pd.concat(dups_all, ignore_index=True) if dups_all else pd.DataFrame()
    if not dups.empty:
        dups.insert(1, "wave_id", ctx["wave_id"])
        dups.insert(2, "dropped_at", utc_iso())
        dups.to_csv(dup_path, index=False)
        print(
            f"ingest: dropped {len(dups)} repeated question(s) (same question_id + version_id); "
            f"full rows saved to {dup_path}"
        )
    elif dup_path.is_file():
        dup_path.unlink()
    if not data.empty:
        from gds_schema import ensure_gds_id_column

        data["batch_line_id"] = [batch_line_id(row, i) for i, row in data.iterrows()]
        data = ensure_gds_id_column(data)
    if append_ingest and dest.is_file():
        prior = load_working(ctx["wdir"])
        n_prior = len(prior)
        if data.empty:
            data = prior
        else:
            combined = pd.concat([prior, data], ignore_index=True)
            if "question_id" in combined.columns and "version_id" in combined.columns:
                combined = combined.drop_duplicates(
                    subset=["question_id", "version_id"], keep="last"
                )
            data = combined.reset_index(drop=True)
        print(
            f"ingest: append merged {n_prior:,} existing + new → {len(data):,} rows in working.parquet",
            flush=True,
        )
    if secondary_skipped:
        pd.DataFrame(secondary_skipped).to_csv(sec_path, index=False)
        print(
            f"ingest: skipped {len(secondary_skipped)} secondary mapping duplicate(s); "
            f"full list in {sec_path}"
        )
    elif sec_path.is_file():
        sec_path.unlink()
    if ingest_rejections:
        pd.DataFrame(ingest_rejections).to_csv(reject_path, index=False)
        print(f"ingest: wrote {len(ingest_rejections)} rejection(s) to {reject_path}")
    elif reject_path.is_file():
        reject_path.unlink()
    write_filter_rejected_identities(ctx["wdir"], ingest_rejections)
    append_dead_letter(ctx["wdir"], dead)
    from ingest_gates import audit_bot_solution_lmm_urls_frame

    bot_lmm_audit = audit_bot_solution_lmm_urls_frame(data)
    bot_lmm_path = ctx["wdir"] / "ingest_bot_solution_lmm_urls.csv"
    if not bot_lmm_audit.empty:
        bot_lmm_audit.to_csv(bot_lmm_path, index=False)
        print(
            f"ingest: {len(bot_lmm_audit)} row(s) have LMM URL(s) in bot_response_solution "
            f"(pre-pipeline risk for double diagram delivery); see {bot_lmm_path.name}",
            flush=True,
        )
        print(
            "  verify-ingest must pass before images/classifier; "
            "re-ingest with INGEST_REJECT_BOT_LMM_URL=1 to drop, or strip URLs upstream.",
            flush=True,
        )
    elif bot_lmm_path.is_file():
        bot_lmm_path.unlink()
    _biology_only_working_guard(data, product, "ingest")
    save_working(data, ctx["wdir"], write_csv=args.write_csv)
    n_sec = len(secondary_skipped)
    if post_filter_limit is not None and len(data) < post_filter_limit:
        print(
            f"warning: kept {len(data):,} rows after all ingest gates "
            f"(wanted --limit {post_filter_limit:,})"
        )
    print(
        f"ingest: kept {len(data)} / {n_fetched} CH rows scanned "
        f"(duplicates: {len(dups)}, secondary_mapping: {n_sec}, dead-letter: {len(dead)})"
    )
    resume = last_ch_cursor or ""
    if not resume and len(data):
        resume = batch_line_id(data.iloc[-1], len(data) - 1)
    print("last CH cursor (use as --after-id):", resume)
    last = resume
    return _finish(
        ctx,
        "ingest",
        status="ok",
        n_in=n_fetched,
        n_ok=len(data),
        n_failed=len(dead),
        n_skipped=len(dups) + n_sec,
        extra=(
            f"after_id={args.after_id or ''}; last={last}; duplicates={len(dups)}; "
            f"secondary_mapping={n_sec}"
        ),
        t0=t0,
        fail_exits=len(data) == 0,
    )


def cmd_images(args) -> int:
    ctx = _ctx(args)
    t0 = time.time()
    data = load_working(ctx["wdir"])
    _biology_only_working_guard(data, ctx["product"], "images")
    n_all = len(data)
    work = work_frame(data, "images", force=args.force)
    only_ids = _only_batch_ids(args)
    if only_ids:
        work = _filter_work_by_only_ids(work, only_ids)
    n_skip = n_all - len(work)
    dead = []
    for idx, row in data.iterrows():
        if str(row.get("question_image_gcs_uri") or "").startswith("gs://"):
            continue
        if pick_question_image_url(row):
            continue
        dead.append(
            {
                "wave_id": ctx["wave_id"],
                "id": batch_line_id(row, idx),
                "step": "images",
                "error_class": "no_image_url",
                "error": "missing question image URL",
                "payload_ref": "",
                "retry_eligible": False,
                "ts": utc_iso(),
            }
        )
    append_dead_letter(ctx["wdir"], dead)
    if work.empty and not args.force:
        print("images: skip-ok, all rows already have gs://")
        return _finish(ctx, "images", status="skipped_all_ok", n_in=n_all, n_skipped=n_skip, t0=t0)
    qdir = ctx["images"] / "question_images"
    csv_path = ctx["wdir"] / "_images_work.csv"
    work.to_csv(csv_path, index=False)
    summary = download_question_images(
        csv_path,
        output_dir=qdir,
        workers=8,
        skip_existing=not args.force,
        update_csv=True,
    )
    print(summary)
    from gds_schema import map_gds_dataframe

    done = map_gds_dataframe(pd.read_csv(csv_path))
    by_id = {batch_line_id(row, i): row for i, row in done.iterrows()}
    for idx, row in data.iterrows():
        rec = by_id.get(batch_line_id(row, idx))
        if rec is None:
            continue
        path = rec.get("question_image_path") if hasattr(rec, "get") else ""
        if path:
            data.at[idx, "question_image_path"] = path
    mapping = {}
    if not ctx["dry_run"]:
        mapping = upload_local_images(
            data,
            local_col="question_image_path",
            gcs_col="question_image_gcs_uri",
            gcs_folder="question_images",
        )
        if ctx["cleanup"]:
            for idx, row in data.iterrows():
                uri = str(row.get("question_image_gcs_uri") or "")
                local = str(row.get("question_image_path") or "").strip()
                if uri.startswith("gs://") and local and Path(local).is_file():
                    Path(local).unlink(missing_ok=True)
    save_working(data, ctx["wdir"], write_csv=args.write_csv)
    n_ok = int(data["question_image_gcs_uri"].astype(str).str.startswith("gs://").sum()) if "question_image_gcs_uri" in data.columns else 0
    n_fail = 0
    if not ctx["dry_run"]:
        for _, row in data.iterrows():
            if not pick_question_image_url(row):
                continue
            uri = str(row.get("question_image_gcs_uri") or "")
            if not uri.startswith("gs://"):
                n_fail += 1
    print("GCS question images this call:", len(mapping), "prefix:", gcs_prefix(), "url_missing_gcs:", n_fail)
    st = _honest_status(dry_run=ctx["dry_run"], submitted=False, n_ok=n_ok, n_failed=n_fail)
    return _finish(ctx, "images", status=st, n_in=n_all, n_ok=n_ok, n_failed=n_fail, n_skipped=n_skip, t0=t0)


def _vertex_merge(ctx, data, stage, by_id):
    paths = stage_paths(ctx["work_dir"], stage)
    if not by_id:
        return data
    if stage == "classifier":
        data = merge_classifier_responses(data, by_id)
        report_batch_merge(data, by_id, keys_path=paths["keys"], stage=stage, work_dir=ctx["work_dir"])
        save_classifier_outputs(data, ctx["wdir"] / "classifier_slim.csv", by_id=by_id, slim_path=paths["output"])
    elif stage == "pcm_svg":
        data = merge_text_column(data, by_id, "svg_code")
        report_batch_merge(data, by_id, keys_path=paths["keys"], stage=stage, work_dir=ctx["work_dir"])
    elif stage == "placement":
        data = merge_placement_responses(data, by_id)
        report_batch_merge(data, by_id, keys_path=paths["keys"], stage=stage, work_dir=ctx["work_dir"])
        data["solution_writer_model"] = MODELS["placement"]
    elif stage == "judge":
        data = merge_judge_responses(data, by_id, retry=False)
        report_batch_merge(data, by_id, keys_path=paths["keys"], stage=stage, work_dir=ctx["work_dir"])
    elif stage == "pcm_retry":
        data = merge_text_column(data, by_id, "svg_code_retry")
        report_batch_merge(data, by_id, keys_path=paths["keys"], stage=stage, work_dir=ctx["work_dir"])
    elif stage == "judge_retry":
        data = merge_judge_responses(data, by_id, retry=True)
        report_batch_merge(data, by_id, keys_path=paths["keys"], stage=stage, work_dir=ctx["work_dir"])
    return data


def _run_vertex(ctx, data, stage, model, requests):
    paths = stage_paths(ctx["work_dir"], stage)
    if ctx["merge_only"]:
        pred_files = list_all_stage_prediction_files(ctx["work_dir"], stage)
        by_id = parse_batch_output_jsonl(pred_files)
        print(f"merge-only {stage}: {len(by_id)} texts from {len(pred_files)} files")
        return _vertex_merge(ctx, data, stage, by_id), ""
    if not requests:
        print(f"{stage}: nothing to submit")
        return data, ""
    by_id = run_vertex_stage(
        stage=stage,
        model=model,
        requests=requests,
        work_dir=ctx["work_dir"],
        timing_log=ctx["timing"],
        dry_run=ctx["dry_run"],
        poll=ctx["poll"],
        poll_interval_s=ctx["poll_interval"],
        auto_retry=True,
        max_auto_retries=1,
    )
    job = ""
    if ctx["timing"].is_file():
        tdf = pd.read_csv(ctx["timing"])
        if not tdf.empty and "job_name" in tdf.columns:
            job = str(tdf[tdf["stage"].astype(str).str.startswith(stage)].iloc[-1].get("job_name") or "")
    if by_id:
        data = _vertex_merge(ctx, data, stage, by_id)
    else:
        print(f"{stage}: no predictions yet (dry-run or --no-poll). JSONL in {paths['dir']}")
    return data, job


def cmd_classifier(args) -> int:
    ctx = _ctx(args)
    t0 = time.time()
    data = load_working(ctx["wdir"])
    _biology_only_working_guard(data, ctx["product"], "classifier")
    n_all = len(data)
    work = work_frame(data, "classifier", force=args.force)
    only_ids = _only_batch_ids(args)
    if only_ids:
        work = _filter_work_by_only_ids(work, only_ids)
    n_skip = n_all - len(work)
    reqs = build_classifier_requests(work)
    print("classifier requests:", len(reqs), "skipped_ok:", n_skip)
    if not reqs and not ctx["merge_only"]:
        return _finish(ctx, "classifier", status="skipped_all_ok", n_in=n_all, n_skipped=n_skip, t0=t0)
    data, job = _run_vertex(ctx, data, "classifier", MODELS["classifier"], reqs)
    save_working(data, ctx["wdir"], write_csv=args.write_csv)
    if "diagram_required" in data.columns:
        print(data["diagram_required"].astype(str).str.strip().value_counts(dropna=False).to_string())
    n_ok = int((data.get("classifier_batch_status", pd.Series(dtype=str)).astype(str) == "ok").sum()) if "classifier_batch_status" in data.columns else 0
    n_fail = int(data.get("classifier_batch_status", pd.Series(dtype=str)).astype(str).isin({"error", "missing"}).sum()) if "classifier_batch_status" in data.columns else 0
    st = _honest_status(dry_run=ctx["dry_run"], submitted=bool(args.no_poll), n_ok=n_ok, n_failed=n_fail)
    return _finish(ctx, "classifier", status=st, n_in=n_all, n_ok=n_ok, n_failed=n_fail, n_skipped=n_skip, job_name=job, t0=t0)


def cmd_pcm_svg(args) -> int:
    ctx = _ctx(args)
    t0 = time.time()
    data = load_working(ctx["wdir"])
    _biology_only_working_guard(data, ctx["product"], "pcm-svg")
    n_all = len(data)
    work = work_frame(data, "pcm_svg", force=args.force)
    only_ids = _only_batch_ids(args)
    if only_ids:
        work = _filter_work_by_only_ids(work, only_ids)
    reqs = build_pcm_svg_requests(work)
    print("pcm-svg requests:", len(reqs))
    if not reqs and not ctx["merge_only"]:
        return _finish(ctx, "pcm-svg", status="skipped_all_ok", n_in=n_all, n_skipped=n_all - len(work), t0=t0)
    data, job = _run_vertex(ctx, data, "pcm_svg", MODELS["pcm_svg"], reqs)
    save_working(data, ctx["wdir"], write_csv=args.write_csv)
    n_ok, n_fail = _status_counts(data, "pcm_svg_batch_status")
    n_fail += _pcm_svg_empty_fails(data)
    st = _honest_status(dry_run=ctx["dry_run"], submitted=bool(args.no_poll), n_ok=n_ok, n_failed=n_fail)
    return _finish(ctx, "pcm-svg", status=st, n_in=n_all, n_ok=n_ok, n_failed=n_fail, n_skipped=n_all - len(work), job_name=job, t0=t0)


def _openai_submit_serial() -> bool:
    """Set OPENAI_IMAGE_SUBMIT_SERIAL=1 to queue one shard at a time."""
    return (os.getenv("OPENAI_IMAGE_SUBMIT_SERIAL") or "").strip() in {"1", "true", "yes"}


def _openai_max_inflight_batches() -> int:
    """Max gpt-image-2 Batch jobs in the org queue at once. 7×~74 lines filled 1M; 6 is the safe wave."""
    raw = (os.getenv("OPENAI_IMAGE_MAX_INFLIGHT_BATCHES") or "6").strip()
    return max(1, min(int(raw), 32))


DOWNLOAD_FAILED_PREFIX = "download_failed:"


def paid_but_not_downloaded(errors: dict) -> set[str]:
    """Ids whose batch finished (billed) but whose PNG download failed; harvest picks them up next run."""
    return {cid for cid, msg in (errors or {}).items() if str(msg).startswith(DOWNLOAD_FAILED_PREFIX)}


def openai_still_queued_ids(*, poll: bool, created_ids, saved) -> set[str]:
    """Ids still in the OpenAI org queue after this submit call.

    --no-poll: every created custom_id stays queued (overlap bio_submit).
    After poll: each created shard was waited on (ok, failed, or download miss).
    Those ids are not in the queue — missing PNGs are retry_1 / resume, not inflight.
    """
    created = {str(x).strip() for x in (created_ids or []) if str(x).strip()}
    got = {str(x).strip() for x in (saved or {}) if str(x).strip()}
    if poll:
        return set()
    return created - got


def _submit_poll_openai_shards(ctx, client, jobs, dest, *, poll: bool, stage_dir=None, on_images=None, progress_step: str = "bio-image"):
    """Create Batch jobs with org-cap estimate. Poll path waits for room; --no-poll does not.

    Advance the shard index only after a successful create. Leftovers go to
    openai_unsubmitted.json for catch-up (skip-if-ok still rebuilds from parquet).
    """
    from openai_image_batch import (
        batch_has_partial_output,
        count_local_inflight_openai_jobs,
        download_batch_images,
        enqueue_block_reason,
        estimate_jsonl_file_enqueue_tokens,
        inflight_enqueue_tokens_from_openai,
        openai_batch_error_text,
        openai_org_enqueue_token_cap,
        openai_org_submit_lock,
        openai_queue_wait_sec,
        openai_wait_other_wave_inflight,
        poll_image_batch,
        save_unsubmitted_shards,
        submit_image_batch,
        write_openai_job_sidecar,
    )

    saved: dict = {}
    errors: dict = {}
    job_names: list[str] = []
    submitted_ids: set[str] = set()
    vendor_fail = ""
    dest = Path(dest)
    dest.mkdir(parents=True, exist_ok=True)
    serial = _openai_submit_serial()
    inflight = 1 if serial else _openai_max_inflight_batches()
    persist_dir = Path(stage_dir) if stage_dir else Path(ctx["work_dir"]) / "bio_image"
    waves_root = Path(ctx["wdir"]).parent
    this_wave = str(ctx.get("wave_id") or "")
    wait_other = openai_wait_other_wave_inflight()
    wait_limit = openai_queue_wait_sec()
    wait_deadline = (time.time() + wait_limit) if (poll and wait_limit > 0) else None
    interval = max(5.0, float(ctx.get("poll_interval") or 30))

    def _poll_one(batch, path: Path) -> None:
        nonlocal vendor_fail
        batch = poll_image_batch(client, batch.id, interval_s=ctx["poll_interval"])
        try:
            write_openai_job_sidecar(batch, jsonl_path=path)
        except Exception:
            pass
        if str(batch.status) in {"failed", "cancelled", "canceled", "expired"}:
            vendor_fail = note_openai_vendor_fail(
                vendor_fail, openai_batch_error_text(batch) or f"OpenAI batch {batch.status}"
            )
            print(f"[openai] shard {Path(path).name} {batch.status}: {vendor_fail[:300]}", flush=True)
            if not batch_has_partial_output(batch):
                return
        part = err = None
        last_exc: Exception | None = None
        for attempt in range(3):
            try:
                part, err = download_batch_images(client, batch, dest)
                break
            except Exception as exc:
                last_exc = exc
                time.sleep(5 * (attempt + 1))
        if part is None:
            vendor_fail = note_openai_vendor_fail(vendor_fail, str(last_exc))
            print(f"[openai] shard {Path(path).name} download failed: {vendor_fail[:300]}", flush=True)
            try:
                for cid in jsonl_custom_ids(path):
                    errors.setdefault(cid, f"{DOWNLOAD_FAILED_PREFIX} {batch.id}: {str(last_exc)[:200]}")
            except Exception:
                pass
            return
        saved.update(part)
        errors.update(err)
        if on_images and part:
            try:
                on_images(part)
            except Exception as exc:
                print(f"[openai] on_images flush failed: {exc}", flush=True)

    def _persist_from(idx: int) -> None:
        rest = [(ep, str(Path(p))) for ep, p in job_list[idx:]]
        try:
            save_unsubmitted_shards(persist_dir, rest)
        except Exception as exc:
            print(f"[openai] could not write unsubmitted list: {exc}", flush=True)
        if rest:
            print(
                f"[openai] {len(rest)} shard(s) not created (queue full or --no-poll cap). "
                "Catch-up / --from bio-image waits for org room (no --force).",
                flush=True,
            )

    def _try_create(endpoint: str, path: Path):
        """Return batch or None. None + last hold means do not advance index."""
        nonlocal vendor_fail
        shard_tok = estimate_jsonl_file_enqueue_tokens(path)
        while True:
            hold = ""
            try:
                with openai_org_submit_lock():
                    queued, n_jobs, list_err, live_ids = inflight_enqueue_tokens_from_openai(client)
                    other = 0
                    if wait_other and not list_err:
                        other = count_local_inflight_openai_jobs(
                            waves_root,
                            exclude_wave=this_wave,
                            live_batch_ids=set(live_ids),
                        )
                    hold = enqueue_block_reason(
                        queued=queued,
                        shard_tok=shard_tok,
                        cap=openai_org_enqueue_token_cap(),
                        n_jobs=n_jobs,
                        other_wave_jobs=other,
                        wait_other=wait_other,
                        list_error=list_err,
                        shard_name=path.name,
                    )
                    if not hold:
                        return submit_image_batch(client, path, endpoint=endpoint), ""
            except Exception as exc:
                msg = str(exc)
                print(f"[openai] shard {path.name} create failed: {msg[:300]}", flush=True)
                if "token_limit" in msg.lower() or "enqueued token" in msg.lower():
                    hold = note_openai_vendor_fail("", msg)
                else:
                    vendor_fail = note_openai_vendor_fail(vendor_fail, msg)
                    return None, "create_error"
            if not poll:
                return None, hold
            if wait_deadline is not None and time.time() >= wait_deadline:
                return None, hold or "queue_wait_deadline"
            print(f"[openai] waiting for org room: {hold}", flush=True)
            write_heartbeat(step=progress_step, phase="wait_queue", extra=(hold or "")[:300])
            write_step_progress(
                step=progress_step,
                phase="wait_queue",
                done=len(job_names),
                total=max(len(job_list), 1),
                extra=(hold or "waiting")[:200],
            )
            time.sleep(interval)

    print(
        f"[openai] GENERATION phase: {len(jobs)} shard(s); "
        f"{'SERIAL submit→poll' if serial else f'submit up to {inflight} at a time, then poll'}; "
        f"{'wait if queue full' if poll else 'no wait (--no-poll / bio_submit)'}",
        flush=True,
    )
    write_step_progress(
        step=progress_step,
        phase="openai_batches",
        done=0,
        total=max(len(jobs), 1),
        extra=f"Submitting generation batches (up to {inflight} at a time)",
    )
    job_list = [(ep, Path(p)) for ep, p in jobs]
    i = 0
    while i < len(job_list):
        pending: list[tuple[object, Path]] = []
        while len(pending) < inflight and i < len(job_list):
            endpoint, path = job_list[i]
            batch, hold = _try_create(endpoint, path)
            if batch is None:
                vendor_fail = note_openai_vendor_fail(vendor_fail, hold)
                print(f"[openai] {hold}", flush=True)
                _persist_from(i)
                # Callers treat poll-mode ids as finished; unpolled batches would be re-packed and re-paid.
                for done_batch, done_path in pending:
                    _poll_one(done_batch, done_path)
                return saved, errors, job_names, vendor_fail, submitted_ids
            i += 1
            job_names.append(getattr(batch, "id", "") or "")
            try:
                submitted_ids.update(jsonl_custom_ids(path))
            except Exception:
                pass
            try:
                write_openai_job_sidecar(batch, jsonl_path=path)
            except Exception:
                pass
            print(f"[openai] submitted {path.name} → {job_names[-1]}", flush=True)
            write_step_progress(
                step=progress_step,
                phase="openai_batches",
                done=len(job_names),
                total=max(len(job_list), 1),
                extra=f"GENERATION submitted {len(job_names)}/{len(job_list)} shards",
            )
            if poll:
                pending.append((batch, path))
        if poll:
            print(f"[openai] polling {len(pending)} in-flight generation batch(es)", flush=True)
            write_heartbeat(
                step=progress_step,
                phase="openai_poll",
                extra=f"polling {len(pending)} generation batch(es)",
            )
            for batch, path in pending:
                _poll_one(batch, path)
        else:
            _persist_from(i)
            return saved, errors, job_names, vendor_fail, submitted_ids
    try:
        save_unsubmitted_shards(persist_dir, [])
    except Exception:
        pass
    return saved, errors, job_names, vendor_fail, submitted_ids


def _line_id_index(df: pd.DataFrame) -> dict[str, Any]:
    return {batch_line_id(row, idx): idx for idx, row in df.iterrows()}


def _bio_image_gcs_persist(
    data: pd.DataFrame,
    ctx: dict,
    part: dict,
    args,
    *,
    stage: str = "bio_image",
) -> None:
    """Upload bio PNGs to GCS and save working.parquet as soon as locals exist."""
    if ctx["dry_run"] or not part:
        return
    merge_openai_image_paths(data, part, path_col="gpt_image_path")
    apply_openai_image_batch_status(data, list(part), part, {}, stage=stage)
    upload_local_images(
        data,
        local_col="gpt_image_path",
        gcs_col="gpt_image_gcs_uri",
        gcs_folder="biology",
        only_line_ids=part.keys(),
        line_id_to_idx=ctx.get("line_id_to_idx"),
    )
    save_working(data, ctx["wdir"], write_csv=args.write_csv)
    print(f"[bio-image] persisted {len(part)} PNG(s) → GCS + working.parquet", flush=True)
    if ctx["cleanup"]:
        for p in part.values():
            Path(p).unlink(missing_ok=True)


def cmd_bio_image(args) -> int:
    from openai_image_batch import (
        build_image_batch_line,
        estimate_jsonl_file_enqueue_tokens,
        harvest_openai_image_jobs,
        openai_client,
        openai_queue_wait_sec,
        prepare_openai_batch_files,
        reconcile_openai_bio_jobs,
        refresh_openai_job_sidecars,
        upload_image_file,
        wait_openai_jobs_terminal,
    )

    ctx = _ctx(args)
    t0 = time.time()
    data = load_working(ctx["wdir"])
    ctx["line_id_to_idx"] = _line_id_index(data)
    _biology_only_working_guard(data, ctx["product"], "bio-image")
    bio_stage = stage_paths(ctx["work_dir"], "bio_image")
    dest = ctx["images"] / "biology"
    dest.mkdir(parents=True, exist_ok=True)
    saved: dict = {}
    errors: dict = {}
    inflight_ids: set[str] = set()
    job_names: list[str] = []
    vendor_fail = ""
    client = None if ctx["dry_run"] else openai_client()
    skip_harvest = bool(getattr(args, "skip_openai_harvest", False))
    if skip_harvest and client is not None and not ctx["merge_only"]:
        print("[bio-image] --skip-openai-harvest: skipping registered batch harvest", flush=True)
    if client is not None and not ctx["merge_only"] and not skip_harvest:
        have_image = _ids_with_bio_image(data, "gpt_image_path", "gpt_image_gcs_uri")
        h_saved, h_err, inflight_ids, harvested_jobs = harvest_openai_image_jobs(
            client, bio_stage["dir"], dest, ctx["wdir"], done_ids=have_image
        )
        saved.update(h_saved)
        errors.update(h_err)
        job_names.extend(harvested_jobs)
        if h_saved:
            _bio_image_gcs_persist(data, ctx, h_saved, args)
            have_image = _ids_with_bio_image(data, "gpt_image_path", "gpt_image_gcs_uri")
        if ctx["poll"] and inflight_ids:
            print(
                f"[openai] Bio collect: {len(inflight_ids)} image(s) still being drawn. Waiting for them.",
                flush=True,
            )
            waited = wait_openai_jobs_terminal(
                client,
                bio_stage["dir"],
                interval_s=ctx["poll_interval"],
                timeout_s=openai_queue_wait_sec(),
                on_tick=lambda n: write_heartbeat(
                    step="bio-image", phase="openai_poll", extra=f"waiting on {n} Bio batch(es)"
                ),
            )
            w_saved, w_err, w_inflight, _ = harvest_openai_image_jobs(
                client, bio_stage["dir"], dest, ctx["wdir"], only_batch_ids=waited, done_ids=have_image
            )
            # Keep ids the first pass held (retrieve/download errors) unless this pass settled them.
            inflight_ids = w_inflight | (inflight_ids - set(w_saved) - set(w_err))
            saved.update(w_saved)
            errors.update(w_err)
            for cid in w_saved:
                errors.pop(cid, None)
            if w_saved:
                _bio_image_gcs_persist(data, ctx, w_saved, args)
                have_image = _ids_with_bio_image(data, "gpt_image_path", "gpt_image_gcs_uri")
        if inflight_ids:
            print(
                f"[openai harvest] {len(inflight_ids)} custom_id(s) still in_progress — will not re-create",
                flush=True,
            )

    work = work_frame(data, "bio_image", force=args.force)
    bio = work[bio_yes_mask(work)] if len(work) else work
    only_ids = _only_batch_ids(args)
    if only_ids:
        bio = _filter_work_by_only_ids(bio, only_ids)
    if inflight_ids and len(bio):
        keep_idx = [idx for idx, row in bio.iterrows() if batch_line_id(row, idx) not in inflight_ids]
        bio = bio.loc[keep_idx] if keep_idx else bio.iloc[0:0]
    print("biology Yes to submit:", len(bio), "in_flight_skip:", len(inflight_ids))
    if bio.empty and not ctx["merge_only"] and not saved and not inflight_ids:
        return _finish(ctx, "bio-image", status="skipped_all_ok", n_in=len(data), n_skipped=len(data), t0=t0)

    n_bio = len(bio)
    print(
        f"[openai] UPLOAD phase: sending {n_bio} question image(s) to OpenAI Files "
        "(not generation yet — wait for GENERATION / submitted batch_…)",
        flush=True,
    )
    write_heartbeat(step="bio-image", phase="openai_upload", extra=f"0/{n_bio} files")
    write_step_progress(
        step="bio-image",
        phase="openai_upload",
        done=0,
        total=max(n_bio, 1),
        extra="Uploading question PNGs to OpenAI Files (not drawing yet)",
    )
    lines = []
    uploaded_n = 0
    for i, (idx, row) in enumerate(bio.iterrows(), start=1):
        local = str(row.get("question_image_path") or "").strip()
        has_file = bool(local) and Path(local).is_file()
        prompt = bio_image_prompt(row, has_image=has_file or bool(str(row.get("static_image_url") or "").strip()))
        file_id = image_url = None
        if has_file and client is not None:
            file_id = upload_image_file(client, Path(local))
            uploaded_n += 1
        elif str(row.get("static_image_url") or "").startswith("http"):
            image_url = str(row.get("static_image_url")).strip()
        lines.append(
            build_image_batch_line(
                custom_id=batch_line_id(row, idx),
                prompt=prompt,
                model=MODELS["bio_image"],
                image_file_id=file_id,
                image_url=image_url,
            )
        )
        if i == n_bio or i % 10 == 0:
            print(f"[openai] UPLOAD {i}/{n_bio} rows ({uploaded_n} files sent to OpenAI Files)", flush=True)
            write_heartbeat(step="bio-image", phase="openai_upload", extra=f"{i}/{n_bio} files")
            write_step_progress(
                step="bio-image",
                phase="openai_upload",
                done=i,
                total=max(n_bio, 1),
                extra=f"Uploaded {uploaded_n} files to OpenAI. Not generating yet.",
            )
    print(f"[openai] UPLOAD done. Next: pack JSONL and submit generation batches.", flush=True)
    bio_stage["keys"].write_text(
        json.dumps([{"idx": int(idx), "batch_line_id": batch_line_id(row, idx)} for idx, row in bio.iterrows()]),
        encoding="utf-8",
    )
    jobs, oversized_ids = ([], [])
    if lines and client is not None:
        write_heartbeat(step="bio-image", phase="openai_pack", extra="packing JSONL")
        write_step_progress(
            step="bio-image",
            phase="openai_pack",
            done=0,
            total=max(len(lines), 1),
            extra="Packing generation JSONL shards",
        )
        jobs, oversized_ids = prepare_openai_batch_files(
            lines,
            bio_stage["dir"],
            stem=f"{ctx['wave_id']}_input",
            stage="bio_image",
            raise_on_fail=not ctx["dry_run"],
        )
        write_step_progress(
            step="bio-image",
            phase="openai_batches",
            done=0,
            total=max(len(jobs), 1),
            extra=f"UPLOAD over. GENERATION: {len(jobs)} shard(s) to submit (max 6 at a time).",
        )
    if ctx["dry_run"]:
        return _finish(
            ctx, "bio-image", status="dry_run" if lines else "empty", n_in=len(data), n_ok=0, n_skipped=len(data) - len(bio), t0=t0
        )
    if not lines:
        st = "ok" if saved and not inflight_ids else ("submitted" if inflight_ids else "skipped_all_ok")
        return _finish(
            ctx,
            "bio-image",
            status=st,
            n_in=len(data),
            n_ok=len(saved),
            n_skipped=len(data),
            job_name=";".join(job_names),
            extra=f"in_flight={len(inflight_ids)}",
            t0=t0,
        )

    dest = ctx["images"] / "biology"
    dest.mkdir(parents=True, exist_ok=True)
    for cid in oversized_ids:
        errors[cid] = "payload_too_large: OpenAI Batch hard cap"
    try:
        def _flush_bio_part(part: dict) -> None:
            _bio_image_gcs_persist(data, ctx, part, args)

        if jobs:
            try:
                enq = sum(estimate_jsonl_file_enqueue_tokens(path) for _, path in jobs)
                totals = UsageTotals(enqueue_tokens_est=int(enq), n_images=len(lines), token_source="openai_enqueue_est")
                print(format_usage_line("bio_image_submit", totals, n_rows=len(lines)), flush=True)
                record_usage(
                    ctx["wdir"],
                    wave_id=ctx["wave_id"],
                    run_id=ctx["run_id"],
                    stage="bio_image",
                    vendor="openai_enqueue",
                    n_rows=len(lines),
                    totals=totals,
                    extra=f"shards={len(jobs)}",
                )
            except Exception as exc:
                print(f"[usage] bio enqueue log failed ({exc})", flush=True)
            part, err, names, vf, created_ids = _submit_poll_openai_shards(
                ctx,
                client,
                jobs,
                dest,
                poll=ctx["poll"],
                stage_dir=bio_stage["dir"],
                on_images=_flush_bio_part if ctx["poll"] else None,
            )
            if ctx["poll"] and client and names:
                r_saved, r_err, _ = reconcile_openai_bio_jobs(
                    client,
                    bio_stage["dir"],
                    dest,
                    ctx["wdir"],
                    done_ids=_ids_with_bio_image(data, "gpt_image_path", "gpt_image_gcs_uri"),
                )
                if r_saved:
                    _bio_image_gcs_persist(data, ctx, r_saved, args)
                    part = {**part, **r_saved}
                errors.update(r_err)
            saved.update(part)
            errors.update(err)
            job_names.extend(names)
            inflight_ids |= openai_still_queued_ids(
                poll=ctx["poll"], created_ids=created_ids, saved=saved
            )
            inflight_ids -= set(saved)
            vendor_fail = vf or vendor_fail
        if ctx["poll"]:
            oversized = set(oversized_ids) | inflight_ids | paid_but_not_downloaded(errors)
            retry_ids = [
                str(ln.get("custom_id") or "")
                for ln in lines
                if str(ln.get("custom_id") or "")
                and str(ln.get("custom_id") or "") not in saved
                and str(ln.get("custom_id") or "") not in oversized
            ]
            retry_ids = list(dict.fromkeys(retry_ids))
            if retry_ids and "token_limit" in (vendor_fail or "").lower():
                print(
                    f"[batch retry] skipped {len(retry_ids)} ids: token_limit / queue full. "
                    "Resume --from bio-image after in_progress jobs finish (no --force).",
                    flush=True,
                )
            elif retry_ids:
                retry_lines = [ln for ln in lines if str(ln.get("custom_id") or "") in set(retry_ids)]
                print(
                    f"[batch retry] bio_image: attempt 1 for {len(retry_lines)} failed/missing ids "
                    "(same as Vertex predictions_retry_1 — not a second full wave)",
                    flush=True,
                )
                retry_jobs, retry_over = prepare_openai_batch_files(
                    retry_lines,
                    bio_stage["dir"],
                    stem=f"{ctx['wave_id']}_input_retry_1",
                    stage="bio_image_retry_1",
                    raise_on_fail=not ctx["dry_run"],
                )
                for cid in retry_over:
                    errors[cid] = "payload_too_large: OpenAI Batch hard cap"
                    oversized.add(cid)
                part2, err2, names2, vf2, created2 = _submit_poll_openai_shards(
                    ctx,
                    client,
                    retry_jobs,
                    dest,
                    poll=True,
                    stage_dir=bio_stage["dir"],
                    on_images=_flush_bio_part,
                )
                if client and names2:
                    r_saved2, r_err2, _ = reconcile_openai_bio_jobs(
                        client,
                        bio_stage["dir"],
                        dest,
                        ctx["wdir"],
                        done_ids=_ids_with_bio_image(data, "gpt_image_path", "gpt_image_gcs_uri"),
                    )
                    if r_saved2:
                        _bio_image_gcs_persist(data, ctx, r_saved2, args)
                        part2 = {**part2, **r_saved2}
                    errors.update(r_err2)
                inflight_ids |= openai_still_queued_ids(
                    poll=True, created_ids=created2, saved=part2
                )
                inflight_ids -= set(part2)
                saved.update(part2)
                errors.update(err2)
                for cid in part2:
                    errors.pop(cid, None)
                job_names.extend(names2)
                vendor_fail = vf2 or vendor_fail
    except Exception as exc:
        vendor_fail = vendor_fail or str(exc)
    if client and ctx["poll"] and not ctx["dry_run"] and not ctx["merge_only"]:
        have_image = _ids_with_bio_image(data, "gpt_image_path", "gpt_image_gcs_uri")
        r_saved, r_err, r_still = reconcile_openai_bio_jobs(
            client, bio_stage["dir"], dest, ctx["wdir"], done_ids=have_image
        )
        if r_saved:
            _bio_image_gcs_persist(data, ctx, r_saved, args)
            saved.update(r_saved)
        errors.update(r_err)
        for cid in r_saved:
            errors.pop(cid, None)
        inflight_bids, _ = refresh_openai_job_sidecars(client, bio_stage["dir"])
        if not inflight_bids:
            inflight_ids.clear()
        else:
            inflight_ids = set(r_still)
    if saved or errors:
        merge_openai_image_paths(data, saved, path_col="gpt_image_path")
        report_openai_batch_merge(
            data,
            [ln["custom_id"] for ln in lines],
            saved,
            errors,
            stage="bio_image",
            stage_dir=bio_stage["dir"],
        )
        if saved and not ctx["dry_run"]:
            upload_local_images(
                data,
                local_col="gpt_image_path",
                gcs_col="gpt_image_gcs_uri",
                gcs_folder="biology",
                only_line_ids=saved.keys(),
                line_id_to_idx=ctx.get("line_id_to_idx"),
            )
            save_working(data, ctx["wdir"], write_csv=args.write_csv)
            if ctx["cleanup"]:
                for p in saved.values():
                    Path(p).unlink(missing_ok=True)
    save_working(data, ctx["wdir"], write_csv=args.write_csv)
    n_ok = len(saved)
    line_ids = [str(ln.get("custom_id") or "") for ln in lines if str(ln.get("custom_id") or "")]
    n_miss = sum(1 for cid in line_ids if cid not in saved and cid not in inflight_ids)
    n_bio_yes = int(bio_yes_mask(data).sum()) if len(data) and "subject" in data.columns else len(bio)
    n_skipped = max(0, len(data) - n_bio_yes)
    err_blob = vendor_fail
    hard_fail = (
        not ctx["dry_run"]
        and not job_names
        and not saved
        and bool(vendor_fail)
        and "token_limit" not in vendor_fail.lower()
        and "other_wave" not in vendor_fail.lower()
        and "enqueue_list_failed" not in vendor_fail.lower()
    )
    turn_hold = (
        not ctx["dry_run"]
        and not ctx["poll"]
        and bool(n_miss)
        and not inflight_ids
        and is_bio_turn_hold(vendor_fail)
    )
    if inflight_ids:
        msg = f"{len(inflight_ids)} Bio ids still in OpenAI queue (have {n_ok} PNGs). Will not re-create those."
        print(f"[bio-image] {msg}", flush=True)
        err_blob = (err_blob + " | " if err_blob else "") + msg
    if turn_hold:
        why = (
            "another wave's Bio is still at OpenAI"
            if "other_wave_inflight" in vendor_fail.lower()
            else "the OpenAI org token queue is full"
        )
        msg = (
            f"Bio waiting its turn: {n_miss} image(s) not sent yet because {why}. "
            "Not a failure. Bio catch-up later in this run submits them. No action needed."
        )
        print(f"[bio-image] {msg}", flush=True)
        return _finish(
            ctx,
            "bio-image",
            status="held",
            n_in=len(data),
            n_ok=n_ok,
            n_skipped=n_skipped,
            job_name=";".join(job_names),
            extra=(msg + " | " + (err_blob or ""))[:2000],
            t0=t0,
        )
    if n_miss and not inflight_ids:
        msg = (
            f"OpenAI Bio incomplete: saved {n_ok} PNGs ({n_miss} missing). "
            "Resume with --from bio-image (skip-if-ok keeps rows that already have gs://)."
        )
        print(f"[bio-image] {msg}", flush=True)
        err_blob = (err_blob + " | " if err_blob else "") + msg
    if inflight_ids and (
        is_bio_turn_hold(vendor_fail)
        or not (vendor_fail and "token_limit" not in (vendor_fail or "").lower() and n_ok == 0)
    ):
        return _finish(
            ctx,
            "bio-image",
            status="submitted",
            n_in=len(data),
            n_ok=n_ok,
            n_skipped=n_skipped,
            job_name=";".join(job_names),
            extra=(err_blob or "")[:2000],
            t0=t0,
        )
    if hard_fail:
        _finish(
            ctx,
            "bio-image",
            status="failed",
            n_in=len(data),
            n_ok=0,
            n_failed=n_miss or max(len(errors), 1),
            n_skipped=n_skipped,
            job_name=";".join(job_names),
            error=(err_blob or "")[:2000],
            t0=t0,
            fail_exits=False,
        )
        print("[bio-image] hard fail (no jobs created). Overlap will not continue to PCM.", flush=True)
        return 1
    if vendor_fail or n_miss:
        return _finish(
            ctx,
            "bio-image",
            status="failed" if n_ok == 0 else "partial",
            n_in=len(data),
            n_ok=n_ok,
            n_failed=n_miss or max(len(errors), 1),
            n_skipped=n_skipped,
            job_name=";".join(job_names),
            error=err_blob[:2000],
            t0=t0,
        )
    return _finish(
        ctx,
        "bio-image",
        status="ok" if ctx["poll"] else "submitted",
        n_in=len(data),
        n_ok=n_ok,
        n_failed=len(errors),
        n_skipped=n_skipped,
        job_name=";".join(job_names),
        t0=t0,
    )


def cmd_materialize(args) -> int:
    ctx = _ctx(args)
    t0 = time.time()
    data = load_working(ctx["wdir"])
    pcm_dir = ctx["images"] / "pcm_diagrams"
    write_heartbeat(step="materialize", phase="pcm_png")
    try:
        from wave_io import write_step_progress

        n_pcm = int((data["svg_code"].astype(str).str.len() > 20).sum()) if "svg_code" in data.columns else 0
        write_step_progress(step="materialize", phase="pcm_png", done=0, total=max(n_pcm, 1), extra="pcm png")
    except Exception:
        pass
    force_mat = bool(args.force)
    only_ids = _only_batch_ids(args)
    if only_ids:
        print(f"[materialize] only_batch_ids={len(only_ids)} (not re-running other rows)", flush=True)
    diagram_gcs: dict[str, str] = {}

    def _flush_pcm_row(_idx, ident: str, paths: list[str]):
        if ctx["dry_run"]:
            return paths
        mapping = upload_pcm_named_paths(
            ident, paths, gcs_folder="pcm_diagrams", skip_existing=not force_mat
        )
        diagram_gcs.update(mapping)
        uris: list[str] = []
        for raw in paths:
            text = str(raw).strip()
            if text.startswith("gs://"):
                uris.append(text)
                continue
            uri = mapping.get(text) or mapping.get(str(Path(text).resolve()), "")
            if uri:
                uris.append(str(uri))
                if ctx["cleanup"] and not text.startswith("gs://"):
                    Path(text).unlink(missing_ok=True)
            else:
                uris.append(text)
        return uris

    data = materialize_pcm(
        data,
        pcm_dir,
        retry=False,
        force=force_mat,
        on_pngs=_flush_pcm_row,
        only_batch_ids=only_ids,
    )
    write_heartbeat(step="materialize", phase="gcs_upload")
    try:
        from wave_io import write_step_progress

        write_step_progress(step="materialize", phase="gcs_upload", done=0, total=1, extra="uploading diagram PNGs")
    except Exception:
        pass
    if not ctx["dry_run"]:
        diagram_gcs.update(
            upload_pcm_diagram_paths(
                data,
                path_col="pcm_diagram_paths",
                gcs_folder="pcm_diagrams",
                skip_existing=not force_mat,
            )
        )
        apply_pcm_gcs_uris(data, diagram_gcs, "pcm_diagram_paths")
        diagram_gcs.update(
            upload_local_images(data, local_col="gpt_image_path", gcs_col="gpt_image_gcs_uri", gcs_folder="biology")
        )
        merge_diagram_gcs_map(ctx["wdir"] / "diagram_gcs_map.json", diagram_gcs)
        if ctx["cleanup"]:
            for key, uri in list(diagram_gcs.items()):
                if str(uri).startswith("gs://") and key and not str(key).startswith("gs://"):
                    Path(key).unlink(missing_ok=True)
            for idx, row in data.iterrows():
                local = str(row.get("gpt_image_path") or "").strip()
                if local and not local.startswith("gs://") and str(row.get("gpt_image_gcs_uri") or "").startswith("gs://"):
                    Path(local).unlink(missing_ok=True)
    save_working(data, ctx["wdir"], write_csv=args.write_csv)
    print("diagram GCS URIs:", len(diagram_gcs))
    if not ctx["dry_run"]:
        write_materialize_batch_reports(ctx["wdir"], data)
    n_fail = 0
    n_ok = 0
    if not ctx["dry_run"] and pcm_yes_mask(data).any():
        for _, row in data.loc[pcm_yes_mask(data)].iterrows():
            err = normalize_field(row.get("pcm_materialize_error"))
            paths = load_pcm_diagram_png_paths(row.get("pcm_diagram_paths"))
            if err or not paths:
                n_fail += 1
            else:
                n_ok += 1
    st = _honest_status(dry_run=ctx["dry_run"], submitted=False, n_ok=n_ok or len(diagram_gcs), n_failed=n_fail)
    return _finish(ctx, "materialize", status=st, n_in=len(data), n_ok=n_ok or len(diagram_gcs), n_failed=n_fail, t0=t0)


def _diagram_gcs_map(ctx, data) -> dict[str, str]:
    path = ctx["wdir"] / "diagram_gcs_map.json"
    mapping = hydrate_diagram_gcs_map(data, load_diagram_gcs_map(path))
    try:
        save_diagram_gcs_map(path, mapping)
    except Exception:
        pass
    return mapping


def cmd_placement(args) -> int:
    ctx = _ctx(args)
    t0 = time.time()
    data = load_working(ctx["wdir"])
    only_ids = _only_batch_ids(args)
    work = work_frame(data, "placement", force=args.force)
    work = _filter_work_by_only_ids(work, only_ids)
    gaps = preflight_pcm_rows_for_placement(work, only_batch_ids=only_ids)
    if gaps:
        preview = ", ".join(f"{ident[:20]}…({reason})" for ident, reason in gaps[:8])
        print(f"[placement] preflight: {len(gaps)} PCM row(s) lack diagram PNGs: {preview}", flush=True)
    gcs_map = _diagram_gcs_map(ctx, data) if not ctx["merge_only"] else {}
    reqs = build_placement_requests(work, gcs_map)
    print("placement requests:", len(reqs))
    if not reqs and not ctx["merge_only"]:
        return _finish(ctx, "placement", status="skipped_all_ok", n_in=len(data), t0=t0)
    data, job = _run_vertex(ctx, data, "placement", MODELS["placement"], reqs)
    save_working(data, ctx["wdir"], write_csv=args.write_csv)
    try:
        from placement_placeholder_audit import (
            audit_placement_placeholders,
            print_placement_placeholder_summary,
            write_placement_placeholder_audit,
        )
        from placement_prose_audit import (
            audit_placement_prose_drift,
            print_placement_prose_summary,
            write_placement_prose_audit,
        )

        audit_df = audit_placement_placeholders(ctx["wdir"])
        print_placement_placeholder_summary(ctx["wdir"], audit_df)
        write_placement_placeholder_audit(ctx["wdir"])
        prose_df = audit_placement_prose_drift(ctx["wdir"])
        print_placement_prose_summary(ctx["wdir"], prose_df)
        write_placement_prose_audit(ctx["wdir"])
    except Exception as exc:
        print(f"[placement-placeholder-audit] skipped: {exc}", flush=True)
    n_ok, n_fail = _status_counts(data, "placement_batch_status")
    st = _honest_status(dry_run=ctx["dry_run"], submitted=bool(args.no_poll), n_ok=n_ok, n_failed=n_fail)
    return _finish(ctx, "placement", status=st, n_in=len(data), n_ok=n_ok or len(reqs), n_failed=n_fail, job_name=job, t0=t0)


def cmd_judge(args) -> int:
    ctx = _ctx(args)
    t0 = time.time()
    data = load_working(ctx["wdir"])
    only_ids = _only_batch_ids(args)
    work = work_frame(data, "judge", force=args.force)
    work = _filter_work_by_only_ids(work, only_ids)
    gcs_map = _diagram_gcs_map(ctx, data) if not ctx["merge_only"] else {}
    reqs = build_judge_requests(work, gcs_map, retry=False)
    print("judge requests:", len(reqs))
    if not reqs and not ctx["merge_only"]:
        _refresh_failure_export(ctx, data)
        return _finish(ctx, "judge", status="skipped_all_ok", n_in=len(data), t0=t0)
    data, job = _run_vertex(ctx, data, "judge", MODELS["judge"], reqs)
    save_working(data, ctx["wdir"], write_csv=args.write_csv)
    _refresh_failure_export(ctx, data)
    n_ok = 0
    n_fail = 0
    if "judge_batch_status" in data.columns:
        n_ok = int((data["judge_batch_status"].astype(str) == "ok").sum())
        n_fail = int(data["judge_batch_status"].astype(str).isin({"error", "missing"}).sum())
    if "tech_judge_overall_verdict" in data.columns:
        n_fail += int(data["tech_judge_overall_verdict"].astype(str).str.upper().str.startswith("ERROR").sum())
    st = _honest_status(dry_run=ctx["dry_run"], submitted=bool(args.no_poll), n_ok=n_ok, n_failed=n_fail)
    return _finish(ctx, "judge", status=st, n_in=len(data), n_ok=n_ok, n_failed=n_fail, job_name=job, t0=t0)


def _ids_with_bio_image(data: pd.DataFrame, path_col: str, gcs_col: str) -> set[str]:
    """Row ids that already hold a drawn (paid) image in the given columns."""
    out: set[str] = set()
    for idx, row in data.iterrows():
        local = str(row.get(path_col) or "").strip()
        gcs = str(row.get(gcs_col) or "").strip()
        if gcs.startswith("gs://") or (local and Path(local).is_file()):
            out.add(batch_line_id(row, idx))
    return out


def _harvest_bio_retry(ctx, data: pd.DataFrame, bio_fail: pd.DataFrame, client, stage_dir, dest, harvest):
    """Merge retry images from earlier bio_retry batches; return the rows that still need a draw.

    Without this, a retry run that stopped after submit (or whose re-judge failed) would
    re-draw every Bio fail row on the next run and pay twice.
    """
    have = _ids_with_bio_image(data, "gpt_image_path_retry", "gpt_image_gcs_uri_retry")
    saved, _, inflight, _ = harvest(client, stage_dir, dest, ctx["wdir"], done_ids=have)
    if saved:
        merge_openai_image_paths(data, saved, path_col="gpt_image_path_retry")
        apply_openai_image_batch_status(data, list(saved), saved, {}, stage="bio_retry")
        save_working(data, ctx["wdir"])
        bio_retry_map = upload_local_images(
            data,
            local_col="gpt_image_path_retry",
            gcs_col="gpt_image_gcs_uri_retry",
            gcs_folder="biology_retry",
            only_line_ids=saved.keys(),
            line_id_to_idx=ctx.get("line_id_to_idx"),
        )
        merge_diagram_gcs_map(ctx["wdir"] / "diagram_gcs_map.json", bio_retry_map)
        save_working(data, ctx["wdir"])
    skip = have | set(saved) | set(inflight)
    keep = [idx for idx, row in bio_fail.iterrows() if batch_line_id(row, idx) not in skip]
    n_skip = len(bio_fail) - len(keep)
    print(
        f"[bio-retry] {len(keep)} row(s) to draw; {n_skip} already have a retry image or are still being drawn "
        f"({len(saved)} collected now, {len(inflight)} in flight)",
        flush=True,
    )
    return bio_fail.loc[keep]


def cmd_retry(args) -> int:
    ctx = _ctx(args)
    t0 = time.time()
    data = load_working(ctx["wdir"])
    ctx["line_id_to_idx"] = _line_id_index(data)
    only_ids = _only_batch_ids(args)
    work = work_frame(data, "retry", force=args.force)
    work = _filter_work_by_only_ids(work, only_ids)
    gcs_map = _diagram_gcs_map(ctx, data)
    pcm_reqs = build_pcm_retry_requests(work, gcs_map)
    print("pcm retry:", len(pcm_reqs))
    if pcm_reqs or ctx["merge_only"]:
        data, _ = _run_vertex(ctx, data, "pcm_retry", MODELS["pcm_retry"], pcm_reqs)
        # A PNG from an earlier svg_code_retry must not stand in for the new one if its render fails.
        if "pcm_diagram_paths_retry" in data.columns:
            for req in pcm_reqs:
                if req[0] in data.index:
                    data.at[req[0], "pcm_diagram_paths_retry"] = ""
        retry_gcs: dict[str, str] = {}

        def _flush_retry_row(_idx, ident: str, paths: list[str]):
            if ctx["dry_run"]:
                return paths
            mapping = upload_pcm_named_paths(
                ident, paths, gcs_folder="pcm_diagrams_retry", skip_existing=False
            )
            retry_gcs.update(mapping)
            uris: list[str] = []
            for raw in paths:
                text = str(raw).strip()
                if text.startswith("gs://"):
                    uris.append(text)
                    continue
                uri = mapping.get(text) or mapping.get(str(Path(text).resolve()), "")
                if uri:
                    uris.append(str(uri))
                    if ctx["cleanup"]:
                        Path(text).unlink(missing_ok=True)
                else:
                    uris.append(text)
            return uris

        data = materialize_pcm(
            data,
            ctx["images"] / "pcm_diagrams",
            retry=True,
            on_pngs=_flush_retry_row,
            only_batch_ids=only_ids,
        )
        if not ctx["dry_run"]:
            retry_gcs.update(
                upload_pcm_diagram_paths(
                    data, path_col="pcm_diagram_paths_retry", gcs_folder="pcm_diagrams_retry", skip_existing=False
                )
            )
            apply_pcm_gcs_uris(data, retry_gcs, "pcm_diagram_paths_retry")
            merge_diagram_gcs_map(ctx["wdir"] / "diagram_gcs_map.json", retry_gcs)
            if ctx["cleanup"]:
                for key, uri in list(retry_gcs.items()):
                    if str(uri).startswith("gs://") and key and not str(key).startswith("gs://"):
                        Path(key).unlink(missing_ok=True)

    # Biology retry uses the same OpenAI path as bio-image; keep it explicit and small.
    from openai_image_batch import (
        build_image_batch_line,
        harvest_openai_image_jobs,
        openai_client,
        prepare_openai_batch_files,
        resolve_openai_edit_source,
        upload_image_file,
    )
    from solution_placement import is_biology_row

    bio_fail = work[work.apply(is_biology_row, axis=1)] if len(work) else work
    lines = []
    client = None
    dest = ctx["images"] / "biology_retry"
    dest.mkdir(parents=True, exist_ok=True)
    bio_stage = stage_paths(ctx["work_dir"], "bio_retry")
    if not ctx["dry_run"] and len(bio_fail):
        client = openai_client()
        bio_fail = _harvest_bio_retry(ctx, data, bio_fail, client, bio_stage["dir"], dest, harvest_openai_image_jobs)
    for idx, row in bio_fail.iterrows():
        local, http_url = resolve_openai_edit_source(
            local_path=str(row.get("gpt_image_path") or ""),
            gcs_uri=str(row.get("gpt_image_gcs_uri") or ""),
            http_url=str(row.get("static_image_url") or ""),
        )
        file_id = None
        if not local:
            gcs = str(row.get("gpt_image_gcs_uri") or "").strip()
            if gcs.startswith("gs://") and client is not None:
                try:
                    local_path = dest / f"{batch_line_id(row, idx)}_src.png"
                    download_gcs_file(gcs, local_path)
                    local = str(local_path)
                except Exception as exc:
                    print(f"[bio-retry] could not pull {gcs}: {exc}", flush=True)
        if local and client is not None and Path(local).is_file():
            file_id = upload_image_file(client, Path(local))
        lines.append(
            build_image_batch_line(
                custom_id=batch_line_id(row, idx),
                prompt=bio_retry_prompt(row),
                model=MODELS["bio_image"],
                image_file_id=file_id,
                image_url=http_url or None,
            )
        )
    vendor_fail = ""
    if lines:
        jobs, oversized_ids = prepare_openai_batch_files(
            lines,
            bio_stage["dir"],
            stem=f"{ctx['wave_id']}_retry",
            raise_on_fail=not ctx["dry_run"],
        )
        if not ctx["dry_run"]:
            saved, errors = {}, {}
            for cid in oversized_ids:
                errors[cid] = "payload_too_large: OpenAI Batch hard cap"
            part, err, _, vf, _ = _submit_poll_openai_shards(
                ctx, client, jobs, dest, poll=ctx["poll"], stage_dir=bio_stage["dir"], progress_step="retry"
            )
            saved.update(part)
            errors.update(err)
            vendor_fail = vf or vendor_fail
            if ctx["poll"]:
                oversized = set(oversized_ids) | paid_but_not_downloaded(errors)
                retry_ids = [
                    str(ln.get("custom_id") or "")
                    for ln in lines
                    if str(ln.get("custom_id") or "") not in saved
                    and str(ln.get("custom_id") or "") not in oversized
                ]
                retry_ids = list(dict.fromkeys(x for x in retry_ids if x))
                if retry_ids and "token_limit" in (vendor_fail or "").lower():
                    print(
                        f"[batch retry] skipped {len(retry_ids)} bio_retry ids: token_limit / queue full.",
                        flush=True,
                    )
                elif retry_ids:
                    retry_lines = [ln for ln in lines if str(ln.get("custom_id") or "") in set(retry_ids)]
                    print(
                        f"[batch retry] bio_retry: attempt 1 for {len(retry_lines)} failed/missing ids",
                        flush=True,
                    )
                    retry_jobs, retry_over = prepare_openai_batch_files(
                        retry_lines,
                        bio_stage["dir"],
                        stem=f"{ctx['wave_id']}_input_retry_1",
                        stage="bio_retry_retry_1",
                        raise_on_fail=not ctx["dry_run"],
                    )
                    for cid in retry_over:
                        errors[cid] = "payload_too_large: OpenAI Batch hard cap"
                    part2, err2, _, vf2, _ = _submit_poll_openai_shards(
                        ctx, client, retry_jobs, dest, poll=True, stage_dir=bio_stage["dir"], progress_step="retry"
                    )
                    saved.update(part2)
                    errors.update(err2)
                    vendor_fail = note_openai_vendor_fail(vendor_fail, vf2 or "")
                    for cid in part2:
                        errors.pop(cid, None)
            if saved or errors:
                merge_openai_image_paths(data, saved, path_col="gpt_image_path_retry")
                report_openai_batch_merge(
                    data, [ln["custom_id"] for ln in lines], saved, errors, stage="bio_retry", stage_dir=bio_stage["dir"]
                )
                if saved:
                    if "gpt_image_gcs_uri_retry" not in data.columns:
                        data["gpt_image_gcs_uri_retry"] = ""
                    bio_retry_map = upload_local_images(
                        data,
                        local_col="gpt_image_path_retry",
                        gcs_col="gpt_image_gcs_uri_retry",
                        gcs_folder="biology_retry",
                        only_line_ids=saved.keys(),
                        line_id_to_idx=ctx.get("line_id_to_idx"),
                    )
                    merge_diagram_gcs_map(ctx["wdir"] / "diagram_gcs_map.json", bio_retry_map)
                    if ctx["cleanup"]:
                        for p in saved.values():
                            Path(p).unlink(missing_ok=True)

    data = materialize_bio_solution_pngs(data, ctx["images"] / "biology_solution_pngs", retry=True)
    gcs_map = _diagram_gcs_map(ctx, data)
    judge_src = retry_judge_frame(data, work)
    if len(judge_src):
        # Re-judging without a retry artifact would judge the original again and publish it
        # (for PCM, next to svg_code_retry, a different drawing).
        have_retry = _ids_with_bio_image(judge_src, "gpt_image_path_retry", "gpt_image_gcs_uri_retry")
        no_retry_img = [
            idx
            for idx, row in judge_src.iterrows()
            if (is_biology_row(row) and batch_line_id(row, idx) not in have_retry)
            or (not is_biology_row(row) and not load_pcm_diagram_png_paths(row.get("pcm_diagram_paths_retry")))
        ]
        if no_retry_img:
            print(
                f"[retry] {len(no_retry_img)} row(s) have no retry image yet; not re-judged "
                "(next `retry` run makes or collects them)",
                flush=True,
            )
            judge_src = judge_src.drop(index=no_retry_img)
    judge_reqs = build_judge_requests(judge_src, gcs_map, retry=True)
    print("re-judge:", len(judge_reqs))
    if judge_reqs or ctx["merge_only"]:
        data, job = _run_vertex(ctx, data, "judge_retry", MODELS["judge"], judge_reqs)
    else:
        job = ""
    save_working(data, ctx["wdir"], write_csv=args.write_csv)
    _refresh_failure_export(ctx, data)
    n_ok = len(pcm_reqs) + len(lines)
    n_fail = 0
    for col in ("pcm_retry_batch_status", "bio_retry_batch_status", "judge_retry_batch_status"):
        _, nf = _status_counts(data, col)
        n_fail += nf
    st = _honest_status(dry_run=ctx["dry_run"], submitted=bool(args.no_poll), n_ok=n_ok, n_failed=n_fail)
    code = _finish(
        ctx,
        "retry",
        status=st,
        n_in=len(work),
        n_ok=n_ok,
        n_failed=n_fail,
        job_name=job,
        extra=(vendor_fail or "")[:2000],
        t0=t0,
    )
    # LMM drops judge-fail rows only when working.parquet has pipeline_status.
    # Finalize is the step that writes that column, so it always follows a finished retry.
    if ctx["dry_run"] or args.no_poll:
        return code
    print("retry finished — running finalize so pipeline_status is on working.parquet", flush=True)
    fin = cmd_finalize(args)
    return fin if fin else code


def _refresh_failure_export(ctx, data: pd.DataFrame) -> int:
    from pipeline_failure_export import write_non_working_failure_export

    n = write_non_working_failure_export(ctx["wdir"], data)
    print(
        f"[export] non_working_failure: {n} row(s) -> {ctx['wdir'] / 'non_working_failure.parquet'}",
        flush=True,
    )
    return n


def cmd_finalize(args) -> int:
    ctx = _ctx(args)
    t0 = time.time()
    data = load_working(ctx["wdir"])
    _refresh_failure_export(ctx, data)
    out = build_output_final(data, ctx["wdir"] / "output_final.csv")
    save_working(out, ctx["wdir"], write_csv=args.write_csv)
    print(out["pipeline_status"].astype(str).value_counts(dropna=False).to_string())
    return _finish(ctx, "finalize", status="ok", n_in=len(out), n_ok=len(out), t0=t0)


def cmd_lmm(args) -> int:
    from lmm_uploader import (
        LMMClient,
        LMMConfig,
        prepare_upload_rows,
        retry_failed_lmm_rows,
        run_bulk_create_phase,
        run_retry_missing_secondary_svg_phase,
        run_upload_phase,
        _upload_png_only_mode,
    )

    ctx = _ctx(args)
    t0 = time.time()
    data = load_working(ctx["wdir"])
    pending = prepare_upload_rows(data, dest_dir=ctx["images"] / "lmm_pngs")
    if args.pilot:
        pending = pending.head(int(args.pilot))
    print("LMM eligible:", len(pending))
    ck = ctx["wdir"] / "lmm_upload_checkpoint.csv"
    if ctx["dry_run"]:
        return _finish(ctx, "lmm", status="dry_run", n_in=len(pending), t0=t0)
    if args.lmm_staging:
        print(
            "LMM is production-only. Drop --lmm-staging. "
            "BFF is always https://api.allen-live.in",
            file=sys.stderr,
        )
        return 2
    os.environ["LMM_BFF_BASE"] = "https://api.allen-live.in"
    if args.lmm_workers:
        os.environ["LMM_UPLOAD_WORKERS"] = str(args.lmm_workers)
    config = LMMConfig.from_env()
    print("LMM BFF:", config.bff_base)
    client = LMMClient(config)
    lmm_limit = int(args.pilot) if args.pilot else None
    checkpoint = run_bulk_create_phase(client, pending, ck, limit=lmm_limit, parallel=True)
    checkpoint = run_upload_phase(client, checkpoint, ck, limit=lmm_limit)
    checkpoint = retry_failed_lmm_rows(client, pending, checkpoint, ck, limit=lmm_limit)
    png_only = _upload_png_only_mode()
    if png_only:
        print(
            "lmm: skipping secondary SVG (LMM_UPLOAD_PNG_ONLY); "
            "run lmm-retry-secondary after all waves",
            flush=True,
        )
    else:
        checkpoint = run_retry_missing_secondary_svg_phase(client, checkpoint, ck)
    from lmm_diagram2 import checkpoint_has_diagram2_work, run_diagram2_lmm_for_wave

    skip_d2 = os.environ.get("LMM_SKIP_DIAGRAM2", "").strip().lower() in {"1", "true", "yes"}
    needs_d2 = not skip_d2 and checkpoint_has_diagram2_work(checkpoint)
    publish_data = data
    if needs_d2:
        print("lmm: primary done — running lmm-diagram2 for <diagram_n> slots 2+", flush=True)
        write_lmm_publish_outputs(ctx, data, checkpoint)
        working = load_working(ctx["wdir"])
        publish_data, d2_ck = run_diagram2_lmm_for_wave(
            client, working, ctx["wdir"], limit=lmm_limit
        )
        save_working(publish_data, ctx["wdir"], write_csv=args.write_csv)
        if not d2_ck.empty:
            from lmm_diagram2 import summarize_extra_diagram_checkpoints

            d2_ok, d2_fail = summarize_extra_diagram_checkpoints([d2_ck])
            print(f"lmm-diagram2 (slots 2+): {d2_ok} uploaded, {d2_fail} failed", flush=True)
        if not os.environ.get("LMM_SKIP_SECONDARY_COPY", "").strip().lower() in {"1", "true", "yes"}:
            print("lmm: eng-final-secondary-copy after diagram2", flush=True)
            _eng_final_secondary_copy_for_wave(ctx["wave_id"], dry_run=False)
    elif skip_d2:
        print("lmm: skipping lmm-diagram2 (LMM_SKIP_DIAGRAM2=1)", flush=True)
    n_ok = int(checkpoint["lmm_upload_status"].astype(str).isin(LMM_UPLOAD_OK).sum()) if not checkpoint.empty else 0
    n_fail = (
        int((~checkpoint["lmm_upload_status"].astype(str).isin({*LMM_UPLOAD_OK, "pending_upload"})).sum())
        if not checkpoint.empty
        else 0
    )
    n_url = write_lmm_publish_outputs(ctx, publish_data, checkpoint)
    print(f"LMM publish CSV has {n_url} solutions with PNG URLs")
    st = _honest_status(dry_run=False, submitted=False, n_ok=n_ok, n_failed=n_fail)
    return _finish(ctx, "lmm", status=st, n_in=len(pending), n_ok=n_ok, n_failed=n_fail, t0=t0)


def cmd_lmm_smoke(args) -> int:
    """Upload one pending checkpoint row (validates BFF + S3 + checkpoint patch)."""
    from lmm_uploader import LMMClient, LMMConfig, load_lmm_checkpoint, run_upload_phase

    ctx = _ctx(args)
    t0 = time.time()
    ck = ctx["wdir"] / "lmm_upload_checkpoint.csv"
    if not ck.is_file():
        print(f"no {ck.name} — run `lmm` (bulk_create) first", file=sys.stderr)
        return 2
    if ctx["dry_run"]:
        return _finish(ctx, "lmm-smoke", status="dry_run", n_in=1, t0=t0)
    os.environ["LMM_BFF_BASE"] = "https://api.allen-live.in"
    os.environ["LMM_UPLOAD_WORKERS"] = "1"
    os.environ["LMM_CHECKPOINT_FLUSH_EVERY"] = "1"
    config = LMMConfig.from_env()
    print("LMM smoke: BFF", config.bff_base, flush=True)
    client = LMMClient(config)
    checkpoint = load_lmm_checkpoint(ck)
    checkpoint = run_upload_phase(client, checkpoint, ck, limit=1, parallel=False)
    ok = checkpoint["lmm_upload_status"].astype(str).isin(LMM_UPLOAD_OK)
    n_ok = int(ok.sum())
    sample = checkpoint.loc[ok].head(1)
    if not sample.empty:
        row = sample.iloc[0]
        print(
            "smoke ok:",
            row.get("gds_id"),
            row.get("lmm_upload_status"),
            str(row.get("lmm_diagram_png_url") or "")[:80],
            flush=True,
        )
    else:
        fail = checkpoint[checkpoint["lmm_upload_status"].astype(str) == "upload_failed"].tail(1)
        if not fail.empty:
            print("smoke failed:", fail.iloc[0].get("lmm_upload_error"), file=sys.stderr)
        return _finish(ctx, "lmm-smoke", status="failed", n_in=1, n_ok=0, n_failed=1, t0=t0)
    return _finish(ctx, "lmm-smoke", status="ok", n_in=1, n_ok=n_ok, n_failed=0, t0=t0)


def _write_lmm_preview_html(df: pd.DataFrame, dest: Path, wave_id: str) -> None:
    rows = []
    for _, row in df.iterrows():
        url = str(row.get("lmm_diagram_png_url") or "").strip()
        if not url.startswith("http"):
            continue
        ident = str(row.get("gds_id") or row.get("batch_line_id") or "")
        subj = html.escape(str(row.get("subject") or ""))
        status = html.escape(str(row.get("lmm_upload_status") or row.get("pipeline_status") or ""))
        sol = html.escape(str(row.get("solution_final") or row.get("solution_with_image") or ""))
        rows.append(
            "<article class='card'>"
            f"<h2>{html.escape(ident)}</h2>"
            f"<p class='meta'>{subj} · {status}</p>"
            f"<img src='{html.escape(url, quote=True)}' alt='diagram'/>"
            f"<pre>{sol}</pre>"
            "</article>"
        )
    dest.write_text(
        "<!DOCTYPE html><html><head><meta charset='utf-8'/>"
        f"<title>{html.escape(wave_id)} LMM preview</title>"
        "<style>body{font:14px/1.4 system-ui;margin:24px;background:#f6f7f9;color:#111}"
        ".card{background:#fff;border:1px solid #ddd;border-radius:8px;padding:16px;margin:0 0 24px}"
        "img{max-width:min(720px,100%);height:auto;display:block;margin:12px 0}"
        "pre{white-space:pre-wrap;background:#f3f4f6;padding:12px;overflow:auto}</style>"
        f"</head><body><h1>{html.escape(wave_id)} — published diagrams (local preview)</h1>"
        f"<p>{len(rows)} row(s) with an LMM PNG URL. This file is only on this machine.</p>"
        + "".join(rows)
        + "</body></html>",
        encoding="utf-8",
    )


LMM_UPLOAD_OK = frozenset({"uploaded", "uploaded_png_only", "ok"})


def write_completed_identities(wdir: Path, merged: pd.DataFrame) -> int:
    """Rows that finished judge + LMM upload (same ok statuses as ``cmd_lmm``)."""
    wdir = Path(wdir)
    if merged is None or merged.empty or "lmm_upload_status" not in merged.columns:
        return write_completed_identities_triples(wdir, pd.DataFrame())
    ok_mask = merged["lmm_upload_status"].astype(str).isin(LMM_UPLOAD_OK)
    return write_completed_identities_triples(wdir, merged.loc[ok_mask])


def dedupe_lmm_checkpoint(checkpoint: pd.DataFrame) -> pd.DataFrame:
    """One row per gds_id (last with a material_id wins) so the publish merge never adds rows."""
    ck = checkpoint.copy()
    ck["gds_id"] = ck["gds_id"].astype(str)
    mat = ck["material_id"] if "material_id" in ck.columns else pd.Series("", index=ck.index)
    ck["_has_mat"] = mat.fillna("").astype(str).str.strip().ne("")
    ck["_order"] = range(len(ck))
    ck = ck.sort_values(["_has_mat", "_order"]).drop_duplicates("gds_id", keep="last")
    return ck.sort_values("_order").drop(columns=["_has_mat", "_order"])


def write_lmm_publish_outputs(ctx, data: pd.DataFrame, checkpoint: pd.DataFrame) -> int:
    """Write wave table + LMM URLs. Called from the lmm step after upload."""
    from gds_schema import ensure_gds_id_column

    out = ensure_gds_id_column(data.copy())
    if checkpoint is None or checkpoint.empty:
        print("LMM: no checkpoint rows to join")
        return 0
    keep = [
        c
        for c in [
            "gds_id",
            "material_id",
            "lmm_diagram_png_url",
            "lmm_diagram_svg_url",
            "solution_final",
            "lmm_upload_status",
            "lmm_upload_error",
        ]
        if c in checkpoint.columns
    ]
    ck_join = dedupe_lmm_checkpoint(checkpoint)
    # After lmm-diagram2, ``out`` already has solution_final with both CDN URLs; do not
    # overwrite from primary LMM checkpoint (diagram 1 only).
    prefer_out_solution = (
        "solution_final" in out.columns
        and out["solution_final"].fillna("").astype(str).str.strip().ne("").any()
    )
    if prefer_out_solution and "solution_final" in keep:
        keep_ck = [c for c in keep if c != "solution_final"]
        drop_existing = [c for c in keep_ck if c != "gds_id" and c in out.columns]
        if drop_existing:
            out = out.drop(columns=drop_existing)
        merged = out.merge(ck_join[keep_ck], on="gds_id", how="left")
        ck_sol = ck_join[["gds_id", "solution_final"]] if "solution_final" in ck_join.columns else None
        if ck_sol is not None:
            merged = merged.merge(ck_sol.rename(columns={"solution_final": "_solution_final_ck"}), on="gds_id", how="left")
            base = merged["solution_final"].fillna("").astype(str).str.strip()
            merged["solution_final"] = merged["solution_final"].where(
                base.ne(""),
                merged["_solution_final_ck"],
            )
            merged = merged.drop(columns=["_solution_final_ck"])
    else:
        drop_existing = [c for c in keep if c != "gds_id" and c in out.columns]
        if drop_existing:
            out = out.drop(columns=drop_existing)
        merged = out.merge(ck_join[keep], on="gds_id", how="left")
    csv_path = ctx["wdir"] / "lmm_publish.csv"
    parquet = ctx["wdir"] / "lmm_publish.parquet"
    html_path = ctx["wdir"] / "lmm_preview.html"
    merged.to_csv(csv_path, index=False)
    merged.to_parquet(parquet, index=False)
    merged.to_csv(ctx["wdir"] / "output_final.csv", index=False)
    _write_lmm_preview_html(merged, html_path, ctx["wave_id"])
    save_working(merged, ctx["wdir"], write_csv=ctx.get("write_csv", False))
    n_url = 0
    if "lmm_diagram_png_url" in merged.columns:
        n_url = int(merged["lmm_diagram_png_url"].fillna("").astype(str).str.startswith("http").sum())
    print(f"wrote {csv_path}")
    print(f"wrote {parquet}")
    print(f"wrote {html_path}")
    print("updated working.parquet and output_final.csv with solution_final")
    write_completed_identities(ctx["wdir"], merged)
    from complete_eng_final_export import write_complete_eng_final_export
    from wave_delivery_export import write_wave_delivery_exports

    write_wave_delivery_exports(ctx["wdir"], merged, ctx["wave_id"])
    write_complete_eng_final_export(
        ctx["wdir"],
        ctx["wave_id"],
        ctx.get("product") or resolve_product(None),
    )
    return n_url


def _eng_final_secondary_copy_for_wave(wave_id: str, *, dry_run: bool = False) -> None:
    from secondary_duplicate_delivery import copy_secondary_solutions_for_wave, summarize_report

    root = _repo_root.REPO_ROOT
    report = copy_secondary_solutions_for_wave(root, wave_id, dry_run=dry_run)
    print(summarize_report(report), flush=True)


def cmd_lmm_diagram2(args) -> int:
    """Upload diagram slots 2+ (separate materials each); does not re-run primary LMM."""
    import os

    from lmm_diagram2 import count_extra_diagram_upload_pending, run_diagram2_lmm_for_wave, summarize_extra_diagram_checkpoints
    from lmm_uploader import LMMClient, LMMConfig

    ctx = _ctx(args)
    t0 = time.time()
    data = load_working(ctx["wdir"])
    pending_n = count_extra_diagram_upload_pending(data, dest_dir=ctx["images"] / "lmm_pngs")
    if ctx["dry_run"]:
        return _finish(ctx, "lmm-diagram2", status="dry_run", n_in=pending_n, t0=t0)
    if pending_n == 0:
        print(f"{ctx['wave_id']}: no extra-diagram LMM work (no <diagram_2>+ placeholders with PNGs)")
        return _finish(ctx, "lmm-diagram2", status="ok", n_in=0, n_ok=0, t0=t0)
    os.environ["LMM_BFF_BASE"] = "https://api.allen-live.in"
    if args.lmm_workers:
        os.environ["LMM_UPLOAD_WORKERS"] = str(args.lmm_workers)
    client = LMMClient(LMMConfig.from_env())
    patched, d2_ck = run_diagram2_lmm_for_wave(client, data, ctx["wdir"], limit=int(args.pilot) if args.pilot else None)
    save_working(patched, ctx["wdir"], write_csv=args.write_csv)
    n_ok, n_fail = summarize_extra_diagram_checkpoints([d2_ck]) if not d2_ck.empty else (0, 0)
    ck_path = ctx["wdir"] / "lmm_upload_checkpoint.csv"
    ck = pd.read_csv(ck_path, low_memory=False) if ck_path.is_file() else pd.DataFrame()
    n_url = write_lmm_publish_outputs(ctx, patched, ck)
    print(f"LMM publish CSV has {n_url} solutions with PNG URLs (after diagram2 patch)")
    skip_sec = os.environ.get("LMM_SKIP_SECONDARY_COPY", "").strip().lower() in {"1", "true", "yes"}
    if not skip_sec:
        print("lmm-diagram2: eng-final-secondary-copy (primary → secondary duplicate ids)", flush=True)
        _eng_final_secondary_copy_for_wave(ctx["wave_id"], dry_run=False)
    st = _honest_status(dry_run=False, submitted=False, n_ok=n_ok, n_failed=n_fail)
    return _finish(ctx, "lmm-diagram2", status=st, n_in=pending_n, n_ok=n_ok, n_failed=n_fail, t0=t0)


def cmd_lmm_report(args) -> int:
    ctx = _ctx(args)
    t0 = time.time()
    data = load_working(ctx["wdir"])
    ck_path = ctx["wdir"] / "lmm_upload_checkpoint.csv"
    ck = pd.read_csv(ck_path, low_memory=False) if ck_path.is_file() else pd.DataFrame()
    n_url = write_lmm_publish_outputs(ctx, data, ck)
    return _finish(ctx, "lmm-report", status="ok", n_in=len(data), n_ok=n_url, t0=t0)


def cmd_complete_eng_final(args) -> int:
    """Build Complete_Eng_final_image_* from output_final census + Eng_final shards."""
    from complete_eng_final_export import write_complete_eng_final_export

    ctx = _ctx(args)
    t0 = time.time()
    census = getattr(args, "census", None)
    eng = getattr(args, "eng_final", None)
    write_complete_eng_final_export(
        ctx["wdir"],
        ctx["wave_id"],
        ctx["product"],
        census_path=Path(census) if census else None,
        eng_final_path=Path(eng) if eng else None,
        wave_only_census=bool(getattr(args, "complete_wave_only_census", False)),
    )
    return _finish(ctx, "complete-eng-final", status="ok", n_in=0, n_ok=0, t0=t0)


def cmd_eng_final_secondary_copy(args) -> int:
    """Copy canonical primary Eng_final solution onto secondary duplicate-mapping ids for this wave."""
    from secondary_duplicate_delivery import copy_secondary_solutions_for_wave, summarize_report

    ctx = _ctx(args)
    t0 = time.time()
    dry = bool(getattr(args, "dry_run", False))
    root = _repo_root.REPO_ROOT
    report = copy_secondary_solutions_for_wave(root, ctx["wave_id"], dry_run=dry)
    print(summarize_report(report))
    st = report.get("stats") or {}
    n_ok = int(st.get("inserted", 0)) + int(st.get("replaced", 0)) + int(st.get("already_ok", 0))
    n_in = int(st.get("secondaries_in_wave", 0))
    status = "ok" if not st.get("errors") and int(st.get("primary_missing", 0)) == 0 else "partial"
    return _finish(ctx, "eng-final-secondary-copy", status=status, n_in=n_in, n_ok=n_ok, t0=t0)


def cmd_eng_final_repair_parquet(args) -> int:
    """Backfill Eng_final_image_*.parquet next to existing CSV exports (no LMM re-upload)."""
    from wave_delivery_export import repair_missing_eng_final_parquets

    ctx = _ctx(args)
    t0 = time.time()
    n = repair_missing_eng_final_parquets(ctx["wdir"])
    print(f"eng-final-repair-parquet: backfilled {n} parquet file(s) in {ctx['wave_id']}")
    return _finish(ctx, "eng-final-repair-parquet", status="ok", n_in=n, n_ok=n, t0=t0)


def cmd_repair_diagram_delivery(args) -> int:
    """Fix malformed <diagram_n> and inject LMM URLs into working + latest Eng_final."""
    from repair_diagram_placeholder_delivery import repair_wave

    ctx = _ctx(args)
    t0 = time.time()
    dry = bool(getattr(args, "dry_run", False))
    repaired, eng_path = repair_wave(ctx["wdir"], dry_run=dry)
    n = len(repaired)
    status = "ok" if n else "skipped"
    if eng_path:
        print(f"repair-diagram-delivery: patched Eng_final {eng_path.name}", flush=True)
    return _finish(ctx, "repair-diagram-delivery", status=status, n_in=n, n_ok=n, t0=t0)


def cmd_wave_sanity(args) -> int:
    """Post-LMM Eng_final checks before prod handoff (see sanity_checks_in_each_WAVE/)."""
    from sanity_checks_in_each_WAVE.wave_sanity import main as sanity_main

    wave_ids = _wave_ids_for_lmm_retry(args)
    fail_on_warn = bool(getattr(args, "sanity_fail_on_warn", False))
    head_n = int(getattr(args, "http_head_sample", 0) or 0)
    worst = 0
    for wid in wave_ids:
        argv = ["--wave", wid]
        product = resolve_product(getattr(args, "product", None))
        argv.extend(["--product", product])
        if fail_on_warn:
            argv.append("--fail-on-warn")
        if head_n > 0:
            argv.extend(["--http-head-sample", str(head_n)])
        code = sanity_main(argv)
        worst = max(worst, code)
    if len(wave_ids) > 1:
        try:
            from sanity_checks_in_each_WAVE.sanity_report_csv import write_campaign_sanity_csv

            root = _repo_root.REPO_ROOT
            out = write_campaign_sanity_csv(root, wave_ids, product=resolve_product(getattr(args, "product", None)))
            if out:
                print(f"campaign wave-sanity: wrote {out}", flush=True)
        except Exception as exc:
            print(f"campaign wave-sanity csv skipped: {exc}", flush=True)
    return worst


def cmd_wave_summary_report(args) -> int:
    """Write w00N_summary_report.csv and/or waves/all_waves_report_1_15.csv."""
    from wave_summary_report import (
        default_campaign_wave_ids,
        write_campaign_summary_report,
        write_wave_summary_report,
    )

    ctx = _ctx(args)
    root = _repo_root.REPO_ROOT
    t0 = time.time()
    raw = normalize_field(getattr(args, "waves", "") or "")
    wave_ids = [w.strip() for w in raw.split(",") if w.strip()] if raw else [ctx["wave_id"]]
    for wid in wave_ids:
        wdir = waves_root_dir(root) / wid
        if wdir.is_dir():
            p = write_wave_summary_report(wdir, wid, root)
            print(f"wrote {p}", flush=True)
    if getattr(args, "campaign", False) or len(wave_ids) > 1:
        ids = wave_ids if len(wave_ids) > 1 else default_campaign_wave_ids(root)
        out = write_campaign_summary_report(root, ids)
        print(f"wrote {out}", flush=True)
    return _finish(ctx, "wave-summary-report", status="ok", n_in=len(wave_ids), n_ok=len(wave_ids), t0=t0)


def _wave_ids_for_lmm_retry(args) -> list[str]:
    raw = normalize_field(getattr(args, "waves", "") or "")
    if raw:
        return [w.strip() for w in raw.split(",") if w.strip()]
    return [normalize_field(args.wave)]


def _cmd_lmm_retry_failures_one_wave(args) -> int:
    from lmm_uploader import (
        LMMClient,
        LMMConfig,
        load_lmm_checkpoint,
        prepare_upload_rows,
        retry_lmm_failures_until_clean,
        run_retry_missing_secondary_svg_phase,
        summarize_lmm_retry_work,
        write_lmm_failure_report,
    )

    ctx = _ctx(args)
    t0 = time.time()
    ck_path = ctx["wdir"] / "lmm_upload_checkpoint.csv"
    if not ck_path.is_file():
        print(f"{ctx['wave_id']}: no {ck_path.name} — run `lmm` first", flush=True)
        return 2
    checkpoint = load_lmm_checkpoint(ck_path)
    before = summarize_lmm_retry_work(checkpoint)
    print(
        f"{ctx['wave_id']}: LMM retry queue — {before['total']} row(s) "
        f"({before['upload_failed']} upload_failed, "
        f"{before['bulk_create_blocked']} bulk_create_blocked, "
        f"{before['pending_upload']} pending_upload)",
        flush=True,
    )
    report_path = ctx["wdir"] / "lmm_failures_to_retry.csv"
    n_report = write_lmm_failure_report(checkpoint, report_path)
    if n_report:
        print(f"wrote {report_path} ({n_report} row(s))", flush=True)

    data = load_working(ctx["wdir"])
    pending = prepare_upload_rows(data, dest_dir=ctx["images"] / "lmm_pngs")
    if ctx["dry_run"]:
        return _finish(ctx, "lmm-retry-failures", status="dry_run", n_in=before["total"], t0=t0)

    if before["total"] == 0:
        n_url = write_lmm_publish_outputs(ctx, data, checkpoint)
        print(f"LMM publish CSV has {n_url} solutions with PNG URLs (nothing to retry)")
        return _finish(ctx, "lmm-retry-failures", status="ok", n_in=0, n_ok=n_url, t0=t0)

    os.environ["LMM_BFF_BASE"] = "https://api.allen-live.in"
    workers = int(args.lmm_workers) if int(getattr(args, "lmm_workers", 0) or 0) > 0 else 1
    os.environ["LMM_UPLOAD_WORKERS"] = str(workers)
    os.environ["LMM_BULK_CREATE_WORKERS"] = "1"
    config = replace(LMMConfig.from_env(), upload_workers=workers, bulk_create_workers=1)
    print(f"LMM BFF: {config.bff_base} (upload_workers={workers})", flush=True)
    client = LMMClient(config)
    max_rounds = int(getattr(args, "lmm_retry_max_rounds", 0) or 0) or 40
    checkpoint = retry_lmm_failures_until_clean(
        client,
        pending,
        checkpoint,
        ck_path,
        max_rounds=max_rounds,
    )
    from lmm_uploader import _upload_png_only_mode

    if not _upload_png_only_mode():
        checkpoint = run_retry_missing_secondary_svg_phase(client, checkpoint, ck_path)
    after = summarize_lmm_retry_work(checkpoint)
    write_lmm_failure_report(checkpoint, report_path)
    n_ok = int(checkpoint["lmm_upload_status"].astype(str).isin(LMM_UPLOAD_OK).sum()) if not checkpoint.empty else 0
    n_fail = after["total"]
    n_url = write_lmm_publish_outputs(ctx, data, checkpoint)
    print(f"LMM publish CSV has {n_url} solutions with PNG URLs")
    st = _honest_status(dry_run=False, submitted=False, n_ok=n_ok, n_failed=n_fail)
    return _finish(
        ctx,
        "lmm-retry-failures",
        status=st,
        n_in=before["total"],
        n_ok=n_ok,
        n_failed=n_fail,
        t0=t0,
    )


def cmd_lmm_retry_failures(args) -> int:
    """Re-upload only LMM failures from lmm_upload_checkpoint.csv (sequential by default)."""
    wave_ids = _wave_ids_for_lmm_retry(args)
    worst = 0
    for wid in wave_ids:
        args.wave = wid
        code = _cmd_lmm_retry_failures_one_wave(args)
        worst = max(worst, code)
        if code not in (0, 3) and len(wave_ids) > 1:
            print(f"stopping multi-wave retry after {wid} (exit {code})", flush=True)
            break
    return worst


def cmd_lmm_retry_secondary(args) -> int:
    """Re-upload SVG (SECONDARY) for rows that already have PNG + material_id."""
    from lmm_uploader import (
        LMMClient,
        LMMConfig,
        load_lmm_checkpoint,
        rows_missing_secondary_svg,
        run_retry_missing_secondary_svg_phase,
    )

    ctx = _ctx(args)
    t0 = time.time()
    ck_path = ctx["wdir"] / "lmm_upload_checkpoint.csv"
    if not ck_path.is_file():
        print(f"{ctx['wave_id']}: no {ck_path.name} — run `lmm` first", flush=True)
        return 2
    checkpoint = load_lmm_checkpoint(ck_path)
    from lmm_uploader import enrich_checkpoint_svg_from_working

    checkpoint = enrich_checkpoint_svg_from_working(checkpoint, ctx["wdir"])
    before = len(rows_missing_secondary_svg(checkpoint))
    print(f"{ctx['wave_id']}: {before} row(s) missing secondary SVG URL", flush=True)
    if ctx["dry_run"]:
        return _finish(ctx, "lmm-retry-secondary", status="dry_run", n_in=before, t0=t0)
    if before == 0:
        return _finish(ctx, "lmm-retry-secondary", status="ok", n_in=0, n_ok=0, t0=t0)
    os.environ["LMM_BFF_BASE"] = "https://api.allen-live.in"
    workers = int(args.lmm_workers) if int(getattr(args, "lmm_workers", 0) or 0) > 0 else 1
    os.environ["LMM_UPLOAD_WORKERS"] = str(workers)
    config = replace(LMMConfig.from_env(), upload_workers=workers, bulk_create_workers=1)
    client = LMMClient(config)
    checkpoint = run_retry_missing_secondary_svg_phase(client, checkpoint, ck_path)
    after = len(rows_missing_secondary_svg(checkpoint))
    data = load_working(ctx["wdir"])
    n_url = write_lmm_publish_outputs(ctx, data, checkpoint)
    print(f"LMM publish CSV has {n_url} solutions with PNG URLs; {after} still missing SVG")
    st = _honest_status(dry_run=False, submitted=False, n_ok=before - after, n_failed=after)
    return _finish(
        ctx,
        "lmm-retry-secondary",
        status=st,
        n_in=before,
        n_ok=before - after,
        n_failed=after,
        t0=t0,
    )


def cmd_salvage_judge(args) -> int:
    """Re-parse stored judge JSON (no Vertex). Recovers Pass/Fail that were marked ERROR."""
    ctx = _ctx(args)
    t0 = time.time()
    data = load_working(ctx["wdir"])
    data, summary = salvage_judge_dataframe(data)
    print("[salvage-judge]", summary, flush=True)
    save_working(data, ctx["wdir"], write_csv=args.write_csv)
    _refresh_failure_export(ctx, data)
    return _finish(
        ctx,
        "salvage-judge",
        status=_honest_status(
            dry_run=False,
            submitted=False,
            n_ok=int(summary["repaired"]),
            n_failed=int(summary["still_error"]),
        ),
        n_in=int(summary["inspected"]),
        n_ok=int(summary["repaired"]),
        n_failed=int(summary["still_error"]),
        extra=json.dumps(summary),
        t0=t0,
    )


HANDLERS = {
    "status": cmd_status,
    "estimate": cmd_estimate,
    "plan-ingest": cmd_plan_ingest,
    "verify-ingest": cmd_verify_ingest,
    "ingest": cmd_ingest,
    "images": cmd_images,
    "classifier": cmd_classifier,
    "pcm-svg": cmd_pcm_svg,
    "bio-image": cmd_bio_image,
    "materialize": cmd_materialize,
    "placement": cmd_placement,
    "judge": cmd_judge,
    "retry": cmd_retry,
    "finalize": cmd_finalize,
    "lmm": cmd_lmm,
    "lmm-smoke": cmd_lmm_smoke,
    "lmm-diagram2": cmd_lmm_diagram2,
    "lmm-report": cmd_lmm_report,
    "complete-eng-final": cmd_complete_eng_final,
    "eng-final-repair-parquet": cmd_eng_final_repair_parquet,
    "repair-diagram-delivery": cmd_repair_diagram_delivery,
    "eng-final-secondary-copy": cmd_eng_final_secondary_copy,
    "lmm-retry-failures": cmd_lmm_retry_failures,
    "lmm-retry-secondary": cmd_lmm_retry_secondary,
    "wave-sanity": cmd_wave_sanity,
    "wave-summary-report": cmd_wave_summary_report,
    "salvage-judge": cmd_salvage_judge,
}


# Exit 3 = some rows failed but parquet was written. Do not walk into PNG/placement/judge
# after a hole in images / classifier / SVG. Materialize is not in this set (throughput):
# Bio/placement/judge continue on ok rows; failed ids stay out of skip-if-ok until a
# non-white Playwright PNG exists (pcm_diagram_paths is only written on sanity pass).
STOP_RUN_ON_PARTIAL = {
    "images",
    "classifier",
    "pcm-svg",
    "placement",
}


def _stop_after_step(step: str, code: int, *, continue_on_partial: bool, continue_on_nonzero: bool) -> bool:
    if code == 0:
        return False
    if continue_on_nonzero:
        print(f"`{step}` exit {code}; overlap run continues (PCM must not wait on Bio).", flush=True)
        return False
    if code == 3 and (continue_on_partial or step not in STOP_RUN_ON_PARTIAL):
        print(f"`{step}` partial (code 3); continuing.", flush=True)
        return False
    return True


def _execute_run_action(args, action: RunAction) -> int:
    saved_no_poll = args.no_poll
    saved_force = args.force
    if action.no_poll is not None:
        args.no_poll = action.no_poll
    if action.force is not None:
        args.force = action.force
    elif action.step != "materialize":
        args.force = False
    tag = action.label or "run"
    print(f"\n======== {action.step} [{tag}] ========", flush=True)
    args.step = action.step
    write_heartbeat(step=action.step, phase=tag, extra=tag)
    try:
        return HANDLERS[action.step](args)
    finally:
        args.no_poll = saved_no_poll
        args.force = saved_force


def cmd_run(args) -> int:
    if args.step_from in BIO_CLI_ALIASES or args.step_to in BIO_CLI_ALIASES:
        return cmd_bio(args)
    product = resolve_product(getattr(args, "product", None))
    os.environ["SVG_PIPELINE_PRODUCT"] = product
    bio_only = is_biology_only_product(product)
    start = STEP_ORDER.index(resolve_pipeline_step(args.step_from))
    end = STEP_ORDER.index(resolve_pipeline_step(args.step_to))
    if end < start:
        raise SystemExit("--to must be at or after --from")
    wdir = wave_dir(PROD_ROOT, validate_wave_id(args.wave), product=product)
    os.environ["WAVE_HEARTBEAT"] = str(wdir / "heartbeat.json")
    serial_bio = bool(getattr(args, "serial_bio", False)) or bio_only
    overlap = (
        False
        if bio_only
        else should_overlap_pcm_bio(args.step_from, args.step_to, serial_bio=serial_bio)
    )
    if bio_only:
        print(
            "run: Biology-only product — pcm-svg skipped; PCM overlap disabled. "
            "After bio-image/materialize use: "
            "python wave_runner.py bio --wave WAVE --product trial_pre_medical_bio "
            "--from bio-placement --to bio-lmm",
            flush=True,
        )
    if overlap:
        try:
            write_overlap_state(wdir, pending_bio=True, bio_awaiting_placement=False)
        except Exception as exc:
            print(f"[run] overlap_state write failed: {exc}", flush=True)
        actions = build_overlap_run_actions(args.step_from, args.step_to, no_poll=bool(args.no_poll))
        print(
            "run overlap: Bio submit → PCM through LMM (never waits on Bio) → Bio collect at the end. "
            "Held Bio shards are sent in the background as soon as OpenAI has room. "
            "Bio is images only (no Bio placement/judge). "
            "Later: python wave_runner.py bio --wave WAVE --from bio-placement --to bio-judge, "
            "then --from bio-retry --to bio-finalize, then --from bio-lmm --to bio-lmm. "
            "Use --serial-bio for poll-Bio-first.",
            flush=True,
        )
        if args.no_poll:
            print(
                "run --no-poll: Bio submitted and PCM Vertex submitted only; "
                "no Bio catch-up, no finalize. Resume without --no-poll.",
                flush=True,
            )
    else:
        steps = STEP_ORDER[start : end + 1]
        if bio_only:
            steps = [s for s in steps if s != "pcm-svg"]
        actions = [RunAction(step) for step in steps]
    if args.force:
        print(
            "run --force rematerializes PCM PNGs only. Vertex/OpenAI keep skip-if-ok. "
            "Use `python wave_runner.py <step> --force` to resubmit a billed stage.",
            flush=True,
        )

    code = 0
    pcm_stop_code = 0
    sender = None

    def _stop_sender() -> None:
        nonlocal sender
        if sender is not None:
            sender.stop()
            sender = None

    def _run_bio_collect(action: RunAction) -> int:
        _stop_sender()
        bio_code = _execute_run_action(args, action)
        print(f"======== {action.step} [{action.label}] exit code {bio_code} ========", flush=True)
        write_overlap_state(wdir, pending_bio=False, bio_awaiting_placement=True)
        return bio_code

    try:
        for i, action in enumerate(actions):
            if action.label == "bio_catchup":
                code = _run_bio_collect(action)
                continue
            if action.step == "finalize" and i > 0 and actions[i - 1].step == "retry":
                print("finalize already ran at the end of retry", flush=True)
                continue
            code = _execute_run_action(args, action)
            print(f"======== {action.step} [{action.label or 'run'}] exit code {code} ========", flush=True)
            if overlap and action.label == "bio_submit":
                write_overlap_state(wdir, pending_bio=True, bio_awaiting_placement=False)
                if not args.no_poll:
                    sender = _start_bio_background(args, wdir)
            if _stop_after_step(
                action.step,
                code,
                continue_on_partial=action.continue_on_partial,
                continue_on_nonzero=action.continue_on_nonzero,
            ):
                print(
                    f"run stopped at `{action.step}` (code {code}). "
                    f"Fix or resume with --from {action.step}. Downstream PCM steps were not started.",
                    flush=True,
                )
                collect = next((a for a in actions[i + 1 :] if a.label == "bio_catchup"), None)
                if overlap and collect is not None:
                    print("PCM stopped, Bio does not wait on PCM: collecting Bio images now.", flush=True)
                    write_heartbeat(step="bio-image", phase="continuing", extra="bio_catchup")
                    _run_bio_collect(collect)
                return code
            if i + 1 < len(actions):
                nxt = actions[i + 1]
                print(f"continuing to `{nxt.step}` [{nxt.label or 'run'}] …", flush=True)
                write_heartbeat(step=nxt.step, phase="continuing", extra=nxt.label)
            if action.label == "pcm_tail":
                pcm_stop_code = code
    finally:
        _stop_sender()
    if overlap and actions and actions[-1].label == "bio_catchup":
        pcm_done = "PCM through LMM" if any(a.step == "lmm" for a in actions) else "PCM through the requested steps"
        print(
            f"run overlap done (Bio collect code {code}, PCM tail code {pcm_stop_code}). {pcm_done}. "
            f"Bio is images only. "
            f"Next Bio: python wave_runner.py bio --wave {args.wave} --from bio-placement --to bio-judge "
            f"&& python wave_runner.py bio --wave {args.wave} --from bio-retry --to bio-finalize "
            f"&& python wave_runner.py bio --wave {args.wave} --from bio-lmm --to bio-lmm",
            flush=True,
        )
    else:
        print(f"run finished through `{args.step_to}` (last code {code})", flush=True)
    try:
        print(
            f"Token/latency log: {wdir / 'wave_usage.csv'}. "
            f"Scale to 6 lakh: python wave_runner.py estimate --wave {args.wave} --target-n 600000",
            flush=True,
        )
    except Exception:
        pass
    return pcm_stop_code or code


def _start_bio_background(args, wdir: Path):
    """Background sender for held Bio shards + Failed 0/0 re-queue while PCM runs."""
    if args.dry_run:
        return None
    try:
        from bio_background import BioBackgroundSender, bio_background_enabled
        from openai_image_batch import openai_client

        if not bio_background_enabled():
            return None
        stage_dir = wdir / "batch_jobs" / "bio_image"
        # Start even with an empty held list: create→Failed 0/0 shards are re-queued during PCM.
        sender = BioBackgroundSender(
            stage_dir=stage_dir,
            wave_id=wdir.name,
            client=openai_client(),
            interval_s=max(30.0, float(args.poll_interval or 30)),
            max_inflight=1 if _openai_submit_serial() else _openai_max_inflight_batches(),
        )
        sender.start()
        return sender
    except Exception as exc:
        print(f"[bio background] not started: {exc}. Bio collect at the end still sends them.", flush=True)
        return None


def cmd_bio(args) -> int:
    """Second pass: Biology place → judge → retry → finalize → LMM. Command name is `bio`."""
    step_from = args.step_from
    step_to = args.step_to
    if step_from == "ingest":
        step_from = "bio-placement"
    try:
        actions = build_bio_run_actions(step_from, step_to)
    except ValueError as exc:
        raise SystemExit(str(exc)) from exc
    product = resolve_product(getattr(args, "product", None))
    os.environ["SVG_PIPELINE_PRODUCT"] = product
    wdir = wave_dir(PROD_ROOT, validate_wave_id(args.wave), product=product)
    os.environ["WAVE_HEARTBEAT"] = str(wdir / "heartbeat.json")
    os.environ["WAVE_TRACK"] = "bio"
    data = load_working(wdir)
    _biology_only_working_guard(data, product, "bio")
    try:
        write_overlap_state(wdir, pending_bio=False, bio_awaiting_placement=False)
    except Exception as exc:
        print(f"[bio] overlap_state write failed: {exc}", flush=True)
    print(
        f"BIO TRACK: {actions[0].step} → {actions[-1].step}. "
        "PCM rows stay skip-if-ok. Not an overlap `run`.",
        flush=True,
    )
    code = 0
    for i, action in enumerate(actions):
        if action.step == "finalize" and i > 0 and actions[i - 1].step == "retry":
            print("finalize already ran at the end of retry", flush=True)
            continue
        code = _execute_run_action(args, action)
        print(f"======== {action.step} [bio_track] exit code {code} ========", flush=True)
        if _stop_after_step(
            action.step,
            code,
            continue_on_partial=action.continue_on_partial,
            continue_on_nonzero=action.continue_on_nonzero,
        ):
            print(
                f"bio stopped at `{action.step}` (code {code}). "
                f"Resume with: python wave_runner.py bio --wave {args.wave} --from bio-{action.step}",
                flush=True,
            )
            return code
        if i + 1 < len(actions):
            nxt = actions[i + 1]
            print(f"continuing to `{nxt.step}` [bio_track] …", flush=True)
            write_heartbeat(step=nxt.step, phase="bio_track", extra="bio_track")
    print(f"BIO TRACK finished through `{actions[-1].step}` (last code {code})", flush=True)
    return code


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="SVG diagram production wave runner. See WAVE_RUNNER_SPEC.md")
    p.add_argument(
        "step",
        choices=[
            "status",
            "run",
            "bio",
            "estimate",
            "plan-ingest",
            "verify-ingest",
            "lmm-report",
            "complete-eng-final",
            "lmm-diagram2",
            "eng-final-repair-parquet",
            "repair-diagram-delivery",
            "eng-final-secondary-copy",
            "lmm-smoke",
            "lmm-retry-failures",
            "lmm-retry-secondary",
            "wave-sanity",
            "wave-summary-report",
            "salvage-judge",
        ]
        + STEP_ORDER,
    )
    p.add_argument("--wave", required=True)
    p.add_argument(
        "--product",
        choices=sorted(CAMPAIGN_DIRS.keys()),
        default=os.environ.get("SVG_PIPELINE_PRODUCT", "jee_mains"),
        help="Campaign data root: waves_<product> (jee_mains, pre_medical, pncf)",
    )
    p.add_argument("--run-id", default="")
    p.add_argument("--dry-run", action="store_true")
    p.add_argument("--no-poll", action="store_true")
    p.add_argument("--merge-only", action="store_true")
    p.add_argument(
        "--skip-openai-harvest",
        action="store_true",
        help="bio-image: do not walk registered OpenAI jobs; submit rows still missing gpt_image_gcs_uri only.",
    )
    p.add_argument("--poll-interval", type=float, default=30)
    p.add_argument("--force", action="store_true", help="Ignore skip-if-ok")
    p.add_argument(
        "--only-ids",
        default="",
        help="Comma-separated batch_line_id values (question_id__version_id). "
        "Limits bio-image/images/classifier/pcm-svg/materialize/placement/judge/retry to those rows only.",
    )
    p.add_argument(
        "--only-ids-file",
        type=Path,
        default=None,
        help="Newline-separated batch_line_id list (e.g. missed_secondaries_batch_ids.txt).",
    )
    p.add_argument(
        "--append",
        dest="append_ingest",
        action="store_true",
        help="ingest: merge new rows into existing working.parquet (dedupe on question_id+version_id).",
    )
    p.add_argument(
        "--cohort-parquet",
        type=Path,
        default=None,
        help="ingest (ClickHouse): only keep rows whose (question_id, version_id) appear in this parquet.",
    )
    p.add_argument(
        "--cohort-max-rows",
        type=int,
        default=None,
        help="ingest: cap rows kept from cohort (pilot); default is full cohort size.",
    )
    p.add_argument("--no-cleanup-local", dest="cleanup_local", action="store_false")
    p.set_defaults(cleanup_local=True)
    p.add_argument("--write-csv", action="store_true")
    p.add_argument("--max-vertex-lines", type=int, default=180_000, help="Vertex pack cap (hard max 200000)")
    p.add_argument("--max-vertex-mb", type=float, default=900, help="Vertex pack cap MB (hard max 1024)")
    p.add_argument("--max-openai-lines", type=int, default=50_000, help="OpenAI pack cap (hard max 50000)")
    p.add_argument("--max-openai-mb", type=float, default=180, help="OpenAI pack cap MB (hard max 200)")
    p.add_argument("--source", choices=["clickhouse", "csv"], default="clickhouse")
    p.add_argument("--csv", type=Path)
    p.add_argument(
        "--limit",
        type=int,
        help="ingest: stop after N rows kept in working.parquet (after subject, secondary mapping, and other ingest gates)",
    )
    p.add_argument("--all", action="store_true")
    p.add_argument(
        "--after-id",
        default="",
        help="Resume after this identity: question_id__version_id",
    )
    p.add_argument(
        "--from-plan",
        action="store_true",
        help="ingest: use slice from waves_<product>/ingest_plan.json (parallel multi-wave safe)",
    )
    p.add_argument(
        "--materialize",
        action="store_true",
        help="plan-ingest: same walk also writes each wave working.parquet (skips separate ingest)",
    )
    p.add_argument(
        "--waves",
        default="",
        help="plan-ingest / verify-ingest: comma-separated wave ids (e.g. w001,w002,...,w006)",
    )
    p.add_argument("--stream", default="")
    p.add_argument("--bio-n", type=int, default=None, help="ingest: take this many Biology rows")
    p.add_argument("--pcm-n", type=int, default=None, help="ingest: take this many Physics/Chemistry/Maths rows")
    p.add_argument(
        "--pull",
        type=int,
        default=None,
        help="ingest/plan-ingest: CH rows per page (default INGEST_CH_PULL_CHUNK=30000; lower if CH memory limit)",
    )
    p.add_argument("--require-vtag", action="store_true")
    from_to = list(STEP_ORDER) + list(BIO_CLI_ALIASES)
    p.add_argument("--from", dest="step_from", default="ingest", choices=from_to)
    p.add_argument("--to", dest="step_to", default="lmm", choices=from_to)
    p.add_argument(
        "--serial-bio",
        action="store_true",
        help="Old run order: poll Bio to the end before materialize. Default overlaps PCM past Bio.",
    )
    p.add_argument("--lmm-workers", type=int, default=0)
    p.add_argument(
        "--lmm-retry-max-rounds",
        type=int,
        default=0,
        help="lmm-retry-failures: max retry rounds per wave (default 40)",
    )
    p.add_argument(
        "--sanity-fail-on-warn",
        action="store_true",
        help="wave-sanity: exit non-zero on warnings (e.g. bare_lmm_url_not_markdown)",
    )
    p.add_argument(
        "--http-head-sample",
        type=int,
        default=0,
        help="wave-sanity: HTTP HEAD this many random LMM URLs per wave (0=skip)",
    )
    p.add_argument(
        "--census",
        type=Path,
        default=None,
        help="complete-eng-final: ingest census (default: <wave>/output_final.csv)",
    )
    p.add_argument(
        "--eng-final",
        type=Path,
        default=None,
        help="complete-eng-final: shipped Eng_final parquet (default: all Eng_final_image_*.parquet shards)",
    )
    p.add_argument(
        "--complete-wave-only-census",
        action="store_true",
        help="complete-eng-final / lmm-report: census=output_final only (not product full-cohort CSV)",
    )
    p.add_argument(
        "--campaign",
        action="store_true",
        help="wave-summary-report: also write waves/all_waves_report_1_15.csv",
    )
    p.add_argument(
        "--lmm-staging",
        action="store_true",
        help="Disabled. LMM always uses production https://api.allen-live.in",
    )
    p.add_argument("--pilot", type=int, default=0)
    p.add_argument(
        "--also-waves",
        default="",
        help="Comma-separated extra wave ids for estimate (e.g. w002,w003)",
    )
    p.add_argument(
        "--target-n",
        type=int,
        default=600_000,
        help="estimate: scale trial mix/tokens/wall to this many questions (default 600000)",
    )
    return p


def main() -> int:
    _load_env()
    _install_step_guards()
    args = build_parser().parse_args()
    if args.step == "run":
        return cmd_run(args)
    if args.step == "bio":
        return cmd_bio(args)
    return HANDLERS[args.step](args)


if __name__ == "__main__":
    sys.exit(main())
