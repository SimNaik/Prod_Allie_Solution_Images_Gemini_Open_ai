"""Ingest for fixed cohorts: fetch ClickHouse rows by (question_id, version_id), then normal ingest gates.

Does not scan the stream by cursor. Use for RAG 2Lakh / gap parquets. Existing ``wave_runner ingest``
(ClickHouse cursor + optional --cohort-parquet filter) is unchanged for JEE/NEET/PNCF/QA waves.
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

import argparse
import os
import time
from argparse import Namespace
from pathlib import Path

import pandas as pd

from bot_agent_clickhouse import load_servable_for_identity_pairs
from duplicate_mapping import ensure_mapping_loaded, mapping_identity_key
from gds_schema import (
    batch_line_id,
    ensure_gds_id_column,
    map_gds_dataframe,
    normalize_field,
    split_duplicate_questions,
)
from wave_io import load_working, save_working, utc_iso, working_path

PROD_ROOT = _repo_root.REPO_ROOT

DEFAULT_FETCH_BATCH = int(os.getenv("COHORT_INGEST_FETCH_BATCH", "80"))


def default_cohort_ingest_product(cohort_path: Path) -> str:
    from wave_campaign import infer_product_from_cohort_path

    inferred = infer_product_from_cohort_path(cohort_path)
    if inferred:
        return inferred
    return (os.environ.get("SVG_PIPELINE_PRODUCT") or "rag_2lakh_jee").strip()


def load_cohort_pairs(path: Path, *, limit: int | None = None) -> list[tuple[str, str]]:
    df = pd.read_parquet(path)
    if "question_id" not in df.columns or "version_id" not in df.columns:
        raise SystemExit(f"cohort parquet needs question_id, version_id: {path}")
    pairs: list[tuple[str, str]] = []
    for _, row in df.iterrows():
        q = normalize_field(row.get("question_id"))
        v = normalize_field(row.get("version_id"))
        if q and v:
            pairs.append((q, v))
    if limit is not None:
        pairs = pairs[: int(limit)]
    if not pairs:
        raise SystemExit(f"no identities in {path}")
    return pairs


def cohort_mapping_keys(pairs: list[tuple[str, str]]) -> frozenset[str]:
    return frozenset(mapping_identity_key(q, v) for q, v in pairs)


def fetch_cohort_from_clickhouse(
    pairs: list[tuple[str, str]],
    *,
    stream: str,
    batch_size: int = DEFAULT_FETCH_BATCH,
) -> pd.DataFrame:
    parts: list[pd.DataFrame] = []
    n_batches = (len(pairs) + batch_size - 1) // batch_size
    for i in range(0, len(pairs), batch_size):
        batch = pairs[i : i + batch_size]
        raw = load_servable_for_identity_pairs(batch, stream=stream)
        if not raw.empty:
            parts.append(raw)
        bn = i // batch_size + 1
        if bn == 1 or bn % 50 == 0 or bn == n_batches:
            got = sum(len(p) for p in parts)
            print(
                f"cohort-ingest: CH fetch batch {bn}/{n_batches} "
                f"({min(i + batch_size, len(pairs)):,}/{len(pairs):,} ids, {got:,} rows so far)",
                flush=True,
            )
    if not parts:
        return pd.DataFrame()
    return pd.concat(parts, ignore_index=True)


def run_cohort_ingest(args: Namespace) -> int:
    from identity_exports import write_filter_rejected_identities
    from wave_io import append_dead_letter
    from wave_runner import PROD_ROOT as WR_ROOT, _ctx, _drop_blobs, _finish, _ingest_scan_frame

    assert WR_ROOT == PROD_ROOT

    cohort_path = Path(args.cohort_parquet)
    if not cohort_path.is_file():
        raise SystemExit(f"cohort-ingest: not found: {cohort_path}")

    pairs = load_cohort_pairs(cohort_path, limit=args.limit)
    stream = (args.stream or "").strip()
    if not stream:
        raise SystemExit("cohort-ingest: --stream is required (e.g. STREAM_JEE_MAINS)")

    args.step = "cohort-ingest"
    ctx = _ctx(args)
    t0 = time.time()
    dest = working_path(ctx["wdir"])
    append_ingest = bool(getattr(args, "append_ingest", False))
    if dest.is_file() and not args.force and not append_ingest:
        df = load_working(ctx["wdir"])
        print(f"skip-ok: {dest} already has {len(df)} rows (use --force or --append)")
        return _finish(
            ctx, "cohort-ingest", status="skipped_all_ok", n_in=len(df), n_skipped=len(df), t0=t0
        )

    mapping_path = ensure_mapping_loaded()
    print(f"cohort-ingest: duplicate mapping from {mapping_path}")
    print(f"cohort-ingest: fetching {len(pairs):,} identities from ClickHouse (batch={args.batch_size})")

    raw = fetch_cohort_from_clickhouse(
        pairs, stream=stream, batch_size=int(args.batch_size)
    )
    n_fetched = len(raw)
    if raw.empty:
        raise SystemExit("cohort-ingest: ClickHouse returned no rows for this cohort (stream / VPN?)")

    raw = map_gds_dataframe(raw)
    raw = _drop_blobs(raw)
    raw, dups = split_duplicate_questions(raw)
    dup_path = ctx["wdir"] / "duplicates.csv"
    if not dups.empty:
        dups.insert(1, "wave_id", ctx["wave_id"])
        dups.insert(2, "dropped_at", utc_iso())
        dups.to_csv(dup_path, index=False)
        print(f"cohort-ingest: dropped {len(dups)} duplicate question_id+version_id row(s)")

    pair_keys = cohort_mapping_keys(pairs)
    source_keys: set[str] = set(pair_keys)

    dead: list[dict] = []
    secondary_skipped: list[dict] = []
    ingest_rejections: list[dict] = []
    product = ctx.get("product") or getattr(args, "product", None) or ""
    allow_cohort_secondaries = product in ("trial_pre_medical_bio", "pncf_bio")
    keep_idx, _, _ = _ingest_scan_frame(
        raw,
        wave_id=ctx["wave_id"],
        dead=dead,
        secondary_skipped=secondary_skipped,
        rejections=ingest_rejections,
        keep_target=None,
        already_kept=0,
        source_identity_keys_acc=source_keys if not allow_cohort_secondaries else None,
        allow_secondary_mapping_rows=allow_cohort_secondaries,
    )
    data = raw.loc[keep_idx].reset_index(drop=True) if keep_idx else pd.DataFrame()
    n_kept_after_gates = len(data)

    from subject_map import assert_biology_only_working

    assert_biology_only_working(
        data,
        ctx.get("product") or getattr(args, "product", None),
        context="cohort-ingest",
    )

    if not data.empty:
        data["batch_line_id"] = [batch_line_id(row, i) for i, row in data.iterrows()]
        data = ensure_gds_id_column(data)

    if append_ingest and dest.is_file():
        prior = load_working(ctx["wdir"])
        n_prior = len(prior)
        if not data.empty:
            combined = pd.concat([prior, data], ignore_index=True)
            combined = combined.drop_duplicates(subset=["question_id", "version_id"], keep="last")
            data = combined.reset_index(drop=True)
        else:
            data = prior
        print(f"cohort-ingest: append → {len(data):,} rows in working.parquet", flush=True)

    sec_path = ctx["wdir"] / "secondary_mapping_skipped.csv"
    reject_path = ctx["wdir"] / "ingest_rejections.csv"
    if secondary_skipped:
        pd.DataFrame(secondary_skipped).to_csv(sec_path, index=False)
        print(f"cohort-ingest: {len(secondary_skipped)} secondary mapping skip(s) → {sec_path}")
    elif sec_path.is_file():
        sec_path.unlink()
    if ingest_rejections:
        pd.DataFrame(ingest_rejections).to_csv(reject_path, index=False)
    elif reject_path.is_file():
        reject_path.unlink()

    write_filter_rejected_identities(ctx["wdir"], ingest_rejections)
    append_dead_letter(ctx["wdir"], dead)
    save_working(data, ctx["wdir"], write_csv=args.write_csv)

    missing = len(pairs) - n_kept_after_gates
    if missing > 0:
        print(
            f"warning: cohort had {len(pairs):,} ids but kept {n_kept_after_gates:,} after gates "
            f"({missing:,} missing — not servable, rejected at gates, or CH miss)",
            flush=True,
        )
    print(
        f"cohort-ingest: kept {len(data):,} / {len(pairs):,} cohort ids "
        f"(CH rows fetched: {n_fetched:,}, dead-letter: {len(dead)})",
        flush=True,
    )
    return _finish(
        ctx,
        "cohort-ingest",
        status="ok",
        n_in=n_fetched,
        n_ok=len(data),
        n_failed=len(dead),
        n_skipped=len(dups) + len(secondary_skipped),
        extra=f"cohort={cohort_path.name}; stream={stream}",
        t0=t0,
        fail_exits=len(data) == 0,
    )


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        description="Fetch servable rows by cohort ids (no CH stream scan), write working.parquet.",
    )
    p.add_argument("--wave", required=True)
    p.add_argument(
        "--product",
        default=None,
        help="Campaign product (default: trial_pre_medical_bio if cohort path says so, else env or rag_2lakh_jee)",
    )
    p.add_argument("--cohort-parquet", type=Path, required=True)
    p.add_argument("--stream", required=True, help="e.g. STREAM_JEE_MAINS")
    p.add_argument("--force", action="store_true")
    p.add_argument("--append", dest="append_ingest", action="store_true")
    p.add_argument("--limit", type=int, help="Only first N cohort ids (pilot)")
    p.add_argument("--batch-size", type=int, default=DEFAULT_FETCH_BATCH)
    p.add_argument("--write-csv", action="store_true")
    p.add_argument("--dry-run", action="store_true")
    p.add_argument("--run-id", default="")
    p.add_argument("--max-vertex-lines", type=int, default=180_000)
    p.add_argument("--max-vertex-mb", type=float, default=900)
    p.add_argument("--max-openai-lines", type=int, default=50_000)
    p.add_argument("--max-openai-mb", type=float, default=180)
    # wave_runner._ctx expects these (same defaults as wave_runner.py main parser).
    p.add_argument("--no-poll", action="store_true")
    p.add_argument("--merge-only", action="store_true")
    p.add_argument("--no-cleanup-local", dest="cleanup_local", action="store_false")
    p.add_argument("--poll-interval", type=float, default=30)
    p.set_defaults(cleanup_local=True)
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    if not (args.product or "").strip():
        args.product = default_cohort_ingest_product(Path(args.cohort_parquet))
    if args.dry_run:
        pairs = load_cohort_pairs(Path(args.cohort_parquet), limit=args.limit)
        print(f"dry-run: would fetch {len(pairs):,} ids, stream={args.stream}")
        return 0
    return run_cohort_ingest(args)


if __name__ == "__main__":
    raise SystemExit(main())
