"""Copy canonical primary Eng_final delivery onto secondary duplicate-mapping identities.

Secondaries are skipped at ingest; after LMM they still need delivery rows with the
primary's ``llm_solution_text_with_images`` and ``inline_image_content_ids`` while
keeping the secondary ``question_id`` / ``version_id``.

After Eng_final copy (non-dry-run), eligible secondaries are also appended to this
wave's ``working.parquet`` by cloning the primary's shipped pipeline fields. If the
primary did not pass final verification / LMM export eligibility, the secondary is
omitted from both Eng_final and working (same ship/no-ship rule).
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

import hashlib
import json
import shutil
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable, Literal

import pandas as pd

from duplicate_mapping import MAPPING_ID_SEP
from gds_schema import batch_line_id, normalize_field, question_id_of, version_id_of
from wave_campaign import waves_root_dir
from wave_delivery_export import DELIVERY_COLUMNS

ENG_FINAL_GLOB = "Eng_final_image_*.csv"
REPORT_NAME = "secondary_duplicate_copy_report.json"
AUDIT_NAME = "secondary_duplicate_copy_audit.jsonl"


def split_mapping_key(key: str) -> tuple[str, str]:
    text = normalize_field(key)
    if MAPPING_ID_SEP not in text:
        raise ValueError(f"invalid mapping key (expected q::v): {key!r}")
    q, v = text.split(MAPPING_ID_SEP, 1)
    return q.strip(), v.strip()


def solution_fingerprint(text: str) -> str:
    raw = (text or "").encode("utf-8")
    return hashlib.sha256(raw).hexdigest()[:16]


@dataclass
class PrimaryDeliveryRow:
    question_id: str
    version_id: str
    stream: str
    llm_solution_text_with_images: str
    inline_image_content_ids: str
    source_wave: str
    source_file: str


@dataclass
class CopyStats:
    wave_id: str
    dry_run: bool
    secondaries_in_wave: int = 0
    inserted: int = 0
    replaced: int = 0
    already_ok: int = 0
    primary_missing: int = 0
    files_touched: list[str] = field(default_factory=list)
    errors: list[str] = field(default_factory=list)


@dataclass
class WorkingSyncStats:
    wave_id: str
    dry_run: bool
    secondaries_considered: int = 0
    working_inserted: int = 0
    working_replaced: int = 0
    working_already_ok: int = 0
    primary_not_shippable: int = 0
    errors: list[str] = field(default_factory=list)


def count_materialize_failures(wdir: Path) -> int:
    """Number of identities parked under ``materialize_fail/`` (one subdir each)."""
    root = Path(wdir) / "materialize_fail"
    if not root.is_dir():
        return 0
    return sum(1 for p in root.iterdir() if p.is_dir())


def reconcile_materialize_fail_folders(wdir: Path) -> tuple[int, int, int]:
    """``(folder_count, stale_recovered_with_png, still_stuck_no_png)``.

    Folders are written on failed renders and are not removed on later success, so
    ``stale_recovered`` is usually most of ``folder_count``. Trust ``non_working_failure.parquet``
    for live blockers.
    """
    wdir = Path(wdir)
    folder_count = count_materialize_failures(wdir)
    if folder_count == 0:
        return 0, 0, 0
    wp = wdir / "working.parquet"
    if not wp.is_file():
        return folder_count, 0, folder_count

    from solution_png_export import load_pcm_diagram_png_paths

    mf_ids = {p.name for p in (wdir / "materialize_fail").iterdir() if p.is_dir()}
    df = pd.read_parquet(wp, columns=["question_id", "version_id", "pcm_diagram_paths"])
    df["_ident"] = (
        df["question_id"].map(normalize_field) + "__" + df["version_id"].map(normalize_field)
    )
    sub = df[df["_ident"].isin(mf_ids)]
    has_png = sub["pcm_diagram_paths"].map(lambda x: bool(load_pcm_diagram_png_paths(x)))
    stale = int(has_png.sum())
    stuck = int((~has_png).sum())
    # Folders for idents no longer in working (ingest slice moved on) count as stale artifacts.
    not_in_working = folder_count - len(sub)
    stale += not_in_working
    return folder_count, stale, stuck


def count_materialize_failures_campaign(waves_root: Path) -> dict[str, int]:
    out: dict[str, int] = {}
    waves_dir = waves_root_dir(waves_root)
    if not waves_dir.is_dir():
        return out
    for wdir in sorted(waves_dir.iterdir()):
        if wdir.is_dir() and wdir.name.startswith("w"):
            n = count_materialize_failures(wdir)
            if n:
                out[wdir.name] = n
    return out


def _read_stream_from_eng_csv(path: Path) -> str:
    try:
        head = pd.read_csv(path, usecols=["stream"], nrows=500, low_memory=False)
        if head.empty:
            return ""
        return normalize_field(head["stream"].iloc[0])
    except Exception:
        return ""


def latest_eng_final_csvs_by_stream(wdir: Path) -> dict[str, Path]:
    """Newest Eng_final export path per ``stream`` column value."""
    wdir = Path(wdir)
    files = sorted(wdir.glob(ENG_FINAL_GLOB), key=lambda p: p.stat().st_mtime, reverse=True)
    by_stream: dict[str, Path] = {}
    for path in files:
        stream = _read_stream_from_eng_csv(path)
        if not stream or stream in by_stream:
            continue
        by_stream[stream] = path
    return by_stream


def load_secondary_skipped(wdir: Path) -> pd.DataFrame:
    path = Path(wdir) / "secondary_mapping_skipped.csv"
    if not path.is_file():
        return pd.DataFrame()
    return pd.read_csv(path, low_memory=False)


def _row_to_primary_delivery(row, *, source_wave: str, source_file: Path) -> PrimaryDeliveryRow:
    return PrimaryDeliveryRow(
        question_id=normalize_field(row.get("question_id")),
        version_id=normalize_field(row.get("version_id")),
        stream=normalize_field(row.get("stream")),
        llm_solution_text_with_images=normalize_field(row.get("llm_solution_text_with_images")),
        inline_image_content_ids=normalize_field(row.get("inline_image_content_ids")),
        source_wave=source_wave,
        source_file=str(source_file),
    )


def build_primary_index_for_keys(
    waves_root: Path,
    primary_keys: Iterable[str],
) -> dict[str, PrimaryDeliveryRow]:
    """Resolve only the requested ``question_id::version_id`` primaries (newest Eng_final wins)."""
    needed = {normalize_field(k) for k in primary_keys if normalize_field(k)}
    found: dict[str, PrimaryDeliveryRow] = {}
    if not needed:
        return found

    waves_dir = waves_root_dir(waves_root)
    if not waves_dir.is_dir():
        return found

    for wdir in sorted(waves_dir.iterdir()):
        if not wdir.is_dir() or not wdir.name.startswith("w"):
            continue
        for csv_path in latest_eng_final_csvs_by_stream(wdir).values():
            try:
                reader = pd.read_csv(
                    csv_path,
                    usecols=list(DELIVERY_COLUMNS),
                    chunksize=10_000,
                    low_memory=False,
                )
            except Exception:
                continue
            mtime = csv_path.stat().st_mtime
            for chunk in reader:
                for _, row in chunk.iterrows():
                    q = normalize_field(row.get("question_id"))
                    v = normalize_field(row.get("version_id"))
                    ident = f"{q}{MAPPING_ID_SEP}{v}"
                    if ident not in needed:
                        continue
                    prev = found.get(ident)
                    if prev is not None and mtime <= Path(prev.source_file).stat().st_mtime:
                        continue
                    found[ident] = _row_to_primary_delivery(
                        row, source_wave=wdir.name, source_file=csv_path
                    )
                if len(found) >= len(needed):
                    return found
    return found


def build_campaign_primary_delivery_index(
    waves_root: Path,
    *,
    wave_filter: set[str] | None = None,
) -> dict[str, PrimaryDeliveryRow]:
    """All primary keys referenced by ``secondary_mapping_skipped.csv`` across waves (for audits)."""
    waves_dir = waves_root_dir(waves_root)
    keys: set[str] = set()
    if not waves_dir.is_dir():
        return {}
    for wdir in waves_dir.iterdir():
        if not wdir.is_dir() or not wdir.name.startswith("w"):
            continue
        if wave_filter is not None and wdir.name not in wave_filter:
            continue
        skipped = load_secondary_skipped(wdir)
        if skipped.empty or "primary_key" not in skipped.columns:
            continue
        for pk in skipped["primary_key"].map(normalize_field):
            if pk:
                keys.add(pk)
    return build_primary_index_for_keys(waves_root, keys)


def lookup_primary_delivery(
    primary_key: str,
    index: dict[str, PrimaryDeliveryRow],
) -> PrimaryDeliveryRow | None:
    return index.get(normalize_field(primary_key))


def _eng_identity_index(df: pd.DataFrame) -> dict[tuple[str, str], int]:
    idx: dict[tuple[str, str], int] = {}
    for i, row in df.iterrows():
        q = normalize_field(row.get("question_id"))
        v = normalize_field(row.get("version_id"))
        if q and v:
            idx[(q, v)] = int(i)
    return idx


Action = Literal["insert", "replace", "skip_ok", "primary_missing"]


@dataclass
class PlannedChange:
    action: Action
    secondary_key: str
    primary_key: str
    stream: str
    target_file: str
    old_solution_fp: str = ""
    new_solution_fp: str = ""


def plan_secondary_copies_for_wave(
    wdir: Path,
    waves_root: Path,
    *,
    primary_index: dict[str, PrimaryDeliveryRow] | None = None,
) -> tuple[list[PlannedChange], CopyStats, dict[str, pd.DataFrame]]:
    """Plan changes per Eng_final file (does not write)."""
    wdir = Path(wdir)
    wave_id = wdir.name
    skipped = load_secondary_skipped(wdir)
    stats = CopyStats(wave_id=wave_id, dry_run=True, secondaries_in_wave=len(skipped))
    if skipped.empty:
        return [], stats, {}

    if primary_index is None:
        keys = skipped["primary_key"].map(normalize_field).tolist() if "primary_key" in skipped.columns else []
        primary_index = build_primary_index_for_keys(waves_root, keys)
    index = primary_index
    by_stream = latest_eng_final_csvs_by_stream(wdir)
    if not by_stream:
        stats.errors.append("no Eng_final_image_*.csv in wave folder")
        return [], stats, {}

    frames: dict[str, pd.DataFrame] = {}
    for stream, path in by_stream.items():
        frames[stream] = pd.read_csv(path, low_memory=False)

    plans: list[PlannedChange] = []

    for _, sec in skipped.iterrows():
        sec_q = normalize_field(sec.get("question_id"))
        sec_v = normalize_field(sec.get("version_id"))
        primary_key = normalize_field(sec.get("primary_key"))
        sec_identity = normalize_field(sec.get("identity_key")) or f"{sec_q}{MAPPING_ID_SEP}{sec_v}"
        if not sec_q or not sec_v or not primary_key:
            stats.errors.append(f"bad secondary_mapping_skipped row: {sec.to_dict()}")
            continue

        primary = lookup_primary_delivery(primary_key, index)
        if primary is None:
            stats.primary_missing += 1
            plans.append(
                PlannedChange(
                    action="primary_missing",
                    secondary_key=sec_identity,
                    primary_key=primary_key,
                    stream="",
                    target_file="",
                )
            )
            continue

        stream = primary.stream
        target_path = by_stream.get(stream)
        if target_path is None:
            stats.errors.append(f"no Eng_final file for stream {stream} in {wave_id}")
            continue
        target_file = str(target_path)
        df = frames[stream]
        pos = _eng_identity_index(df)
        new_sol = primary.llm_solution_text_with_images
        new_inline = primary.inline_image_content_ids
        new_fp = solution_fingerprint(new_sol)

        sec_pos = pos.get((sec_q, sec_v))
        if sec_pos is None:
            plans.append(
                PlannedChange(
                    action="insert",
                    secondary_key=sec_identity,
                    primary_key=primary_key,
                    stream=stream,
                    target_file=target_file,
                    new_solution_fp=new_fp,
                )
            )
            continue

        old_sol = normalize_field(df.at[sec_pos, "llm_solution_text_with_images"])
        old_fp = solution_fingerprint(old_sol)
        if old_fp == new_fp and normalize_field(df.at[sec_pos, "inline_image_content_ids"]) == new_inline:
            plans.append(
                PlannedChange(
                    action="skip_ok",
                    secondary_key=sec_identity,
                    primary_key=primary_key,
                    stream=stream,
                    target_file=target_file,
                    old_solution_fp=old_fp,
                    new_solution_fp=new_fp,
                )
            )
            continue

        plans.append(
            PlannedChange(
                action="replace",
                secondary_key=sec_identity,
                primary_key=primary_key,
                stream=stream,
                target_file=target_file,
                old_solution_fp=old_fp,
                new_solution_fp=new_fp,
            )
        )

    return plans, stats, frames


def apply_secondary_copies_to_frames(
    plans: list[PlannedChange],
    frames: dict[str, pd.DataFrame],
    index: dict[str, PrimaryDeliveryRow],
    *,
    dry_run: bool,
) -> tuple[dict[str, pd.DataFrame], CopyStats]:
    """Apply insert/replace using campaign primary index (not local primary rows)."""
    wave_id = ""
    stats = CopyStats(wave_id=wave_id, dry_run=dry_run)
    out_frames = {k: v.copy() for k, v in frames.items()}

    for plan in plans:
        if plan.action == "primary_missing":
            stats.primary_missing += 1
            continue
        if plan.action == "skip_ok":
            stats.already_ok += 1
            continue

        primary = lookup_primary_delivery(plan.primary_key, index)
        if primary is None:
            stats.primary_missing += 1
            continue

        stream = plan.stream
        df = out_frames[stream]
        sec_q, sec_v = split_mapping_key(plan.secondary_key)

        if plan.action == "insert":
            row = {
                "question_id": normalize_field(sec_q),
                "version_id": normalize_field(sec_v),
                "stream": normalize_field(stream),
                "llm_solution_text_with_images": primary.llm_solution_text_with_images,
                "inline_image_content_ids": primary.inline_image_content_ids,
            }
            out_frames[stream] = pd.concat([df, pd.DataFrame([row])], ignore_index=True)
            stats.inserted += 1
            continue

        if plan.action == "replace":
            pos = _eng_identity_index(df).get((sec_q, sec_v))
            if pos is None:
                stats.errors.append(f"replace planned but row missing: {plan.secondary_key}")
                continue
            df.at[pos, "llm_solution_text_with_images"] = primary.llm_solution_text_with_images
            df.at[pos, "inline_image_content_ids"] = primary.inline_image_content_ids
            out_frames[stream] = df
            stats.replaced += 1

    return out_frames, stats


def _backup_eng_final(path: Path) -> Path:
    ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    dest = path.with_suffix(path.suffix + f".bak.{ts}")
    shutil.copy2(path, dest)
    parquet = path.with_suffix(".parquet")
    if parquet.is_file():
        shutil.copy2(parquet, parquet.with_suffix(".parquet.bak." + ts))
    return dest


def _working_row_eligible_for_ship(row) -> bool:
    """Same bar as Eng_final export: verified diagram row, judge pass, LMM ok."""
    from gds_schema import is_diagram_yes
    from judge_parse import effective_verdict, pipeline_status as row_pipeline_status
    from wave_delivery_export import LMM_UPLOAD_OK

    ps = normalize_field(row.get("pipeline_status")) or row_pipeline_status(row)
    diag = row.get("diagram_required")
    lmm = normalize_field(row.get("lmm_upload_status"))
    verdict = effective_verdict(row).lower()
    return (
        ps in {"verified", "verified_after_retry"}
        and is_diagram_yes(diag)
        and lmm in LMM_UPLOAD_OK
        and verdict == "pass"
    )


def build_eligible_primary_working_index(
    waves_root: Path,
    primary_keys: Iterable[str],
) -> dict[str, tuple[str, pd.Series]]:
    """Map ``primary_key`` → (home_wave, working row) for primaries that may ship (verified + pass + LMM ok)."""
    needed = {normalize_field(k) for k in primary_keys if normalize_field(k)}
    found: dict[str, tuple[str, pd.Series]] = {}
    if not needed:
        return found

    waves_dir = waves_root_dir(waves_root)
    if not waves_dir.is_dir():
        return found

    for wdir in sorted(waves_dir.iterdir()):
        if not wdir.is_dir() or not wdir.name.startswith("w"):
            continue
        wp = wdir / "working.parquet"
        if not wp.is_file():
            continue
        try:
            df = pd.read_parquet(wp)
        except Exception:
            continue
        if df.empty:
            continue
        for idx, row in df.iterrows():
            if not _working_row_eligible_for_ship(row):
                continue
            q = question_id_of(row)
            v = version_id_of(row)
            ident = f"{q}{MAPPING_ID_SEP}{v}"
            if ident in needed and ident not in found:
                found[ident] = (wdir.name, row)
        if len(found) >= len(needed):
            break
    return found


def _clone_primary_working_row_for_secondary(
    primary_row: pd.Series,
    *,
    sec_q: str,
    sec_v: str,
    primary_key: str,
    row_idx: int,
) -> dict[str, Any]:
    """New working row: secondary identity, primary pipeline / LMM payload."""
    row = {k: primary_row.get(k) for k in primary_row.index}
    row["question_id"] = sec_q
    row["version_id"] = sec_v
    row["gds_id"] = batch_line_id(row, row_idx)
    row["batch_line_id"] = row["gds_id"]
    row["duplicate_mapping_role"] = "secondary_shipped"
    row["secondary_duplicate_primary_key"] = primary_key
    return row


def _working_row_matches_primary(secondary_row: pd.Series, primary_row: pd.Series) -> bool:
    sec_sol = normalize_field(secondary_row.get("solution_final"))
    pri_sol = normalize_field(primary_row.get("solution_final"))
    if solution_fingerprint(sec_sol) != solution_fingerprint(pri_sol):
        return False
    for col in ("inline_image_content_ids", "lmm_diagram_png_url", "material_id"):
        if col in primary_row.index or col in secondary_row.index:
            if normalize_field(secondary_row.get(col)) != normalize_field(primary_row.get(col)):
                return False
    return True


def _backup_working_parquet(wdir: Path) -> Path | None:
    wp = Path(wdir) / "working.parquet"
    if not wp.is_file():
        return None
    ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    dest = wp.with_suffix(f".parquet.bak.{ts}")
    shutil.copy2(wp, dest)
    return dest


def sync_secondaries_into_working(
    wdir: Path,
    waves_root: Path,
    *,
    dry_run: bool = False,
) -> WorkingSyncStats:
    """Append/update secondary identities in this wave's working.parquet from eligible primaries."""
    from wave_io import save_working

    wdir = Path(wdir)
    wave_id = wdir.name
    stats = WorkingSyncStats(wave_id=wave_id, dry_run=dry_run)
    skipped = load_secondary_skipped(wdir)
    if skipped.empty:
        return stats

    wp = wdir / "working.parquet"
    if not wp.is_file():
        stats.errors.append("missing working.parquet")
        return stats

    primary_keys = skipped["primary_key"].map(normalize_field).tolist()
    eligible = build_eligible_primary_working_index(waves_root, primary_keys)
    eng_index = build_primary_index_for_keys(waves_root, primary_keys)
    working = pd.read_parquet(wp)
    pos = _eng_identity_index(working)
    new_rows: list[dict[str, Any]] = []
    replace_indices: list[tuple[int, dict[str, Any]]] = []

    for i, sec in skipped.iterrows():
        stats.secondaries_considered += 1
        sec_q = normalize_field(sec.get("question_id"))
        sec_v = normalize_field(sec.get("version_id"))
        primary_key = normalize_field(sec.get("primary_key"))
        if not sec_q or not sec_v or not primary_key:
            stats.errors.append(f"bad secondary_mapping_skipped row index={i}")
            continue

        if lookup_primary_delivery(primary_key, eng_index) is None:
            stats.primary_not_shippable += 1
            continue

        hit = eligible.get(primary_key)
        if hit is None:
            stats.primary_not_shippable += 1
            continue

        _home_wave, primary_row = hit
        sec_pos = pos.get((sec_q, sec_v))
        if sec_pos is None:
            new_rows.append(
                _clone_primary_working_row_for_secondary(
                    primary_row,
                    sec_q=sec_q,
                    sec_v=sec_v,
                    primary_key=primary_key,
                    row_idx=len(working) + len(new_rows),
                )
            )
            stats.working_inserted += 1
            continue

        existing = working.loc[sec_pos]
        if _working_row_matches_primary(existing, primary_row):
            stats.working_already_ok += 1
            continue

        replace_indices.append(
            (
                sec_pos,
                _clone_primary_working_row_for_secondary(
                    primary_row,
                    sec_q=sec_q,
                    sec_v=sec_v,
                    primary_key=primary_key,
                    row_idx=int(sec_pos),
                ),
            )
        )
        stats.working_replaced += 1

    if dry_run:
        return stats

    if not new_rows and not replace_indices:
        return stats

    out = working.copy()
    for sec_pos, payload in replace_indices:
        for col, val in payload.items():
            if col not in out.columns:
                out[col] = ""
            out.at[sec_pos, col] = val
    if new_rows:
        out = pd.concat([out, pd.DataFrame(new_rows)], ignore_index=True)

    _backup_working_parquet(wdir)
    save_working(out, wdir, write_csv=False)
    return stats


def _normalize_delivery_frame(df: pd.DataFrame) -> pd.DataFrame:
    """Stringify delivery columns so CSV/parquet stay consistent (version_id is often numeric)."""
    out = df.copy()
    for col in DELIVERY_COLUMNS:
        if col in out.columns:
            out[col] = out[col].map(normalize_field)
    return out


def write_eng_final_frames(
    wdir: Path,
    stream_to_path: dict[str, Path],
    frames: dict[str, pd.DataFrame],
    *,
    dry_run: bool,
) -> list[str]:
    touched: list[str] = []
    for stream, path in stream_to_path.items():
        if stream not in frames:
            continue
        df = frames[stream]
        cols = [c for c in DELIVERY_COLUMNS if c in df.columns]
        part = _normalize_delivery_frame(df[cols] if cols else df)
        if dry_run:
            touched.append(str(path))
            continue
        _backup_eng_final(path)
        part.to_csv(path, index=False)
        part.to_parquet(path.with_suffix(".parquet"), index=False)
        touched.append(str(path))
    return touched


def copy_secondary_solutions_for_wave(
    waves_root: Path,
    wave_id: str,
    *,
    dry_run: bool = False,
) -> dict[str, Any]:
    wdir = waves_root_dir(waves_root) / wave_id
    if not wdir.is_dir():
        raise FileNotFoundError(wdir)

    skipped = load_secondary_skipped(wdir)
    keys = skipped["primary_key"].map(normalize_field).tolist() if not skipped.empty else []
    index = build_primary_index_for_keys(waves_root, keys)
    plans, plan_stats, frames = plan_secondary_copies_for_wave(wdir, waves_root, primary_index=index)
    if not frames:
        working_stats = sync_secondaries_into_working(wdir, waves_root, dry_run=dry_run)
        return {
            "wave_id": wave_id,
            "dry_run": dry_run,
            "plans": [asdict(p) for p in plans],
            "stats": asdict(plan_stats),
            "working_stats": asdict(working_stats),
        }

    out_frames, apply_stats = apply_secondary_copies_to_frames(plans, frames, index, dry_run=dry_run)
    stream_to_path = {s: p for s, p in latest_eng_final_csvs_by_stream(wdir).items()}
    touched = write_eng_final_frames(wdir, stream_to_path, out_frames, dry_run=dry_run)

    apply_stats.wave_id = wave_id
    apply_stats.dry_run = dry_run
    apply_stats.secondaries_in_wave = plan_stats.secondaries_in_wave
    apply_stats.files_touched = touched
    apply_stats.errors.extend(plan_stats.errors)

    working_stats = sync_secondaries_into_working(wdir, waves_root, dry_run=dry_run)

    report = {
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "wave_id": wave_id,
        "dry_run": dry_run,
        "stats": asdict(apply_stats),
        "working_stats": asdict(working_stats),
        "plans": [asdict(p) for p in plans],
    }

    if not dry_run:
        report_path = wdir / REPORT_NAME
        report_path.write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8")
        audit_path = wdir / AUDIT_NAME
        with audit_path.open("a", encoding="utf-8") as fh:
            for plan in plans:
                if plan.action in {"replace", "insert"}:
                    fh.write(
                        json.dumps(
                            {
                                "ts": report["generated_at_utc"],
                                "wave_id": wave_id,
                                "action": plan.action,
                                "secondary": plan.secondary_key,
                                "primary": plan.primary_key,
                                "old_fp": plan.old_solution_fp,
                                "new_fp": plan.new_solution_fp,
                                "file": plan.target_file,
                            },
                            ensure_ascii=False,
                        )
                        + "\n"
                    )

    return report


def summarize_report(report: dict[str, Any]) -> str:
    st = report.get("stats") or {}
    ws = report.get("working_stats") or {}
    return (
        f"secondary-copy {report.get('wave_id')}: "
        f"eng inserted={st.get('inserted', 0)} replaced={st.get('replaced', 0)} "
        f"already_ok={st.get('already_ok', 0)} primary_missing={st.get('primary_missing', 0)} | "
        f"working +{ws.get('working_inserted', 0)} ~{ws.get('working_replaced', 0)} "
        f"ok={ws.get('working_already_ok', 0)} primary_not_shippable={ws.get('primary_not_shippable', 0)} "
        f"dry_run={report.get('dry_run')}"
    )


@dataclass
class SecondaryCopyBoardStats:
    duplicates: int = 0
    unique_primaries: int = 0
    copied_ok: int = 0
    primary_missing: int = 0
    pending: int = 0
    progress_pct: float = 0.0
    has_eng_final: bool = False


def wave_secondary_copy_board_stats(wdir: Path, waves_root: Path) -> SecondaryCopyBoardStats:
    """Counts for Streamlit: duplicates, unique primaries, how many already match primary in Eng_final."""
    wdir = Path(wdir)
    skipped = load_secondary_skipped(wdir)
    if skipped.empty:
        return SecondaryCopyBoardStats()
    duplicates = len(skipped)
    unique_primaries = int(skipped["primary_key"].map(normalize_field).nunique())
    by_stream = latest_eng_final_csvs_by_stream(wdir)
    if not by_stream:
        return SecondaryCopyBoardStats(
            duplicates=duplicates,
            unique_primaries=unique_primaries,
            pending=duplicates,
            progress_pct=0.0,
            has_eng_final=False,
        )
    keys = skipped["primary_key"].map(normalize_field).tolist()
    index = build_primary_index_for_keys(waves_root, keys)
    parts: list[pd.DataFrame] = []
    for path in by_stream.values():
        try:
            parts.append(pd.read_csv(path, usecols=list(DELIVERY_COLUMNS), low_memory=False))
        except Exception:
            continue
    if not parts:
        return SecondaryCopyBoardStats(
            duplicates=duplicates,
            unique_primaries=unique_primaries,
            pending=duplicates,
            has_eng_final=False,
        )
    eng = pd.concat(parts, ignore_index=True)
    eng_by_qv: dict[tuple[str, str], Any] = {}
    for _, row in eng.iterrows():
        q = normalize_field(row.get("question_id"))
        v = normalize_field(row.get("version_id"))
        if q and v:
            eng_by_qv[(q, v)] = row

    copied_ok = 0
    primary_missing = 0
    for _, sec in skipped.iterrows():
        sec_q = normalize_field(sec.get("question_id"))
        sec_v = normalize_field(sec.get("version_id"))
        primary_key = normalize_field(sec.get("primary_key"))
        primary = lookup_primary_delivery(primary_key, index)
        if primary is None:
            primary_missing += 1
            continue
        row = eng_by_qv.get((sec_q, sec_v))
        if row is None:
            continue
        eng_sol = normalize_field(row.get("llm_solution_text_with_images"))
        eng_inline = normalize_field(row.get("inline_image_content_ids"))
        if (
            solution_fingerprint(eng_sol) == solution_fingerprint(primary.llm_solution_text_with_images)
            and eng_inline == primary.inline_image_content_ids
        ):
            copied_ok += 1

    pending = max(0, duplicates - copied_ok)
    pct = round(100.0 * copied_ok / duplicates, 1) if duplicates else 100.0
    return SecondaryCopyBoardStats(
        duplicates=duplicates,
        unique_primaries=unique_primaries,
        copied_ok=copied_ok,
        primary_missing=primary_missing,
        pending=pending,
        progress_pct=pct,
        has_eng_final=True,
    )
