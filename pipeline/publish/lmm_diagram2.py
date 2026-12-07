"""Extra-diagram LMM upload (diagram slots 2, 3, …) without re-running primary LMM.

Primary LMM (``lmm_uploader``) uploads diagram 1 only and replaces ``<diagram_1>``.
This module uploads **every remaining** ``<diagram_n>`` (n ≥ 2), each with its own
``material_id`` and PNG. CLI name remains ``lmm-diagram2`` for operators.

Does not modify ``lmm_upload_checkpoint.csv``; per-slot checkpoints
(``lmm_diagram2_checkpoint.csv``, ``lmm_diagram3_checkpoint.csv``, …).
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

import os
import re
from pathlib import Path
from typing import Any

import pandas as pd

from gds_schema import batch_line_id, normalize_field
from concurrent.futures import ThreadPoolExecutor, as_completed

from lmm_uploader import (
    LMMClient,
    LMM_SUCCESS_STATUSES,
    _normalize,
    run_bulk_create_phase,
)
from solution_png_export import load_effective_pcm_diagram_png_paths, load_pcm_diagram_png_paths

DIAGRAM2_PLACEHOLDER_RE = re.compile(r"<\s*diagram_2\s*>", re.IGNORECASE)
EXTRA_DIAGRAM_PLACEHOLDER_RE = re.compile(r"<\s*diagram_(\d+)\s*>", re.IGNORECASE)
DIAGRAM2_CHECKPOINT_NAME = "lmm_diagram2_checkpoint.csv"
UPLOAD_OK = frozenset({"uploaded", "uploaded_png_only", "ok"})


def _max_extra_diagram_slot() -> int:
    return max(2, int(os.environ.get("LMM_MAX_EXTRA_DIAGRAM_SLOT", "9")))


def diagram_placeholder_re(slot: int) -> re.Pattern[str]:
    return re.compile(rf"<\s*diagram_{int(slot)}\s*>", re.IGNORECASE)


def pending_extra_diagram_slots(solution: Any) -> list[int]:
    text = normalize_field(solution)
    if not text:
        return []
    slots = sorted({int(m.group(1)) for m in EXTRA_DIAGRAM_PLACEHOLDER_RE.finditer(text) if int(m.group(1)) >= 2})
    return slots


def solution_still_needs_diagram2(solution: Any) -> bool:
    text = normalize_field(solution)
    return bool(text and DIAGRAM2_PLACEHOLDER_RE.search(text))


def solution_still_needs_extra_diagrams(solution: Any) -> bool:
    return bool(pending_extra_diagram_slots(solution))


def replace_diagram_placeholder(solution: str, url: str, slot: int) -> str:
    if not solution or not url:
        return solution
    return diagram_placeholder_re(slot).sub(f"![]({url})", solution, count=1)


def replace_diagram2_placeholder(solution: str, url: str) -> str:
    return replace_diagram_placeholder(solution, url, 2)


def _diagram_slot_from_path(path: str) -> int | None:
    name = Path(path).name
    match = re.search(r"_diagram_(\d+)(?:\.png)?$", name, re.IGNORECASE)
    if match:
        return int(match.group(1))
    return None


def resolve_diagram_png_path_for_slot(row: Any, slot: int, dest_dir: Path | None = None) -> str:
    """Local PNG for diagram slot N (N ≥ 2) — never diagram 1."""
    from lmm_uploader import _ensure_local_png, resolve_diagram_png_path

    if slot < 2:
        return ""
    dest_dir = Path(dest_dir) if dest_dir is not None else Path(os.getenv("TMPDIR", "/tmp")) / "lmm_pngs"
    paths = load_effective_pcm_diagram_png_paths(row, prefer_retry=True)
    if not paths:
        paths = load_pcm_diagram_png_paths(row.get("pcm_diagram_paths"))
    for path in paths:
        ps = _diagram_slot_from_path(path)
        if ps == slot or (ps is None and f"_diagram_{slot}" in Path(path).name):
            found = _ensure_local_png(path, dest_dir)
            if found and _diagram_slot_from_path(found) != 1:
                return found
    if len(paths) >= slot:
        candidate = paths[slot - 1]
        ps = _diagram_slot_from_path(candidate)
        if ps in (None, slot) and ps != 1:
            found = _ensure_local_png(candidate, dest_dir)
            if found:
                png1 = resolve_diagram_png_path(row, dest_dir=dest_dir)
                if png1 and Path(png1).resolve() == Path(found).resolve():
                    return ""
                return found
    return ""


def resolve_diagram2_png_path(row: Any, dest_dir: Path | None = None) -> str:
    return resolve_diagram_png_path_for_slot(row, 2, dest_dir=dest_dir)


def checkpoint_has_extra_diagram_work(checkpoint: pd.DataFrame) -> bool:
    """True if primary LMM succeeded but solution_final still has <diagram_n> for n ≥ 2."""
    if checkpoint is None or checkpoint.empty or "lmm_upload_status" not in checkpoint.columns:
        return False
    st = checkpoint["lmm_upload_status"].astype(str)
    ok = st.isin(LMM_SUCCESS_STATUSES)
    sol = checkpoint.get("solution_final", pd.Series("", index=checkpoint.index))
    sol = sol.fillna("").astype(str)
    for text in sol[ok]:
        if solution_still_needs_extra_diagrams(text):
            return True
    return False


def checkpoint_has_diagram2_work(checkpoint: pd.DataFrame) -> bool:
    return checkpoint_has_extra_diagram_work(checkpoint)


def _working_url_column(slot: int) -> str:
    return f"lmm_diagram{slot}_png_url"


def _working_material_column(slot: int) -> str:
    return f"material_id_diagram{slot}"


def _slot_checkpoint_path(wdir: Path, slot: int) -> Path:
    if slot == 2:
        return Path(wdir) / DIAGRAM2_CHECKPOINT_NAME
    if slot == 3:
        return Path(wdir) / "lmm_diagram3_checkpoint.csv"
    return Path(wdir) / f"lmm_diagram{slot}_checkpoint.csv"


def _slot_checkpoint_export_columns(slot: int) -> dict[str, str]:
    """Map internal bulk_create columns → per-slot checkpoint column names."""
    return {
        "png_path": f"diagram{slot}_png_path",
        "material_id": _working_material_column(slot),
        "png_url": _working_url_column(slot),
        "status": f"lmm_diagram{slot}_upload_status",
        "error": f"lmm_diagram{slot}_upload_error",
    }


def prepare_extra_diagram_upload_rows(
    working: pd.DataFrame,
    slot: int,
    *,
    dest_dir: Path | None = None,
) -> pd.DataFrame:
    """Rows eligible for extra-diagram LMM at ``slot`` (primary LMM already succeeded)."""
    if slot < 2:
        return pd.DataFrame()
    rows: list[dict[str, Any]] = []
    url_col = _working_url_column(slot)
    for idx, row in working.iterrows():
        status = normalize_field(row.get("lmm_upload_status"))
        if status not in LMM_SUCCESS_STATUSES:
            continue
        existing = normalize_field(row.get(url_col))
        if existing.startswith("http"):
            continue
        solution = normalize_field(row.get("solution_final")) or normalize_field(row.get("solution_with_image"))
        if not diagram_placeholder_re(slot).search(solution or ""):
            continue
        png = resolve_diagram_png_path_for_slot(row, slot, dest_dir=dest_dir)
        if not png:
            continue
        from lmm_uploader import resolve_diagram_png_path

        png1 = resolve_diagram_png_path(row, dest_dir=dest_dir)
        if png1 and Path(png1).resolve() == Path(png).resolve():
            print(
                f"diagram{slot}: skip {batch_line_id(row, idx)} — same PNG as diagram 1",
                flush=True,
            )
            continue
        if _diagram_slot_from_path(png) == 1:
            print(
                f"diagram{slot}: skip {batch_line_id(row, idx)} — path looks like diagram_1: {png}",
                flush=True,
            )
            continue
        rows.append(
            {
                "gds_id": batch_line_id(row, idx),
                "question_id": normalize_field(row.get("question_id") or row.get("id")),
                "version_id": normalize_field(row.get("version_id")),
                "subject": normalize_field(row.get("subject")),
                "pipeline_status": normalize_field(row.get("pipeline_status")),
                "diagram_png_path": png,
                "diagram_slot": slot,
                "diagram_svg_text": "",
                "solution_with_image": solution,
            }
        )
    return pd.DataFrame(rows)


def prepare_diagram2_upload_rows(
    working: pd.DataFrame,
    *,
    dest_dir: Path | None = None,
) -> pd.DataFrame:
    return prepare_extra_diagram_upload_rows(working, 2, dest_dir=dest_dir)


def count_extra_diagram_upload_pending(working: pd.DataFrame, *, dest_dir: Path | None = None) -> int:
    total = 0
    for slot in range(2, _max_extra_diagram_slot() + 1):
        total += len(prepare_extra_diagram_upload_rows(working, slot, dest_dir=dest_dir))
    return total


def diagram2_checkpoint_path(wdir: Path) -> Path:
    return Path(wdir) / DIAGRAM2_CHECKPOINT_NAME


def merge_extra_diagram_into_working(working: pd.DataFrame, ck: pd.DataFrame, slot: int) -> pd.DataFrame:
    if ck.empty or "gds_id" not in working.columns or slot < 2:
        return working
    cols = _slot_checkpoint_export_columns(slot)
    status_col = cols["status"]
    url_col = cols["png_url"]
    mat_col = cols["material_id"]
    if status_col not in ck.columns:
        return working
    out = working.copy()
    ok = ck[ck[status_col].astype(str).isin(UPLOAD_OK)]
    if ok.empty:
        return out
    by_gds = ok.set_index(ok["gds_id"].astype(str))
    for idx, row in out.iterrows():
        gds = batch_line_id(row, idx)
        if gds not in by_gds.index:
            continue
        hit = by_gds.loc[gds]
        url = normalize_field(hit.get(url_col))
        if not url:
            continue
        sol = normalize_field(row.get("solution_final")) or normalize_field(row.get("solution_with_image"))
        out.at[idx, "solution_final"] = replace_diagram_placeholder(sol, url, slot)
        out.at[idx, url_col] = url
        out.at[idx, mat_col] = normalize_field(hit.get(mat_col))
    return out


def merge_diagram2_into_working(working: pd.DataFrame, diagram2_ck: pd.DataFrame) -> pd.DataFrame:
    return merge_extra_diagram_into_working(working, diagram2_ck, 2)


def _run_extra_diagram_upload_phase(
    client: LMMClient,
    checkpoint: pd.DataFrame,
    checkpoint_path: Path,
    *,
    parallel: bool = True,
    label: str = "diagram2",
) -> pd.DataFrame:
    work = checkpoint[
        checkpoint["lmm_upload_status"].astype(str).isin({"pending_upload", "upload_failed"})
        & checkpoint["material_id"].fillna("").astype(str).str.strip().ne("")
    ].copy()
    if work.empty:
        print(f"{label} upload: no pending rows")
        return checkpoint

    workers = client.config.upload_workers if parallel else 1
    flush_every = max(1, int(os.environ.get("LMM_CHECKPOINT_FLUSH_EVERY", "1000")))

    def _upload_row(row: dict[str, Any]) -> dict[str, Any]:
        gds_id = _normalize(row.get("gds_id"))
        material_id = _normalize(row.get("material_id"))
        png_path = Path(_normalize(row.get("diagram_png_path")))
        try:
            if not material_id:
                raise ValueError("missing material_id")
            if not png_path.is_file():
                raise FileNotFoundError(f"png not found: {png_path}")
            png_url = client.upload_png(material_id, png_path)
            return {
                "gds_id": gds_id,
                "lmm_diagram_png_url": png_url,
                "lmm_upload_status": "uploaded",
                "lmm_upload_error": "",
            }
        except Exception as exc:  # noqa: BLE001
            return {
                "gds_id": gds_id,
                "lmm_diagram_png_url": "",
                "lmm_upload_status": "upload_failed",
                "lmm_upload_error": str(exc),
            }

    def _apply(patch: dict[str, Any]) -> None:
        mask = checkpoint["gds_id"].astype(str) == str(patch["gds_id"])
        for col, val in patch.items():
            if col != "gds_id":
                checkpoint.loc[mask, col] = val

    print(f"{label} upload: {len(work)} pending (workers={workers})", flush=True)
    with ThreadPoolExecutor(max_workers=workers) as pool:
        futures = [pool.submit(_upload_row, row) for row in work.to_dict("records")]
        done = 0
        for fut in as_completed(futures):
            _apply(fut.result())
            done += 1
            if done == len(work) or done % flush_every == 0:
                checkpoint.to_csv(checkpoint_path, index=False)
            print(f"{label} upload progress: {done}/{len(work)}", flush=True)
    checkpoint.to_csv(checkpoint_path, index=False)
    print(f"{label} upload done:", checkpoint["lmm_upload_status"].value_counts().to_dict(), flush=True)
    return checkpoint


def _run_extra_diagram_lmm_for_slot(
    client: LMMClient,
    working: pd.DataFrame,
    wdir: Path,
    slot: int,
    *,
    limit: int | None = None,
    dry_run: bool = False,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    dest = wdir / "images" / "lmm_pngs"
    pending = prepare_extra_diagram_upload_rows(working, slot, dest_dir=dest)
    ck_path = _slot_checkpoint_path(wdir, slot)
    label = f"diagram{slot}"
    cols = _slot_checkpoint_export_columns(slot)
    empty_cols = [
        "gds_id",
        "question_id",
        "version_id",
        cols["png_path"],
        cols["material_id"],
        cols["png_url"],
        cols["status"],
        cols["error"],
    ]
    if pending.empty:
        if ck_path.is_file():
            ck = pd.read_csv(ck_path, low_memory=False)
        else:
            ck = pd.DataFrame(columns=empty_cols)
        return working, ck
    if dry_run:
        print(f"{label} dry-run: would upload", len(pending), "row(s)")
        return working, pd.DataFrame(columns=empty_cols)

    print(f"{label} LMM eligible: {len(pending)} row(s)", flush=True)
    scratch = pending.copy()
    scratch["material_id"] = ""
    scratch["lmm_diagram_png_url"] = ""
    scratch["lmm_diagram_svg_url"] = ""
    scratch["lmm_svg_upload_error"] = ""
    scratch["solution_final"] = ""
    scratch["lmm_upload_status"] = "pending_upload"
    scratch["lmm_upload_error"] = ""
    scratch.to_csv(ck_path, index=False)

    ck = run_bulk_create_phase(client, pending, ck_path, limit=limit, parallel=True)
    ck = _run_extra_diagram_upload_phase(client, ck, ck_path, label=label)

    exported = pd.DataFrame(
        {
            "gds_id": ck["gds_id"],
            "question_id": ck.get("question_id", ""),
            "version_id": ck.get("version_id", ""),
            cols["png_path"]: ck["diagram_png_path"],
            cols["material_id"]: ck["material_id"],
            cols["png_url"]: ck["lmm_diagram_png_url"],
            cols["status"]: ck["lmm_upload_status"],
            cols["error"]: ck["lmm_upload_error"],
        }
    )
    exported.to_csv(ck_path, index=False)
    patched = merge_extra_diagram_into_working(working, exported, slot)
    return patched, exported


def summarize_extra_diagram_checkpoints(frames: list[pd.DataFrame]) -> tuple[int, int]:
    n_ok = n_fail = 0
    for df in frames:
        if df.empty:
            continue
        for col in df.columns:
            if not col.endswith("_upload_status"):
                continue
            st = df[col].astype(str)
            n_ok += int(st.isin(UPLOAD_OK).sum())
            n_fail += int(st.eq("upload_failed").sum())
    return n_ok, n_fail


def run_diagram2_lmm_for_wave(
    client: LMMClient,
    working: pd.DataFrame,
    wdir: Path,
    *,
    limit: int | None = None,
    dry_run: bool = False,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """bulk_create + upload for diagram slots 2 … N; returns (working_patched, combined checkpoints)."""
    patched = working
    ck_frames: list[pd.DataFrame] = []
    for slot in range(2, _max_extra_diagram_slot() + 1):
        patched, ck = _run_extra_diagram_lmm_for_slot(
            client, patched, wdir, slot, limit=limit, dry_run=dry_run
        )
        if not ck.empty:
            ck_frames.append(ck.assign(diagram_slot=slot))
    if not ck_frames:
        return patched, pd.DataFrame()
    return patched, pd.concat(ck_frames, ignore_index=True)
