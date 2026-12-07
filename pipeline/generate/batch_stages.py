"""Build per-stage Vertex/OpenAI Batch requests and merge results into the pipeline CSV."""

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
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from typing import Any

import pandas as pd

from diagram_classifier import parse_diagram_response
from gds_schema import PIPELINE_WORKING_COLUMNS, batch_line_id, normalize_field, pick, version_id_of
from judge_parse import (
    canonicalize_judge_verdict,
    effective_verdict,
    parse_judge_response,
    pipeline_status,
    salvage_judge_dataframe,
)
from prompt_store import (
    REPAIR_USER_PROMPT_TEMPLATE,
    bio_image_repair_addendum_2,
    image_generation_prompt_bio,
    image_generation_prompt_pcm,
    llm_as_judge_prompt_2,
    prompt_2_lite,
    solution_writer_image_placement_prompt,
    system_prompt_diagram_retry_user,
    system_prompt_merged_user,
    system_prompt_solution_writer_user,
    system_prompt_svg_repair_1,
)
from solution_placement import (
    audit_placement_dataframe,
    build_placement_user_block,
    expected_diagram_count,
    first_mismatch_line,
    is_biology_row,
    is_diagram_yes,
    is_pcm_row,
    placement_text_matches_original,
    row_ready_for_placement,
    sanitize_placement,
)

PLACEMENT_SANITIZE_METHOD_COLUMN = "placement_sanitize_method"
PLACEMENT_SANITIZE_REASON_COLUMN = "placement_sanitize_reason"
from svg_autofix import fix_unfilled_black_shapes
from solution_png_export import (
    MaterializePngError,
    _playwright_chromium_launch,
    _run_sync_playwright_safe,
    load_pcm_diagram_png_paths,
    materialize_pcm_diagram_pngs_padded,
    playwright_event_loop_running,
    pcm_embedded_svg_count,
    prepare_playwright_for_materialize,
    render_bio_solution_png,
    require_unicode_font,
)
from vertex_batch import (
    file_data_part,
    generate_content_request,
    guess_image_mime,
    is_batch_text_error,
    list_all_stage_prediction_files,
    read_keys_batch_line_ids,
    audit_batch_predictions,
    write_batch_failure_report,
    text_part,
)

STAGE_STATUS_COLUMNS: dict[str, str] = {
    "classifier": "classifier_batch_status",
    "pcm_svg": "pcm_svg_batch_status",
    "bio_image": "bio_image_batch_status",
    "placement": "placement_batch_status",
    "judge": "judge_batch_status",
    "pcm_retry": "pcm_retry_batch_status",
    "bio_retry": "bio_retry_batch_status",
    "judge_retry": "judge_retry_batch_status",
}


def materialize_worker_count() -> int:
    """Parallel Chromium workers for SVG→PNG + GCS upload. Each thread owns one browser."""
    raw = os.getenv("MATERIALIZE_WORKERS", "16")
    try:
        n = int(raw)
    except (TypeError, ValueError):
        n = 16
    return max(1, min(n, 32))


def batch_status_column(stage: str) -> str:
    return STAGE_STATUS_COLUMNS.get(stage, f"{stage}_batch_status")


def line_id_index(df: pd.DataFrame) -> dict[str, Any]:
    """One pass: batch line id → row index. Callers must reuse this across lookups."""
    return {batch_line_id(row, idx): idx for idx, row in df.iterrows()}


def resolve_row_index(
    df: pd.DataFrame,
    custom_id: str,
    index: dict[str, Any] | None = None,
) -> int | None:
    cid = str(custom_id).strip()
    if cid.startswith("row_"):
        try:
            return int(cid.replace("row_", ""))
        except ValueError:
            pass
    if index is None:
        index = line_id_index(df)
    idx = index.get(cid)
    if idx is None:
        return None
    try:
        return int(idx)
    except (TypeError, ValueError):
        return idx


def apply_openai_image_batch_status(
    df: pd.DataFrame,
    expected_custom_ids: list[str],
    saved: dict[str, Path],
    errors: dict[str, str],
    *,
    stage: str = "bio_image",
) -> pd.DataFrame:
    status_col = batch_status_column(stage)
    _ensure_object_cols(df, status_col)
    index = line_id_index(df)
    for custom_id in expected_custom_ids:
        idx = resolve_row_index(df, custom_id, index)
        if idx is None:
            continue
        if custom_id in saved:
            df.at[idx, status_col] = "ok"
        elif custom_id in errors:
            df.at[idx, status_col] = "error"
        else:
            df.at[idx, status_col] = "missing"
    return df


OPENAI_IMAGE_PATH_COLUMN = {
    "bio_image": "gpt_image_path",
    "bio_retry": "gpt_image_path_retry",
}


def merge_openai_image_paths(
    df: pd.DataFrame,
    saved: dict[str, Path],
    *,
    path_col: str,
) -> int:
    """Write downloaded OpenAI batch PNG paths; coerce column to object first."""
    _ensure_object_cols(df, path_col)
    merged = 0
    index = line_id_index(df)
    for custom_id, png_path in saved.items():
        idx = resolve_row_index(df, custom_id, index)
        if idx is None:
            continue
        df.at[idx, path_col] = str(Path(png_path).resolve())
        merged += 1
    return merged


def report_openai_batch_merge(
    df: pd.DataFrame,
    expected_custom_ids: list[str],
    saved: dict[str, Path],
    errors: dict[str, str],
    *,
    stage: str,
    stage_dir: Path | str,
) -> Any:
    from openai_image_batch import audit_openai_batch_predictions, write_openai_batch_failure_report

    stage_dir = Path(stage_dir)
    expected_custom_ids = list(dict.fromkeys(str(x).strip() for x in expected_custom_ids if str(x).strip()))
    audit = audit_openai_batch_predictions(stage, expected_custom_ids, set(saved.keys()), errors)
    write_openai_batch_failure_report(stage_dir, audit)
    apply_openai_image_batch_status(df, expected_custom_ids, saved, errors, stage=stage)
    path_col = OPENAI_IMAGE_PATH_COLUMN.get(stage)
    if path_col and saved:
        n_paths = merge_openai_image_paths(df, saved, path_col=path_col)
        print(f"  merged {n_paths} PNG paths -> {path_col}", flush=True)
    print(
        f"[batch merge] {stage}: expected={len(expected_custom_ids)} saved={len(saved)} "
        f"error={len(audit.error_ids)} missing={len(audit.missing_ids)}",
        flush=True,
    )
    if audit.failed_ids:
        print(f"  failed_ids.csv: {stage_dir / 'failed_ids.csv'}", flush=True)
        print(f"  sample failed: {audit.failed_ids[:8]}", flush=True)
    return audit


def apply_batch_status(df: pd.DataFrame, audit, stage: str) -> pd.DataFrame:
    status_col = batch_status_column(stage)
    _ensure_object_cols(df, status_col)
    id_to_status: dict[str, str] = {line_id: "ok" for line_id in audit.ok_ids}
    for line_id in audit.error_ids:
        id_to_status[line_id] = "error"
    for line_id in audit.missing_ids:
        id_to_status[line_id] = "missing"
    for idx, row in df.iterrows():
        line_id = batch_line_id(row, idx)
        if line_id in id_to_status:
            df.at[idx, status_col] = id_to_status[line_id]
    return df


def report_batch_merge(
    df: pd.DataFrame,
    by_id: dict[str, str],
    *,
    keys_path: Path | str,
    stage: str,
    work_dir: Path | str | None = None,
) -> Any:
    """Compare keys.json to downloaded predictions; write failed_ids.csv and status column."""
    keys_path = Path(keys_path)
    stage_dir = keys_path.parent
    expected = read_keys_batch_line_ids(keys_path)
    if work_dir is not None:
        pred_files = list_all_stage_prediction_files(Path(work_dir), stage)
    else:
        pred_files = list_all_stage_prediction_files(stage_dir.parent, stage)
    audit = audit_batch_predictions(stage, expected, pred_files)
    write_batch_failure_report(stage_dir, audit)
    apply_batch_status(df, audit, stage)
    merged_ok = sum(1 for line_id in expected if line_id in by_id and not is_batch_text_error(by_id.get(line_id, "")))
    print(
        f"[batch merge] {stage}: expected={len(expected)} merged_ok={merged_ok} "
        f"ok={len(audit.ok_ids)} error={len(audit.error_ids)} missing={len(audit.missing_ids)}",
        flush=True,
    )
    if audit.failed_ids:
        print(f"  failed_ids.csv: {stage_dir / 'failed_ids.csv'}", flush=True)
        print(f"  sample failed: {audit.failed_ids[:8]}", flush=True)
    return audit

PROMPT_MARKER = "Now evaluate the following:"
_SYSTEM, _USER_TAIL = prompt_2_lite.split(PROMPT_MARKER, 1)
CLASSIFIER_SYSTEM = _SYSTEM.strip()
CLASSIFIER_USER_TAIL = (PROMPT_MARKER + _USER_TAIL.rstrip()) if _USER_TAIL else prompt_2_lite


def _fill(template: str, **fields: str) -> str:
    text = template
    for key, value in fields.items():
        text = text.replace("{{" + key + "}}", value if value else "[none provided]")
    return text.strip()


def _row_gcs_image(row) -> tuple[str, str]:
    uri = normalize_field(row.get("question_image_gcs_uri"))
    path = normalize_field(row.get("question_image_path"))
    if not uri.startswith("gs://") and path.startswith("gs://"):
        uri = path
    mime = guess_image_mime(path or uri)
    return uri, mime


def fill_merged_user(row, *, has_image: bool) -> str:
    return _fill(
        system_prompt_merged_user,
        subject=normalize_field(row.get("subject")) or "Unknown",
        justification=normalize_field(row.get("justification")),
        input_text=pick(row, "current_input_text"),
        input_image="[attached below]" if has_image else "[none provided]",
        input_ocr=pick(row, "current_input_image_ocr"),
        solution=pick(row, "bot_response_solution"),
    )


def classifier_user_prompt(row, *, has_image: bool) -> str:
    return (
        CLASSIFIER_USER_TAIL.replace("{{input_text}}", pick(row, "current_input_text") or "[none provided]")
        .replace("{{input_ocr}}", pick(row, "current_input_image_ocr") or "[none provided]")
        .replace("{{solution}}", pick(row, "bot_response_solution") or "[none provided]")
        .replace("{{input_image}}", "[image attached below]" if has_image else "[none provided]")
    )


def build_classifier_requests(df: pd.DataFrame) -> list[tuple[int, dict[str, Any]]]:
    out: list[tuple[int, dict[str, Any]]] = []
    for idx, row in df.iterrows():
        gcs_uri, mime = _row_gcs_image(row)
        has_image = bool(gcs_uri)
        parts = [text_part(classifier_user_prompt(row, has_image=has_image))]
        if gcs_uri:
            parts.append(file_data_part(gcs_uri, mime))
        req = generate_content_request(
            user_parts=parts,
            system_instruction=CLASSIFIER_SYSTEM,
            temperature=0.5,
            thinking_level="HIGH",
            response_mime_type="application/json",
        )
        out.append((int(idx), req, batch_line_id(row, idx)))
    return out


def _ensure_object_cols(df: pd.DataFrame, *columns: str) -> None:
    """pd.read_csv turns all-empty columns into float64; string writes then fail."""
    cols = columns or PIPELINE_WORKING_COLUMNS
    for col in cols:
        if col not in df.columns:
            df[col] = ""
        df[col] = df[col].fillna("").astype("object")


def lookup_batch_key(by_id: dict[str, str], idx, row) -> str:
    keys = [
        batch_line_id(row, idx),
        normalize_field(row.get("batch_line_id") if hasattr(row, "get") else ""),
    ]
    if not version_id_of(row):
        keys.extend(
            [
                normalize_field(row.get("id") if hasattr(row, "get") else ""),
                f"row_{int(idx):04d}",
                str(int(idx)),
            ]
        )
    seen: set[str] = set()
    for key in keys:
        if not key or key in seen:
            continue
        seen.add(key)
        if key in by_id:
            return key
    return ""


def lookup_batch_text(by_id: dict[str, str], idx, row) -> str:
    """Match Vertex output `id` to a row: GDS id first, then row_XXXX (older jobs)."""
    key = lookup_batch_key(by_id, idx, row)
    text = by_id.get(key, "") if key else ""
    return text if not is_batch_text_error(text) else ""


def merge_classifier_responses(df: pd.DataFrame, by_id: dict[str, str]) -> pd.DataFrame:
    _ensure_object_cols(df, "diagram_required", "justification", "batch_line_id")
    for idx, row in df.iterrows():
        line_id = batch_line_id(row, idx)
        df.at[idx, "batch_line_id"] = line_id
        text = lookup_batch_text(by_id, idx, row)
        if not text:
            continue
        diagram_required, justification, _subject = parse_diagram_response(text)
        df.at[idx, "diagram_required"] = diagram_required
        df.at[idx, "justification"] = justification
    return df


def pcm_yes_mask(df: pd.DataFrame) -> pd.Series:
    return df.apply(lambda r: is_diagram_yes(r.get("diagram_required")) and is_pcm_row(r), axis=1)


def bio_yes_mask(df: pd.DataFrame) -> pd.Series:
    return df.apply(lambda r: is_diagram_yes(r.get("diagram_required")) and is_biology_row(r), axis=1)


def pcm_materialize_paths_ok(row) -> bool:
    paths = load_pcm_diagram_png_paths(row.get("pcm_diagram_paths"))
    if not paths:
        return False
    return all(str(p).startswith("gs://") or Path(str(p)).is_file() for p in paths)


def write_materialize_batch_reports(work_dir: Path | str, df: pd.DataFrame) -> Path:
    """Write batch_jobs/materialize/batch_line_status.csv and failed_ids.csv (Yes∩PCM)."""
    stage_dir = Path(work_dir) / "batch_jobs" / "materialize"
    stage_dir.mkdir(parents=True, exist_ok=True)
    cols = ["batch_line_id", "status", "error"]
    mask = pcm_yes_mask(df)
    if not mask.any():
        empty = pd.DataFrame(columns=cols)
        empty.to_csv(stage_dir / "batch_line_status.csv", index=False)
        empty.to_csv(stage_dir / "failed_ids.csv", index=False)
        return stage_dir / "failed_ids.csv"
    rows: list[dict[str, str]] = []
    for idx, row in df.loc[mask].iterrows():
        line_id = batch_line_id(row, idx)
        err = normalize_field(row.get("pcm_materialize_error"))
        if pcm_materialize_paths_ok(row):
            status, error = "ok", ""
        elif err:
            status, error = "error", err
        else:
            status, error = "error", "missing_png_paths"
        rows.append({"batch_line_id": line_id, "status": status, "error": error})
    out_df = pd.DataFrame(rows, columns=cols)
    out_df.to_csv(stage_dir / "batch_line_status.csv", index=False)
    failed = out_df[out_df["status"] != "ok"]
    failed.to_csv(stage_dir / "failed_ids.csv", index=False)
    if len(failed):
        print(
            f"  materialize failed_ids.csv: {stage_dir / 'failed_ids.csv'} ({len(failed)} row(s))",
            flush=True,
        )
    return stage_dir / "failed_ids.csv"


def build_pcm_svg_requests(df: pd.DataFrame) -> list[tuple[int, dict[str, Any]]]:
    out: list[tuple[int, dict[str, Any]]] = []
    for idx, row in df[pcm_yes_mask(df)].iterrows():
        gcs_uri, mime = _row_gcs_image(row)
        has_image = bool(gcs_uri)
        parts = [text_part(fill_merged_user(row, has_image=has_image))]
        if gcs_uri:
            parts.append(file_data_part(gcs_uri, mime))
        req = generate_content_request(
            user_parts=parts,
            system_instruction=image_generation_prompt_pcm,
            temperature=1.0,
            thinking_level="HIGH",
        )
        out.append((int(idx), req, batch_line_id(row, idx)))
    return out


def merge_text_column(df: pd.DataFrame, by_id: dict[str, str], column: str) -> pd.DataFrame:
    _ensure_object_cols(df, column)
    for idx, row in df.iterrows():
        text = lookup_batch_text(by_id, idx, row)
        if not text:
            continue
        df.at[idx, column] = text
    return df


def bio_image_prompt(row, *, has_image: bool) -> str:
    return (image_generation_prompt_bio.strip() + "\n\n" + fill_merged_user(row, has_image=has_image)).strip()


def park_materialize_failure(fail_dir: Path, ident: str, svg: str, exc: Exception) -> None:
    dest = Path(fail_dir) / ident
    dest.mkdir(parents=True, exist_ok=True)
    (dest / "source.svg").write_text(svg, encoding="utf-8")
    (dest / "error.txt").write_text(str(exc), encoding="utf-8")
    png = getattr(exc, "png_bytes", None)
    if png:
        (dest / "rejected.png").write_bytes(png)


def save_black_fill_autofix(
    autofix_dir: Path,
    ident: str,
    svg: str,
    exc: Exception,
    fixed_svg: str,
    stats: dict[str, int],
    *,
    fixed_paths: list[str] | None = None,
    fixed_exc: Exception | None = None,
) -> None:
    """Keep original + fixed SVG/PNG side by side so the fix can be reviewed by eye."""
    dest = Path(autofix_dir) / ident
    dest.mkdir(parents=True, exist_ok=True)
    (dest / "original.svg").write_text(svg, encoding="utf-8")
    png = getattr(exc, "png_bytes", None)
    if png:
        (dest / "original_rejected.png").write_bytes(png)
    (dest / "fixed.svg").write_text(fixed_svg, encoding="utf-8")
    for n, path in enumerate(fixed_paths or [], start=1):
        src = Path(path)
        if src.is_file():
            name = "fixed.png" if len(fixed_paths or []) == 1 else f"fixed_{n}.png"
            (dest / name).write_bytes(src.read_bytes())
    if fixed_exc is not None and getattr(fixed_exc, "png_bytes", None):
        (dest / "fixed_rejected.png").write_bytes(fixed_exc.png_bytes)
    result = "FIXED (fixed PNG used)" if fixed_exc is None else f"STILL FAILED: {fixed_exc}"
    (dest / "fix.txt").write_text(
        f"original error: {exc}\n"
        f"class names rejoined: {stats.get('class_repaired', 0)}\n"
        f'fill="none" added: {stats.get("fill_none", 0)}\n'
        f"result: {result}\n",
        encoding="utf-8",
    )


def pcm_materialize_svg_error(svg: str) -> str:
    """Return a materialize error code when svg_code cannot be rasterized, else \"\"."""
    text = normalize_field(svg)
    if not text or text.upper().startswith("ERROR") or text.lower() == "no image needed":
        return "missing svg_code"
    if pcm_embedded_svg_count(text) < 1:
        return "unparseable_svg_code"
    return ""


def preflight_pcm_rows_for_placement(df: pd.DataFrame, *, only_batch_ids: set[str] | None = None) -> list[tuple[str, str]]:
    """Diagram-Yes PCM rows that lack usable PNG paths (for logging before placement)."""
    issues: list[tuple[str, str]] = []
    for idx, row in df.iterrows():
        if not is_diagram_yes(row.get("diagram_required")) or not is_pcm_row(row):
            continue
        ident = batch_line_id(row, idx)
        if only_batch_ids is not None and ident not in only_batch_ids:
            continue
        if load_pcm_diagram_png_paths(row.get("pcm_diagram_paths")):
            continue
        err = normalize_field(row.get("pcm_materialize_error"))
        if err:
            issues.append((ident, err))
            continue
        svg_err = pcm_materialize_svg_error(normalize_field(row.get("svg_code")))
        issues.append((ident, svg_err or "materialize_missing_png"))
    return issues


def skip_pcm_materialize_row(row, *, path_col: str, retry: bool = False, force: bool = False) -> bool:
    """True = do not raster. `--force` and retry always raster when svg_code is present."""
    if force or retry:
        return False
    existing = load_pcm_diagram_png_paths(row.get(path_col))
    return bool(existing) and all(str(p).startswith("gs://") or Path(p).is_file() for p in existing)


def materialize_pcm(
    df: pd.DataFrame,
    out_dir: Path,
    *,
    retry: bool = False,
    force: bool = False,
    fail_dir: Path | None = None,
    on_pngs=None,
    only_batch_ids: set[str] | None = None,
) -> pd.DataFrame:
    require_unicode_font()
    prepare_playwright_for_materialize()
    svg_col = "svg_code_retry" if retry else "svg_code"
    path_col = "pcm_diagram_paths_retry" if retry else "pcm_diagram_paths"
    _ensure_object_cols(df, path_col, "pcm_materialize_error", svg_col, "pcm_materialize_autofix")
    dest = Path(out_dir)
    dest.mkdir(parents=True, exist_ok=True)
    parked = Path(fail_dir) if fail_dir is not None else dest.parent.parent / "materialize_fail"
    autofix_dir = parked.parent / "materialize_autofix"
    todo: list[tuple[Any, Any, str]] = []
    for idx, row in df.iterrows():
        ident = batch_line_id(row, idx)
        if only_batch_ids is not None and ident not in only_batch_ids:
            continue
        svg = normalize_field(row.get(svg_col))
        if not svg or svg.upper().startswith("ERROR") or svg.lower() == "no image needed":
            if is_diagram_yes(row.get("diagram_required")) and is_pcm_row(row) and not retry:
                df.at[idx, "pcm_materialize_error"] = "missing svg_code"
            continue
        parse_err = pcm_materialize_svg_error(svg)
        if parse_err:
            if is_diagram_yes(row.get("diagram_required")) and is_pcm_row(row):
                df.at[idx, "pcm_materialize_error"] = parse_err
            continue
        if skip_pcm_materialize_row(row, path_col=path_col, retry=retry, force=force):
            continue
        todo.append((idx, row, svg))
    total = len(todo)
    ok_n = 0
    fail_n = 0
    try:
        from wave_io import write_heartbeat, write_step_progress
    except Exception:
        write_heartbeat = None  # type: ignore
        write_step_progress = None  # type: ignore
    if write_step_progress and total:
        write_step_progress(
            step="materialize",
            phase="pcm_png",
            done=0,
            total=total,
            extra="starting",
            succeeded=0,
            failed=0,
        )
    workers = materialize_worker_count() if total > 1 else 1
    skip_existing = not retry and not force
    print(
        f"[materialize] {total} SVG row(s) → PNG, workers={workers}, "
        f"skip_existing={skip_existing} force={force}",
        flush=True,
    )
    tls = threading.local()
    browsers: list[tuple[Any, Any]] = []
    browsers_lock = threading.Lock()

    def _thread_browser():
        browser = getattr(tls, "browser", None)
        if browser is not None:
            return browser
        from playwright.sync_api import sync_playwright

        pw = sync_playwright().start()
        browser = _playwright_chromium_launch(pw)
        tls.pw = pw
        tls.browser = browser
        with browsers_lock:
            browsers.append((pw, browser))
        return browser

    def _render(svg_text: str, ident: str, idx) -> list[str]:
        return materialize_pcm_diagram_pngs_padded(
            svg_text,
            dest,
            int(idx),
            skip_existing=skip_existing,
            file_stem=ident,
            browser=_thread_browser(),
        )

    def _try_black_fill_fix(idx, ident: str, svg: str, exc: MaterializePngError):
        """Returns (paths, note) on success, else None. Original failure is still parked by caller."""
        fixed_svg, stats = fix_unfilled_black_shapes(svg)
        if not any(stats.values()):
            return None
        note = f"black_fill: class_repaired={stats['class_repaired']} fill_none={stats['fill_none']}"
        try:
            paths = _render(fixed_svg, ident, idx)
        except Exception as fixed_exc:
            try:
                save_black_fill_autofix(autofix_dir, ident, svg, exc, fixed_svg, stats, fixed_exc=fixed_exc)
            except Exception:
                pass
            print(f"[materialize] row {ident} black-fill fix did not help: {fixed_exc}", flush=True)
            return None
        try:
            save_black_fill_autofix(autofix_dir, ident, svg, exc, fixed_svg, stats, fixed_paths=paths)
        except Exception:
            pass
        print(f"[materialize] row {ident} fixed by {note}", flush=True)
        return paths, note

    def _flush(idx, ident: str, paths: list[str], note: str):
        """Upload in the worker thread so uploads run in parallel with renders."""
        if on_pngs is None:
            return idx, ident, paths, "", note
        try:
            flushed = on_pngs(idx, ident, paths)
        except Exception as flush_exc:
            return idx, ident, [], f"gcs_flush: {flush_exc}"[:500], note
        return idx, ident, list(flushed) if flushed else paths, "", note

    def _render_one(item: tuple[Any, Any, str]) -> tuple[Any, str, list[str], str, str]:
        idx, row, svg = item
        ident = batch_line_id(row, idx)
        try:
            paths = _render(svg, ident, idx)
        except MaterializePngError as exc:
            if exc.code == "png_all_black":
                fixed = _try_black_fill_fix(idx, ident, svg, exc)
                if fixed is not None:
                    return _flush(idx, ident, fixed[0], fixed[1])
            try:
                park_materialize_failure(parked, ident, svg, exc)
            except Exception:
                pass
            return idx, ident, [], str(exc)[:500], ""
        except Exception as exc:
            try:
                park_materialize_failure(parked, ident, svg, exc)
            except Exception:
                pass
            return idx, ident, [], str(exc)[:500], ""
        return _flush(idx, ident, paths, "")

    done_i = 0

    def _run_render_pool() -> None:
        nonlocal done_i, ok_n, fail_n
        with ThreadPoolExecutor(max_workers=workers) as pool:
            futures = [pool.submit(_render_one, item) for item in todo]
            for fut in as_completed(futures):
                idx, ident, paths, err, autofix_note = fut.result()
                done_i += 1
                if autofix_note or not retry:
                    df.at[idx, "pcm_materialize_autofix"] = autofix_note
                if err:
                    fail_n += 1
                    df.at[idx, "pcm_materialize_error"] = err
                    print(f"[materialize] row {ident} failed: {err}", flush=True)
                elif not paths:
                    fail_n += 1
                    df.at[idx, "pcm_materialize_error"] = "missing_png_paths"
                    print(f"[materialize] row {ident} failed: missing_png_paths", flush=True)
                else:
                    ok_n += 1
                    df.at[idx, path_col] = json.dumps(paths)
                    if not retry:
                        df.at[idx, "pcm_materialize_error"] = ""
                if write_step_progress and (done_i == total or done_i % 10 == 0):
                    try:
                        write_step_progress(
                            step="materialize",
                            phase="pcm_png",
                            done=done_i,
                            total=total,
                            extra=f"{ok_n} png ok / {fail_n} bad SVG",
                            succeeded=ok_n,
                            failed=fail_n,
                        )
                        if write_heartbeat:
                            write_heartbeat(step="materialize", phase="pcm_png", extra=f"{done_i}/{total}")
                    except Exception:
                        pass

    try:
        if playwright_event_loop_running():
            print(
                "[materialize] asyncio event loop detected — running Playwright pool in a worker thread",
                flush=True,
            )
            _run_sync_playwright_safe(_run_render_pool)
        else:
            _run_render_pool()
    finally:
        for pw, browser in browsers:
            try:
                browser.close()
            except Exception:
                pass
            try:
                pw.stop()
            except Exception:
                pass
    return df


def _diagram_gcs_parts(row, gcs_map: dict[str, str]) -> list[dict[str, Any]]:
    parts: list[dict[str, Any]] = []
    if is_biology_row(row):
        uri = bio_diagram_gcs_uri(row, gcs_map, retry=False)
        if uri:
            parts.append(file_data_part(uri, "image/png"))
        return parts
    for local in load_pcm_diagram_png_paths(row.get("pcm_diagram_paths")):
        uri = lookup_diagram_gcs_uri(gcs_map, local)
        if uri:
            parts.append(file_data_part(uri, "image/png"))
    return parts


def build_placement_requests(
    df: pd.DataFrame, diagram_gcs_map: dict[str, str]
) -> list[tuple[int, dict[str, Any]]]:
    out: list[tuple[int, dict[str, Any]]] = []
    yes = df[df["diagram_required"].map(is_diagram_yes)]
    for idx, row in yes.iterrows():
        q_uri, q_mime = _row_gcs_image(row)
        diagram_parts = _diagram_gcs_parts(row, diagram_gcs_map)
        if not diagram_parts:
            continue
        user = build_placement_user_block(
            row,
            user_template=system_prompt_solution_writer_user,
            input_text_columns=("current_input_text",),
            input_ocr_columns=("current_input_image_ocr",),
            solution_columns=("bot_response_solution",),
            has_question_image=bool(q_uri),
            diagram_count=len(diagram_parts),
        )
        parts = [text_part(user)]
        if q_uri:
            parts.append(file_data_part(q_uri, q_mime))
        parts.extend(diagram_parts)
        req = generate_content_request(
            user_parts=parts,
            system_instruction=solution_writer_image_placement_prompt,
            temperature=0.5,
            thinking_level="LOW",
        )
        out.append((int(idx), req, batch_line_id(row, idx)))
    return out


def retry_judge_frame(data: pd.DataFrame, work: pd.DataFrame) -> pd.DataFrame:
    """Fail-row filter from `work`, cell values from live `data` (retry paths)."""
    if work is None or work.empty:
        return work if work is not None else data.iloc[0:0].copy()
    keep = data.index.intersection(work.index)
    if len(keep) == 0:
        return work.iloc[0:0].copy()
    return data.loc[keep].copy()


def lookup_diagram_gcs_uri(diagram_gcs_map: dict[str, str], local: str) -> str:
    """Resolve a local PNG path (or gs://) to the URI Vertex should attach."""
    text = normalize_field(local)
    if not text:
        return ""
    if text.startswith("gs://"):
        return text
    if text in diagram_gcs_map:
        return str(diagram_gcs_map[text] or "")
    try:
        resolved = str(Path(text).resolve())
    except Exception:
        resolved = ""
    if resolved and resolved in diagram_gcs_map:
        return str(diagram_gcs_map[resolved] or "")
    return ""


def bio_diagram_gcs_uri(row, diagram_gcs_map: dict[str, str], *, retry: bool = False) -> str:
    """Bio PNG for Vertex. Prefer map/local path; always fall back to gpt_image_gcs_uri.

    `--cleanup-local` deletes the file and leaves gpt_image_path pointing at a missing
    path. Placement already used the GCS column; judge must do the same.
    """
    if retry:
        local = normalize_field(row.get("gpt_image_path_retry")) or normalize_field(row.get("gpt_image_path"))
        uri = (
            lookup_diagram_gcs_uri(diagram_gcs_map, local)
            or normalize_field(row.get("gpt_image_gcs_uri_retry"))
            or normalize_field(row.get("gpt_image_gcs_uri"))
        )
    else:
        local = normalize_field(row.get("gpt_image_path"))
        uri = lookup_diagram_gcs_uri(diagram_gcs_map, local) or normalize_field(row.get("gpt_image_gcs_uri"))
    return uri if uri.startswith("gs://") else ""


def hydrate_diagram_gcs_map(df: pd.DataFrame, mapping: dict[str, str] | None = None) -> dict[str, str]:
    """Build local→gs:// from parquet only. No GCS list/PUT."""
    out = dict(mapping or {})
    for _, row in df.iterrows():
        for col in ("pcm_diagram_paths", "pcm_diagram_paths_retry"):
            for raw in load_pcm_diagram_png_paths(row.get(col)):
                text = str(raw).strip()
                if text.startswith("gs://"):
                    out[text] = text
        for gcol, lcol in (
            ("gpt_image_gcs_uri", "gpt_image_path"),
            ("gpt_image_gcs_uri_retry", "gpt_image_path_retry"),
        ):
            uri = normalize_field(row.get(gcol))
            if not uri.startswith("gs://"):
                continue
            out[uri] = uri
            local = normalize_field(row.get(lcol))
            if local:
                out[local] = uri
    return out


def build_judge_attachment_order(*, has_input_image: bool, diagram_count: int) -> str:
    lines = ["ATTACHMENT ORDER (images after input_text / solution_text above):"]
    idx = 1
    if has_input_image:
        lines.append(f"  {idx}. INPUT_IMAGE — original question (context only; do NOT judge)")
        idx += 1
    else:
        lines.append("  (no input image attached)")
    if diagram_count <= 0:
        lines.append("  (no diagram images attached)")
    elif diagram_count == 1:
        lines.append(f"  {idx}. DIAGRAM_1 — judge this generated diagram")
    else:
        for d in range(1, diagram_count + 1):
            lines.append(f"  {idx}. DIAGRAM_{d} — judge this generated diagram")
            idx += 1
    return "\n".join(lines)


def build_judge_requests(
    df: pd.DataFrame,
    diagram_gcs_map: dict[str, str],
    *,
    retry: bool = False,
) -> list[tuple[int, dict[str, Any]]]:
    out: list[tuple[int, dict[str, Any]]] = []
    yes = df[df["diagram_required"].map(is_diagram_yes)]
    for idx, row in yes.iterrows():
        q_uri, q_mime = _row_gcs_image(row)
        if is_biology_row(row):
            uri = bio_diagram_gcs_uri(row, diagram_gcs_map, retry=retry)
            locals_ = [uri] if uri else []
        elif retry:
            locals_ = load_pcm_diagram_png_paths(
                row.get("pcm_diagram_paths_retry") or row.get("pcm_diagram_paths")
            )
        else:
            locals_ = load_pcm_diagram_png_paths(row.get("pcm_diagram_paths"))
        diagram_parts = []
        for local in locals_:
            if not local:
                continue
            uri = local if str(local).startswith("gs://") else lookup_diagram_gcs_uri(diagram_gcs_map, local)
            if uri:
                diagram_parts.append(file_data_part(uri, "image/png"))
        if not diagram_parts:
            continue
        solution = normalize_field(row.get("solution_with_image")) or pick(row, "bot_response_solution")
        user = (
            f"input_text:\n{pick(row, 'current_input_text') or '[none provided]'}\n\n"
            f"solution_text:\n{solution or '[none provided]'}\n\n"
            f"{build_judge_attachment_order(has_input_image=bool(q_uri), diagram_count=len(diagram_parts))}"
        )
        parts = [text_part(user)]
        if q_uri:
            parts.append(file_data_part(q_uri, q_mime))
        parts.extend(diagram_parts)
        req = generate_content_request(
            user_parts=parts,
            system_instruction=llm_as_judge_prompt_2,
            temperature=1.0,
            response_mime_type="application/json",
        )
        out.append((int(idx), req, batch_line_id(row, idx)))
    return out


def merge_judge_responses(df: pd.DataFrame, by_id: dict[str, str], *, retry: bool = False) -> pd.DataFrame:
    json_col = "tech_judge_json_after_retry" if retry else "tech_judge_json"
    verd_col = "tech_judge_overall_verdict_after_retry" if retry else "tech_judge_overall_verdict"
    _ensure_object_cols(df, json_col, verd_col)
    for idx, row in df.iterrows():
        text = lookup_batch_text(by_id, idx, row)
        if not text:
            continue
        payload = parse_judge_response(text)
        verdict = str(payload.get("overall_verdict", "")).strip()
        df.at[idx, json_col] = json.dumps(payload, ensure_ascii=False)
        df.at[idx, verd_col] = canonicalize_judge_verdict(verdict)
    return df


def judge_fail_mask(df: pd.DataFrame) -> pd.Series:
    v = df["tech_judge_overall_verdict"].astype(str).str.strip().str.lower()
    return v.eq("fail")


def build_pcm_retry_requests(
    df: pd.DataFrame, diagram_gcs_map: dict[str, str]
) -> list[tuple[int, dict[str, Any]]]:
    out: list[tuple[int, dict[str, Any]]] = []
    subset = df[judge_fail_mask(df) & df.apply(is_pcm_row, axis=1)]
    for idx, row in subset.iterrows():
        q_uri, q_mime = _row_gcs_image(row)
        user = _fill(
            system_prompt_diagram_retry_user,
            subject=normalize_field(row.get("subject")),
            input_text=pick(row, "current_input_text"),
            input_image="[attached below]" if q_uri else "[none provided]",
            solution=normalize_field(row.get("solution_with_image")),
            judge_feedback=normalize_field(row.get("tech_judge_json")),
            failed_svg_source=normalize_field(row.get("svg_code")),
            diagram_png="[attached below]",
        )
        parts = [text_part(user)]
        if q_uri:
            parts.append(file_data_part(q_uri, q_mime))
        for local in load_pcm_diagram_png_paths(row.get("pcm_diagram_paths")):
            uri = diagram_gcs_map.get(local)
            if uri:
                parts.append(file_data_part(uri, "image/png"))
        req = generate_content_request(
            user_parts=parts,
            system_instruction=system_prompt_svg_repair_1,
            temperature=1.0,
            thinking_level="HIGH",
        )
        out.append((int(idx), req, batch_line_id(row, idx)))
    return out


def bio_retry_prompt(row) -> str:
    return (
        bio_image_repair_addendum_2.strip()
        + "\n\n"
        + REPAIR_USER_PROMPT_TEMPLATE.format(
            subject=normalize_field(row.get("subject")) or "Biology",
            input_text=pick(row, "current_input_text") or "[none provided]",
            input_image="[attached below]",
            solution=normalize_field(row.get("solution_with_image")) or "[none provided]",
            judge_feedback=normalize_field(row.get("tech_judge_json")) or "{}",
            diagram_png="[attached below]",
        )
    )


def materialize_bio_solution_pngs(df: pd.DataFrame, out_dir: Path, *, retry: bool = False) -> pd.DataFrame:
    dest = Path(out_dir)
    dest.mkdir(parents=True, exist_ok=True)
    require_unicode_font()
    img_col = "gpt_image_path_retry" if retry else "gpt_image_path"
    out_col = "bio_solution_png_path_retry" if retry else "bio_solution_png_path"
    _ensure_object_cols(df, img_col, out_col, "solution_with_image")
    for idx, row in df.iterrows():
        if not is_biology_row(row) or not is_diagram_yes(row.get("diagram_required")):
            continue
        diagram = normalize_field(row.get(img_col))
        solution = normalize_field(row.get("solution_with_image"))
        if not diagram or not Path(diagram).is_file() or not solution:
            continue
        png_path = dest / f"{batch_line_id(row, idx)}.png"
        png_path.write_bytes(render_bio_solution_png(solution, diagram))
        df.at[idx, out_col] = str(png_path.resolve())
    return df


def best_artifact(row) -> tuple[str, str]:
    if is_biology_row(row):
        retry = normalize_field(row.get("gpt_image_path_retry"))
        first = normalize_field(row.get("gpt_image_path"))
        path = retry or first
        return ("bio_png", path) if path else ("", "")
    retry_paths = load_pcm_diagram_png_paths(row.get("pcm_diagram_paths_retry"))
    first_paths = load_pcm_diagram_png_paths(row.get("pcm_diagram_paths"))
    paths = retry_paths or first_paths
    return ("pcm_png", paths[0] if paths else "")


def _write_parquet(df: pd.DataFrame, path: Path) -> Path:
    """Write parquet plus a sibling .csv so the table can be opened in Cursor."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    out = df.copy()
    for col in out.columns:
        if out[col].dtype == object:
            out[col] = out[col].map(lambda v: "" if v is None or (isinstance(v, float) and pd.isna(v)) else v)
            out[col] = out[col].astype(str)
    out.to_parquet(path, index=False)
    out.to_csv(path.with_suffix(".csv"), index=False)
    return path


def save_classifier_outputs(
    df: pd.DataFrame,
    csv_path: Path,
    *,
    by_id: dict[str, str] | None = None,
    slim_path: Path | None = None,
) -> Path:
    """Write pipeline CSV + full parquet + slim join parquet (gds_id ↔ Vertex JSONL id)."""
    csv_path = Path(csv_path)
    csv_path.parent.mkdir(parents=True, exist_ok=True)
    df.to_csv(csv_path, index=False)
    _write_parquet(df, csv_path.with_suffix(".parquet"))

    by_id = by_id or {}
    rows = []
    for idx, row in df.iterrows():
        vertex_key = lookup_batch_key(by_id, idx, row) if by_id else ""
        rows.append(
            {
                "gds_id": batch_line_id(row, idx),
                "question_id": normalize_field(row.get("question_id")),
                "version_id": normalize_field(row.get("version_id")),
                "batch_line_id": batch_line_id(row, idx),
                "vertex_jsonl_id": vertex_key or normalize_field(row.get("batch_line_id")),
                "subject": normalize_field(row.get("subject")),
                "stream": normalize_field(row.get("stream")),
                "question_img_url": pick(row, "static_image_url", "question_img_url"),
                "question_image_gcs_uri": normalize_field(row.get("question_image_gcs_uri")),
                "current_input_image_ocr": pick(row, "current_input_image_ocr"),
                "bot_response_solution": pick(row, "bot_response_solution"),
                "diagram_required": normalize_field(row.get("diagram_required")),
                "justification": normalize_field(row.get("justification")),
                "raw_model_text": by_id.get(vertex_key, "") if vertex_key else "",
            }
        )
    slim = pd.DataFrame(rows)
    dest = Path(slim_path) if slim_path else csv_path.with_name("classifier_output.parquet")
    return _write_parquet(slim, dest)


def build_output_final(df: pd.DataFrame, dest: Path) -> pd.DataFrame:
    rows = df.copy()
    rows["effective_verdict"] = rows.apply(effective_verdict, axis=1)
    rows["pipeline_status"] = rows.apply(pipeline_status, axis=1)
    arts = rows.apply(best_artifact, axis=1)
    rows["artifact_type"] = [a[0] for a in arts]
    rows["artifact_path"] = [a[1] for a in arts]
    dest = Path(dest)
    dest.parent.mkdir(parents=True, exist_ok=True)
    rows.to_csv(dest, index=False)
    return rows


def placement_audit(df: pd.DataFrame) -> pd.DataFrame:
    return audit_placement_dataframe(df)


def merge_placement_responses(
    df: pd.DataFrame,
    by_id: dict[str, str],
    *,
    gpt_image_path_column: str = "gpt_image_path",
) -> pd.DataFrame:
    """Merge batch placement text, then sanitize when normalized text differs from original."""
    _ensure_object_cols(
        df,
        "solution_with_image",
        PLACEMENT_SANITIZE_METHOD_COLUMN,
        PLACEMENT_SANITIZE_REASON_COLUMN,
    )
    summary: dict[str, int] = {}
    for idx, row in df.iterrows():
        if not row_ready_for_placement(row, gpt_image_path_column=gpt_image_path_column):
            continue
        llm_text = lookup_batch_text(by_id, idx, row)
        if not llm_text:
            continue
        original = pick(row, "bot_response_solution")
        diagram_count = expected_diagram_count(row, gpt_image_path_column=gpt_image_path_column)
        sanitized, meta = sanitize_placement(original, llm_text, diagram_count)
        method = str(meta.get("method") or "")
        df.at[idx, "solution_with_image"] = sanitized
        df.at[idx, PLACEMENT_SANITIZE_METHOD_COLUMN] = method
        df.at[idx, PLACEMENT_SANITIZE_REASON_COLUMN] = normalize_field(meta.get("reason"))
        summary[method] = summary.get(method, 0) + 1
    if summary:
        print(f"[placement sanitize] {summary}", flush=True)
    return df


def sanitize_existing_placements(
    df: pd.DataFrame,
    *,
    gpt_image_path_column: str = "gpt_image_path",
) -> tuple[pd.DataFrame, dict[str, int]]:
    """Re-run sanitize on rows that already have solution_with_image (no new batch call)."""
    _ensure_object_cols(
        df,
        "solution_with_image",
        PLACEMENT_SANITIZE_METHOD_COLUMN,
        PLACEMENT_SANITIZE_REASON_COLUMN,
    )
    summary = {
        "eligible": 0,
        "verbatim_ok": 0,
        "sanitized": 0,
        "still_mismatch": 0,
    }
    for idx, row in df.iterrows():
        if not row_ready_for_placement(row, gpt_image_path_column=gpt_image_path_column):
            continue
        summary["eligible"] += 1
        original = pick(row, "bot_response_solution")
        current = normalize_field(row.get("solution_with_image"))
        diagram_count = expected_diagram_count(row, gpt_image_path_column=gpt_image_path_column)
        sanitized, meta = sanitize_placement(original, current, diagram_count)
        method = str(meta.get("method") or "")
        if method == "verbatim_ok":
            summary["verbatim_ok"] += 1
        else:
            summary["sanitized"] += 1
            df.at[idx, "solution_with_image"] = sanitized
        df.at[idx, PLACEMENT_SANITIZE_METHOD_COLUMN] = method
        df.at[idx, PLACEMENT_SANITIZE_REASON_COLUMN] = normalize_field(meta.get("reason"))
        if not placement_text_matches_original(original, df.at[idx, "solution_with_image"]):
            summary["still_mismatch"] += 1
    return df, summary


def placement_text_mismatch_report(
    df: pd.DataFrame,
    *,
    gpt_image_path_column: str = "gpt_image_path",
) -> pd.DataFrame:
    rows = []
    for idx, row in df.iterrows():
        if not row_ready_for_placement(row, gpt_image_path_column=gpt_image_path_column):
            continue
        original = pick(row, "bot_response_solution")
        current = normalize_field(row.get("solution_with_image"))
        if not original or not current:
            continue
        if placement_text_matches_original(original, current):
            continue
        rows.append(
            {
                "row_index": int(idx),
                "batch_line_id": batch_line_id(row, idx),
                "subject": normalize_field(row.get("subject")),
                "placement_sanitize_method": normalize_field(row.get(PLACEMENT_SANITIZE_METHOD_COLUMN)),
                "mismatch_line": first_mismatch_line(original, current),
            }
        )
    return pd.DataFrame(rows)
