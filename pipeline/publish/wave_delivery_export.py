"""Final per-wave delivery file after LMM (markdown images + inline content id map)."""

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
from datetime import datetime
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import pandas as pd

IST = ZoneInfo("Asia/Kolkata")

from gds_schema import normalize_field, question_id_of, version_id_of

LMM_UPLOAD_OK = frozenset({"uploaded", "uploaded_png_only", "ok"})

LMM_URL_RE = re.compile(
    r"https?://[^\s\)\]>]+",
    re.IGNORECASE,
)
LMM_MATERIAL_IN_URL_RE = re.compile(
    r"lmm-bucket[^/]+/([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})/",
    re.IGNORECASE,
)
MARKDOWN_IMAGE_RE = re.compile(r"!\[\]\((https?://[^)]+)\)")
# Placement glue: ``<diagram_1>Because`` → bare URL regex can capture ``.../original.pngBecause``.
_GLUED_PROSE_AFTER_ORIGINAL_PNG_RE = re.compile(
    r"^(https?://\S+?/original\.png)([A-Z][a-z]{1,12})(?:\)|(?=$))",
    re.IGNORECASE,
)

DELIVERY_COLUMNS = (
    "question_id",
    "version_id",
    "stream",
    "llm_solution_text_with_images",
    "inline_image_content_ids",
)


def _safe_token(value: str, *, max_len: int = 48) -> str:
    text = (value or "").strip().lower()
    if text.startswith("stream_"):
        text = text[7:]
    text = re.sub(r"[^a-z0-9]+", "_", text).strip("_")
    return (text or "unknown")[:max_len]


def ist_export_stamp(when: datetime | None = None) -> str:
    """IST date+time for delivery filenames: ``YYYYMMDD_HHMMSS``."""
    dt = when or datetime.now(IST)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=IST)
    else:
        dt = dt.astimezone(IST)
    return dt.strftime("%Y%m%d_%H%M%S")


def delivery_basename(
    row_count: int,
    wave_id: str,
    stream: str,
    ist_stamp: str,
) -> str:
    """``Eng_final_image_{count}_{wave}_{stream}_{ist}`` (no subject in name)."""
    if row_count >= 1000 and row_count % 1000 == 0:
        count_part = f"{row_count // 1000}k"
    else:
        count_part = str(row_count)
    wave_part = _safe_token(wave_id.replace("-", "_"), max_len=16) or "wave"
    stream_part = _safe_token(stream, max_len=32)
    time_part = re.sub(r"[^0-9_]+", "", ist_stamp) or ist_export_stamp()
    return f"Eng_final_image_{count_part}_{wave_part}_{stream_part}_{time_part}"


def sanitize_lmm_cdn_url(url: str) -> str:
    """Strip prose accidentally glued to ``.../original.png`` (lead-in word after placement)."""
    text = normalize_field(url).rstrip(".,;")
    if not text:
        return text
    match = _GLUED_PROSE_AFTER_ORIGINAL_PNG_RE.match(text)
    if match:
        return match.group(1)
    return text


def content_id_for_url(url: str, material_id: str) -> str:
    match = LMM_MATERIAL_IN_URL_RE.search(url or "")
    if match:
        return match.group(1)
    return normalize_field(material_id)


def lmm_urls_in_solution_text(solution: str) -> list[str]:
    """LMM CDN URLs that appear in solution prose (markdown or bare), in document order."""
    text = solution or ""
    spans: list[tuple[int, str]] = []

    for match in MARKDOWN_IMAGE_RE.finditer(text):
        url = sanitize_lmm_cdn_url(match.group(1).strip())
        if url and "lmm-bucket" in url.lower():
            spans.append((match.start(1), url))

    for match in LMM_URL_RE.finditer(text):
        url = sanitize_lmm_cdn_url(match.group(0).rstrip(".,;"))
        if "lmm-bucket" not in url.lower():
            continue
        start = match.start()
        prefix = text[max(0, start - 4) : start]
        if prefix == "![](":
            continue
        spans.append((start, url))

    spans.sort(key=lambda item: item[0])
    seen: list[str] = []
    for _, url in spans:
        if url not in seen:
            seen.append(url)
    return seen


def ordered_lmm_image_urls(
    solution: str,
    *,
    png_url: str,
    svg_url: str,
) -> list[str]:
    """URLs for inline_image_content_ids — must match images embedded in the solution text.

    Only URLs present in ``solution`` are indexed. If the text has no LMM URL but
    ``png_url`` is set (legacy bare placement), use that single PNG as a fallback.
    Secondary SVG URLs stored only on the row are not added unless they appear in text.
    """
    seen = lmm_urls_in_solution_text(solution)
    if seen:
        return seen
    png = normalize_field(png_url)
    if png.startswith("http"):
        return [png]
    return []


def build_inline_image_content_ids(urls: list[str], material_id: str) -> str:
    """JSON map index → {content_id, url} for Eng_final_image delivery."""
    mapping: dict[str, dict[str, str]] = {}
    for idx, url in enumerate(urls):
        text = sanitize_lmm_cdn_url(url)
        mapping[str(idx)] = {
            "content_id": content_id_for_url(text, material_id),
            "url": text,
        }
    return json.dumps(mapping, ensure_ascii=False)


def solution_with_markdown_images(solution: str) -> str:
    """Turn bare LMM CDN URLs into ``![](url)`` (idempotent)."""
    if not solution:
        return ""

    def repl(match: re.Match[str]) -> str:
        raw = match.group(0).rstrip(".,;")
        if "lmm-bucket" not in raw.lower():
            return match.group(0)
        start = match.start()
        prefix = solution[max(0, start - 4) : start]
        if prefix == "![](":
            return match.group(0)
        url = sanitize_lmm_cdn_url(raw)
        glued = raw[len(url) :].lstrip(")")
        lead_in = glued.split()[0] if glued and glued[0].isupper() else ""
        if lead_in:
            return f"![]({url}) {lead_in}"
        return f"![]({url})"

    return LMM_URL_RE.sub(repl, solution)


def delivery_row_from_merged(row) -> dict[str, Any]:
    material_id = normalize_field(row.get("material_id"))
    solution = normalize_field(row.get("solution_final")) or normalize_field(row.get("solution_with_image"))
    png_url = normalize_field(row.get("lmm_diagram_png_url"))
    svg_url = normalize_field(row.get("lmm_diagram_svg_url"))
    delivery_text = solution_with_markdown_images(solution)
    urls = lmm_urls_in_solution_text(delivery_text)
    if not urls:
        urls = ordered_lmm_image_urls(solution, png_url=png_url, svg_url=svg_url)
    return {
        "question_id": question_id_of(row),
        "version_id": version_id_of(row),
        "stream": normalize_field(row.get("stream")),
        "llm_solution_text_with_images": delivery_text,
        "inline_image_content_ids": build_inline_image_content_ids(urls, material_id),
    }


def lmm_ok_frame(merged: pd.DataFrame) -> pd.DataFrame:
    df = merged.copy()
    if "lmm_upload_status" in df.columns:
        df = df[df["lmm_upload_status"].astype(str).isin(LMM_UPLOAD_OK)]
    return df.reset_index(drop=True)


def _eng_final_keep_resolved(keep: list[Path]) -> set[Path]:
    """Always retain csv+parquet pairs when either sibling is in ``keep``."""
    keep_resolved: set[Path] = set()
    for raw in keep:
        path = Path(raw).resolve()
        keep_resolved.add(path)
        suffix = path.suffix.lower()
        if suffix == ".csv":
            keep_resolved.add(path.with_suffix(".parquet").resolve())
        elif suffix == ".parquet":
            keep_resolved.add(path.with_suffix(".csv").resolve())
    return keep_resolved


def repair_missing_eng_final_parquets(wdir: Path) -> int:
    """Write ``.parquet`` for any ``Eng_final_image_*.csv`` missing a sibling parquet."""
    wdir = Path(wdir)
    if not wdir.is_dir():
        return 0
    repaired = 0
    for csv_path in sorted(wdir.glob("Eng_final_image_*.csv")):
        parquet_path = csv_path.with_suffix(".parquet")
        if parquet_path.is_file():
            continue
        df = pd.read_csv(csv_path, low_memory=False)
        df.to_parquet(parquet_path, index=False)
        print(f"delivery export: backfilled parquet {parquet_path.name} ({len(df)} rows)")
        repaired += 1
    return repaired


def prune_stale_eng_final_exports(wdir: Path, keep: list[Path]) -> int:
    """Remove older ``Eng_final_image_*`` csv/parquet in ``wdir`` (same wave folder only).

    Keeps paths in ``keep`` (resolved). Set env ``LMM_KEEP_OLD_ENG_FINAL_EXPORTS=1`` to skip.
    """
    if os.environ.get("LMM_KEEP_OLD_ENG_FINAL_EXPORTS", "").strip() in {"1", "true", "yes"}:
        return 0
    wdir = Path(wdir)
    keep_resolved = _eng_final_keep_resolved(keep)
    removed = 0
    for pattern in ("Eng_final_image_*.csv", "Eng_final_image_*.parquet"):
        for path in wdir.glob(pattern):
            if not path.is_file():
                continue
            if path.resolve() in keep_resolved:
                continue
            path.unlink()
            removed += 1
    if removed:
        print(f"delivery export: pruned {removed} stale Eng_final_image file(s) in {wdir.name}")
    return removed


def write_wave_delivery_exports(
    wdir: Path,
    merged: pd.DataFrame,
    wave_id: str,
    *,
    ist_stamp: str | None = None,
) -> list[Path]:
    """One ``Eng_final_image_*`` file per stream (all subjects) for LMM-successful rows."""
    wdir = Path(wdir)
    ok = lmm_ok_frame(merged)
    if ok.empty:
        print("delivery export: no LMM-ok rows to write")
        return []

    stamp = ist_stamp or ist_export_stamp()
    ok = ok.copy()
    ok["_stream"] = ok["stream"].fillna("").astype(str) if "stream" in ok.columns else ""

    written: list[Path] = []
    for _stream, group in ok.groupby("_stream", sort=False):
        rows = [delivery_row_from_merged(row) for _, row in group.iterrows()]
        part = pd.DataFrame(rows, columns=list(DELIVERY_COLUMNS))
        base = delivery_basename(len(part), wave_id, _stream, stamp)
        csv_path = wdir / f"{base}.csv"
        parquet_path = wdir / f"{base}.parquet"
        part.to_csv(csv_path, index=False)
        try:
            part.to_parquet(parquet_path, index=False)
        except Exception as exc:
            raise RuntimeError(f"Eng_final parquet write failed for {parquet_path}: {exc}") from exc
        if not parquet_path.is_file():
            raise RuntimeError(f"Eng_final parquet missing after write: {parquet_path}")
        written.extend([csv_path, parquet_path])
        print(f"wrote {csv_path} ({len(part)} rows)")
        print(f"wrote {parquet_path}")
    repair_missing_eng_final_parquets(wdir)
    prune_stale_eng_final_exports(wdir, written)
    return written
