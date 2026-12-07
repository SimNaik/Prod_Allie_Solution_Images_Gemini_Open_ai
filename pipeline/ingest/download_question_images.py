"""Download question images from CSV URLs to images/question_images/ for Streamlit."""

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
import sys
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from urllib.parse import quote, urlparse, urlunparse

import pandas as pd

PROD_ROOT = _repo_root.REPO_ROOT
if str(PROD_ROOT) not in sys.path:
    sys.path.insert(0, str(PROD_ROOT))

from diagram_classifier import fetch_image_bytes, guess_mime_type  # noqa: E402
from gds_schema import batch_line_id, normalize_field  # noqa: E402

DEFAULT_ROOT = _repo_root.REPO_ROOT
DEFAULT_CSV = DEFAULT_ROOT / "SVG-DATA_GDS_479_pipeline.csv"
FALLBACK_CSV = DEFAULT_ROOT / "SVG-DATA_GDS_479.csv"
QUESTION_IMAGE_DIR = DEFAULT_ROOT / "images" / "question_images"

URL_COLUMNS = (
    "static_image_url",
    "current_input_image_url",
    "static_image_url_1",
    "image_url",
    "question_img_url",
)


def encode_image_url(url: str) -> str:
    """Quote the object path for urllib.

    S3 keys here often contain spaces and sometimes ``#`` (e.g. MEASUREMENT_#_01.jpg).
    urlparse treats ``#`` as a fragment, so the downloader never sends the rest of the
    key and S3 returns 403. Fold the fragment back into the path and encode ``#`` as %23.
    """
    url = normalize_field(url)
    if not url:
        return ""
    parsed = urlparse(url)
    path = parsed.path
    if parsed.fragment:
        path = f"{path}#{parsed.fragment}"
    safe_path = quote(path, safe="/%")
    return urlunparse((parsed.scheme, parsed.netloc, safe_path, parsed.params, parsed.query, ""))


def pick_question_image_url(row) -> str:
    for col in URL_COLUMNS:
        if col not in row.index:
            continue
        url = normalize_field(row.get(col))
        if url:
            return url
    return ""


def ext_for_mime(mime_type: str) -> str:
    mime = (mime_type or "").lower()
    if mime == "image/png":
        return ".png"
    if mime == "image/webp":
        return ".webp"
    if mime == "image/gif":
        return ".gif"
    return ".jpg"


def existing_question_image_path(output_dir: Path, row_label: str) -> str:
    for ext in (".png", ".jpg", ".jpeg", ".webp"):
        candidate = output_dir / f"{row_label}{ext}"
        if candidate.is_file():
            return str(candidate)
    return ""


def download_question_image(url: str, dest_path: Path, timeout: int = 30) -> tuple[bool, str]:
    encoded_url = encode_image_url(url)
    if not encoded_url:
        return False, "missing URL"

    image_bytes, mime_type = fetch_image_bytes(encoded_url, timeout=timeout)
    if not image_bytes:
        # Fallback without lru_cache side effects on failed encoded URL attempts.
        try:
            request = urllib.request.Request(
                encoded_url,
                headers={"User-Agent": "Mozilla/5.0"},
            )
            with urllib.request.urlopen(request, timeout=timeout) as response:
                image_bytes = response.read()
                mime_type = guess_mime_type(encoded_url, response.headers.get("Content-Type"))
        except Exception as exc:
            return False, str(exc)

    ext = ext_for_mime(mime_type)
    if dest_path.suffix.lower() != ext:
        dest_path = dest_path.with_suffix(ext)
    dest_path.parent.mkdir(parents=True, exist_ok=True)
    dest_path.write_bytes(image_bytes)
    return True, str(dest_path)


def download_question_images(
    csv_path: Path,
    *,
    output_dir: Path = QUESTION_IMAGE_DIR,
    workers: int = 8,
    skip_existing: bool = True,
    max_rows: int | None = None,
    update_csv: bool = True,
) -> dict:
    csv_path = Path(csv_path)
    output_dir = Path(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)

    full_df = pd.read_csv(csv_path)
    for col in ("question_image_path", "image_local_path"):
        if col not in full_df.columns:
            full_df[col] = pd.Series([""] * len(full_df), dtype="object")
        else:
            full_df[col] = full_df[col].astype("object")

    df = full_df.head(max_rows).copy() if max_rows is not None else full_df.copy()

    tasks: list[tuple[int, str, str]] = []
    skipped_existing = 0
    for idx, row in df.iterrows():
        row_label = batch_line_id(row, idx)
        url = pick_question_image_url(row)
        if not url:
            continue

        existing = existing_question_image_path(output_dir, row_label)
        if skip_existing and existing:
            df.at[idx, "question_image_path"] = existing
            df.at[idx, "image_local_path"] = existing
            skipped_existing += 1
            continue

        tasks.append((idx, row_label, url))

    saved = 0
    errors: list[tuple[int, str]] = []
    total_work = skipped_existing + len(tasks)
    try:
        from wave_io import write_step_progress

        write_step_progress(
            step="images",
            phase="download",
            done=skipped_existing,
            total=max(total_work, 1),
            extra=f"skip_existing={skipped_existing}",
        )
    except Exception:
        write_step_progress = None  # type: ignore

    def _worker(task: tuple[int, str, str]) -> tuple[int, str, str | None, str | None]:
        idx, row_label, url = task
        dest = output_dir / f"{row_label}.png"
        ok, result = download_question_image(url, dest)
        if ok:
            return idx, row_label, result, None
        return idx, row_label, None, result

    with ThreadPoolExecutor(max_workers=max(1, workers)) as executor:
        futures = {executor.submit(_worker, task): task for task in tasks}
        for future in as_completed(futures):
            idx, row_label, path, err = future.result()
            if path:
                df.at[idx, "question_image_path"] = path
                df.at[idx, "image_local_path"] = path
                saved += 1
            else:
                errors.append((idx, err or "download failed"))
            done_n = skipped_existing + saved + len(errors)
            if write_step_progress and (done_n == total_work or done_n % 50 == 0):
                try:
                    write_step_progress(
                        step="images",
                        phase="download",
                        done=done_n,
                        total=max(total_work, 1),
                    )
                except Exception:
                    pass

    if update_csv:
        if max_rows is not None:
            for col in ("question_image_path", "image_local_path"):
                if col not in full_df.columns:
                    full_df[col] = pd.Series([""] * len(full_df), dtype="object")
                for idx in df.index:
                    full_df.at[idx, col] = df.at[idx, col]
            full_df.to_csv(csv_path, index=False)
        else:
            df.to_csv(csv_path, index=False)

    manifest_path = output_dir.parent / "question_images_manifest.csv"
    manifest = df.loc[
        df["question_image_path"].fillna("").astype(str).str.strip() != "",
        ["question_image_path"],
    ].copy()
    manifest.insert(0, "row_index", manifest.index)
    if "static_image_url" in df.columns:
        manifest["static_image_url"] = df.loc[manifest.index, "static_image_url"].values
    manifest.to_csv(manifest_path, index=False)

    return {
        "csv_path": str(csv_path),
        "output_dir": str(output_dir),
        "manifest_path": str(manifest_path),
        "total_rows": len(df),
        "saved": saved,
        "skipped_existing": skipped_existing,
        "errors": errors[:20],
        "error_count": len(errors),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Download question images for Streamlit preview.")
    parser.add_argument("--csv", type=Path, default=DEFAULT_CSV)
    parser.add_argument("--output-dir", type=Path, default=QUESTION_IMAGE_DIR)
    parser.add_argument("--workers", type=int, default=8)
    parser.add_argument("--max-rows", type=int, default=None)
    parser.add_argument("--force", action="store_true", help="Re-download even if file exists")
    parser.add_argument("--no-update-csv", action="store_true")
    args = parser.parse_args()

    csv_path = args.csv
    if not csv_path.is_file():
        csv_path = FALLBACK_CSV
    if csv_path == DEFAULT_CSV and csv_path.is_file():
        try:
            if len(pd.read_csv(csv_path)) < 10:
                csv_path = FALLBACK_CSV
        except Exception:
            csv_path = FALLBACK_CSV

    summary = download_question_images(
        csv_path,
        output_dir=args.output_dir,
        workers=args.workers,
        skip_existing=not args.force,
        max_rows=args.max_rows,
        update_csv=not args.no_update_csv,
    )
    print(f"CSV: {summary['csv_path']}")
    print(f"Saved: {summary['saved']} | skipped existing: {summary['skipped_existing']} | errors: {summary['error_count']}")
    print(f"Output dir: {summary['output_dir']}")
    print(f"Manifest: {summary['manifest_path']}")
    if summary["errors"]:
        print("Sample errors:")
        for idx, err in summary["errors"][:5]:
            print(f"  row {idx}: {err}")


if __name__ == "__main__":
    main()
