"""Full-cohort Eng_final: every ingested identity + empty delivery for non-shipped rows."""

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

from pathlib import Path

import pandas as pd

from gds_schema import normalize_field, question_id_of, version_id_of
from wave_campaign import PROD_ROOT, PRODUCT_COMPLETE_CENSUS_CSV
from wave_delivery_export import DELIVERY_COLUMNS, _safe_token

COMPLETE_PREFIX = "Complete_Eng_final_image_"


def _product_slug(product: str) -> str:
    return _safe_token(product or "unknown", max_len=32) or "unknown"


def complete_eng_final_basename(row_count: int, wave_id: str, product: str) -> str:
    """``Complete_Eng_final_image_{count}_{wave}_{product}`` (no timestamp)."""
    wave_part = _safe_token(wave_id.replace("-", "_"), max_len=16) or "wave"
    if row_count >= 1000 and row_count % 1000 == 0:
        count_part = f"{row_count // 1000}k"
    else:
        count_part = str(row_count)
    return f"{COMPLETE_PREFIX}{count_part}_{wave_part}_{_product_slug(product)}"


def resolve_census_path(
    product: str,
    wdir: Path,
    *,
    census_path: Path | None = None,
    wave_only: bool = False,
) -> Path:
    """``output_final.csv`` unless product has a full cohort CSV or ``--census`` override."""
    if census_path is not None:
        return Path(census_path)
    if wave_only:
        return Path(wdir) / "output_final.csv"
    rel = PRODUCT_COMPLETE_CENSUS_CSV.get((product or "").strip().lower())
    if rel:
        full = PROD_ROOT / rel
        if full.is_file():
            return full
    return Path(wdir) / "output_final.csv"


def load_census_from_output_final(path: Path) -> pd.DataFrame:
    """One row per (question_id, version_id) from a census CSV (``output_final`` or offline list)."""
    path = Path(path)
    if not path.is_file():
        raise FileNotFoundError(f"census not found: {path}")
    df = pd.read_csv(path, low_memory=False)
    if df.empty:
        return pd.DataFrame(columns=list(DELIVERY_COLUMNS))
    rows: list[dict[str, str]] = []
    seen: set[tuple[str, str]] = set()
    for _, row in df.iterrows():
        q = question_id_of(row)
        v = version_id_of(row)
        if not q or not v:
            continue
        key = (q, v)
        if key in seen:
            continue
        seen.add(key)
        rows.append(
            {
                "question_id": q,
                "version_id": v,
                "stream": normalize_field(row.get("stream")),
            }
        )
    return pd.DataFrame(rows, columns=list(DELIVERY_COLUMNS))


def load_shipped_eng_final(wdir: Path, *, eng_final_path: Path | None = None) -> pd.DataFrame:
    """Union all ``Eng_final_image_*.parquet`` in ``wdir`` (excludes ``Complete_*``)."""
    wdir = Path(wdir)
    paths: list[Path] = []
    if eng_final_path is not None:
        paths = [Path(eng_final_path)]
    else:
        paths = sorted(
            p
            for p in wdir.glob("Eng_final_image_*.parquet")
            if p.is_file() and not p.name.startswith(COMPLETE_PREFIX)
        )
    if not paths:
        return pd.DataFrame(columns=list(DELIVERY_COLUMNS))
    frames: list[pd.DataFrame] = []
    for p in paths:
        part = pd.read_parquet(p)
        for c in DELIVERY_COLUMNS:
            if c not in part.columns:
                part[c] = ""
        frames.append(part[list(DELIVERY_COLUMNS)].copy())
    shipped = pd.concat(frames, ignore_index=True)
    shipped["question_id"] = shipped["question_id"].map(normalize_field)
    shipped["version_id"] = shipped["version_id"].map(normalize_field)
    return shipped.drop_duplicates(subset=["question_id", "version_id"], keep="last")


def build_complete_eng_final(census: pd.DataFrame, shipped: pd.DataFrame) -> pd.DataFrame:
    """Left join census onto shipped delivery; non-shipped rows get empty text/map fields."""
    if census.empty:
        return pd.DataFrame(columns=list(DELIVERY_COLUMNS))
    base = census[["question_id", "version_id", "stream"]].copy()
    base["question_id"] = base["question_id"].map(normalize_field)
    base["version_id"] = base["version_id"].map(normalize_field)
    base["stream"] = base["stream"].map(normalize_field)
    if shipped.empty:
        out = base.copy()
        out["llm_solution_text_with_images"] = ""
        out["inline_image_content_ids"] = ""
        return out[list(DELIVERY_COLUMNS)]

    ship = shipped[list(DELIVERY_COLUMNS)].copy()
    ship["question_id"] = ship["question_id"].map(normalize_field)
    ship["version_id"] = ship["version_id"].map(normalize_field)
    delivery = ship[
        ["question_id", "version_id", "llm_solution_text_with_images", "inline_image_content_ids"]
    ]
    merged = base.merge(delivery, on=["question_id", "version_id"], how="left")
    merged["llm_solution_text_with_images"] = merged["llm_solution_text_with_images"].fillna("").astype(str)
    merged["inline_image_content_ids"] = merged["inline_image_content_ids"].fillna("").astype(str)
    return merged[list(DELIVERY_COLUMNS)]


def prune_stale_complete_exports(wdir: Path, keep_base: str) -> int:
    removed = 0
    for pattern in (f"{COMPLETE_PREFIX}*.csv", f"{COMPLETE_PREFIX}*.parquet"):
        for path in Path(wdir).glob(pattern):
            if path.stem == keep_base:
                continue
            path.unlink()
            removed += 1
    if removed:
        print(f"complete eng_final: pruned {removed} stale file(s) in {Path(wdir).name}")
    return removed


def write_complete_eng_final_export(
    wdir: Path,
    wave_id: str,
    product: str,
    *,
    census_path: Path | None = None,
    eng_final_path: Path | None = None,
    wave_only_census: bool = False,
) -> list[Path]:
    """Write ``Complete_Eng_final_image_*`` csv+parquet for full ingest cohort."""
    wdir = Path(wdir)
    census_file = resolve_census_path(
        product, wdir, census_path=census_path, wave_only=wave_only_census
    )
    census = load_census_from_output_final(census_file)
    shipped = load_shipped_eng_final(wdir, eng_final_path=eng_final_path)
    complete = build_complete_eng_final(census, shipped)
    base = complete_eng_final_basename(len(complete), wave_id, product)
    csv_path = wdir / f"{base}.csv"
    parquet_path = wdir / f"{base}.parquet"
    complete.to_csv(csv_path, index=False)
    complete.to_parquet(parquet_path, index=False)
    n_shipped = 0
    if not shipped.empty:
        keys = set(zip(shipped["question_id"], shipped["version_id"]))
        n_shipped = sum(
            1
            for _, r in complete.iterrows()
            if (r["question_id"], r["version_id"]) in keys
            and normalize_field(r["llm_solution_text_with_images"])
        )
    prune_stale_complete_exports(wdir, base)
    print(f"complete eng_final census: {census_file}", flush=True)
    print(
        f"wrote {parquet_path.name} ({len(complete)} census rows, {n_shipped} with delivery text)",
        flush=True,
    )
    print(f"wrote {csv_path.name}", flush=True)
    return [csv_path, parquet_path]


def main() -> int:
    import argparse
    import os
    import sys

    from wave_campaign import resolve_product
    from wave_io import wave_dir

    PROD_ROOT = _repo_root.REPO_ROOT
    if str(PROD_ROOT) not in sys.path:
        sys.path.insert(0, str(PROD_ROOT))

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--wave", required=True)
    parser.add_argument("--product", default=os.environ.get("SVG_PIPELINE_PRODUCT", "jee_mains"))
    parser.add_argument(
        "--census",
        type=Path,
        default=None,
        help="census CSV override (default: product cohort or <wave>/output_final.csv)",
    )
    parser.add_argument("--eng-final", type=Path, default=None, help="single Eng_final parquet (default: all shards)")
    parser.add_argument(
        "--wave-only-census",
        action="store_true",
        help="use only <wave>/output_final.csv (skip product full-cohort CSV)",
    )
    args = parser.parse_args()
    product = resolve_product(args.product)
    wdir = wave_dir(PROD_ROOT, args.wave.strip(), product=product)
    write_complete_eng_final_export(
        wdir,
        args.wave.strip(),
        product,
        census_path=args.census,
        eng_final_path=args.eng_final,
        wave_only_census=bool(args.wave_only_census),
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
