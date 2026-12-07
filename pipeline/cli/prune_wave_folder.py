#!/usr/bin/env python3
"""Remove regenerable / backup clutter under waves/w00N (post-LMM handoff).

Default (--apply): safe deletes only. Use --aggressive for batch_jobs/ + images/ (large).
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
import sys
from pathlib import Path

PROD = _repo_root.REPO_ROOT

from wave_campaign import waves_root_dir  # noqa: E402


def _wave_dirs(waves: list[str]) -> list[Path]:
    root = waves_root_dir(PROD)
    if waves:
        return [root / w for w in waves]
    return sorted(p for p in root.iterdir() if p.is_dir() and p.name.startswith("w"))


def prune_extra_eng_final_exports(wdir: Path) -> int:
    """If multiple ``Eng_final_image_*`` exports exist, keep newest csv+parquet only."""
    from wave_delivery_export import prune_stale_eng_final_exports

    wdir = Path(wdir)
    csvs = [
        p
        for p in wdir.glob("Eng_final_image_*.csv")
        if p.is_file() and ".bak." not in p.name
    ]
    if len(csvs) <= 1:
        return 0
    latest = max(csvs, key=lambda p: p.stat().st_mtime)
    keep = [latest, latest.with_suffix(".parquet")]
    return prune_stale_eng_final_exports(wdir, keep)


def plan_removals(wdir: Path, *, aggressive: bool) -> list[Path]:
    wdir = Path(wdir)
    remove: list[Path] = []

    for p in wdir.glob("Eng_final_image_*.csv.bak.*"):
        remove.append(p)
    for p in wdir.glob("Eng_final_image_*.parquet.bak.*"):
        remove.append(p)
    for p in wdir.glob("working.parquet.bak.*"):
        remove.append(p)

    preview = wdir / "lmm_preview.html"
    if preview.is_file():
        remove.append(preview)

    slim_csv = wdir / "classifier_slim.csv"
    slim_pq = wdir / "classifier_slim.parquet"
    if slim_csv.is_file() and slim_pq.is_file():
        remove.append(slim_csv)

    img_work = wdir / "_images_work.csv"
    if img_work.is_file():
        remove.append(img_work)

    # Duplicate export: lmm_publish mirrors working after LMM (keep parquet + checkpoint)
    for name in ("lmm_publish.csv", "output_final.csv"):
        p = wdir / name
        pq = wdir / "lmm_publish.parquet"
        if p.is_file() and pq.is_file() and name == "lmm_publish.csv":
            remove.append(p)

    if aggressive:
        for sub in ("batch_jobs", "images"):
            d = wdir / sub
            if d.is_dir():
                remove.append(d)

    return remove


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description="Prune safe clutter from wave folders")
    p.add_argument("--waves", default="", help="Comma-separated w001,w002,... (default: all w*)")
    p.add_argument("--dry-run", action="store_true", help="List only")
    p.add_argument(
        "--aggressive",
        action="store_true",
        help="Also remove batch_jobs/ and images/ (GB per wave; GCS is source of truth if cleanup ran)",
    )
    p.add_argument("--apply", action="store_true", help="Delete files (default if neither dry-run)")
    args = p.parse_args(argv)

    dry = bool(args.dry_run) and not args.apply
    waves = [w.strip() for w in args.waves.split(",") if w.strip()]
    total_bytes = 0
    total_files = 0

    for wdir in _wave_dirs(waves):
        if not wdir.is_dir():
            continue
        if not dry:
            n_stale = prune_extra_eng_final_exports(wdir)
            if n_stale:
                print(f"{wdir.name}: pruned {n_stale} stale Eng_final export file(s)")
        paths = plan_removals(wdir, aggressive=bool(args.aggressive))
        if not paths:
            print(f"{wdir.name}: nothing to prune")
            continue
        wave_bytes = 0
        for path in paths:
            if path.is_file():
                wave_bytes += path.stat().st_size
            elif path.is_dir():
                wave_bytes += sum(f.stat().st_size for f in path.rglob("*") if f.is_file())
        print(f"{wdir.name}: {len(paths)} path(s), ~{wave_bytes / (1024**2):.1f} MiB")
        for path in sorted(paths, key=lambda x: str(x))[:20]:
            print(f"  {'[dry-run] ' if dry else ''}remove {path.relative_to(PROD)}")
        if len(paths) > 20:
            print(f"  ... and {len(paths) - 20} more")
        if not dry:
            for path in paths:
                if path.is_file():
                    path.unlink()
                elif path.is_dir():
                    import shutil

                    shutil.rmtree(path)
        total_bytes += wave_bytes
        total_files += len(paths)

    print(f"total: {total_files} path(s), ~{total_bytes / (1024**3):.2f} GiB")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
