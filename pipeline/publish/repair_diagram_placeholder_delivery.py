"""Fix malformed <diagram_n> tokens and inject LMM URLs into working + Eng_final."""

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
import re
import sys
from pathlib import Path

import pandas as pd

PROD_ROOT = _repo_root.REPO_ROOT
if str(PROD_ROOT) not in sys.path:
    sys.path.insert(0, str(PROD_ROOT))

from gds_schema import normalize_field, question_id_of, version_id_of
from lmm_uploader import collect_row_lmm_png_urls, solution_with_diagram_urls
from sanity_checks_in_each_WAVE.wave_sanity import latest_eng_final_csv
from solution_png_export import DIAGRAM_PLACEHOLDER_RE, diagram_placeholder_issues
from wave_delivery_export import LMM_UPLOAD_OK, delivery_row_from_merged, lmm_urls_in_solution_text
from wave_io import load_working, working_path
from wave_campaign import waves_root_dir


def _text_needs_diagram_repair(text: str) -> bool:
    """True when solution text still has diagram placeholder tokens to replace with LMM URL."""
    raw = normalize_field(text)
    if not raw:
        return False
    if DIAGRAM_PLACEHOLDER_RE.search(raw):
        return True
    if diagram_placeholder_issues(raw, expected_count=None):
        return True
    if re.search(r"<\s*diagram_\d+", raw, re.IGNORECASE):
        return True
    return False


def _eng_delivery_looks_ok(eng_text: str) -> bool:
    t = normalize_field(eng_text)
    return bool(t) and not _text_needs_diagram_repair(t) and bool(lmm_urls_in_solution_text(t))


def _load_eng_by_key(wdir: Path) -> dict[tuple[str, str], pd.Series]:
    eng_path = latest_eng_final_csv(wdir)
    if eng_path is None or not eng_path.is_file():
        return {}
    parquet_path = eng_path.with_suffix(".parquet")
    if parquet_path.is_file():
        eng = pd.read_parquet(parquet_path)
    else:
        eng = pd.read_csv(eng_path, low_memory=False)
    eng["_q"] = eng["question_id"].map(normalize_field)
    eng["_v"] = eng["version_id"].map(normalize_field)
    return {(r["_q"], r["_v"]): r for _, r in eng.iterrows()}


def _row_needs_working_repair(row, *, eng_text: str = "") -> bool:
    png_urls = collect_row_lmm_png_urls(row)
    if not png_urls:
        png = normalize_field(row.get("lmm_diagram_png_url"))
        if not png.startswith("http"):
            return False
        png_urls = [png]
    lmm_st = normalize_field(row.get("lmm_upload_status"))
    if lmm_st not in LMM_UPLOAD_OK:
        return False
    working_bad = False
    for col in ("solution_final", "solution_with_image"):
        if _text_needs_diagram_repair(normalize_field(row.get(col))):
            working_bad = True
            break
    if not working_bad:
        return False
    if _eng_delivery_looks_ok(eng_text):
        return False
    return True


def _eng_row_needs_patch(wrow: pd.Series, erow: pd.Series | None) -> bool:
    if erow is None:
        return False
    if not collect_row_lmm_png_urls(wrow):
        return False
    actual = normalize_field(erow.get("llm_solution_text_with_images"))
    if _text_needs_diagram_repair(actual):
        return True
    delivery = delivery_row_from_merged(wrow)
    expected = normalize_field(delivery.get("llm_solution_text_with_images"))
    expected_inline = normalize_field(delivery.get("inline_image_content_ids"))
    actual_inline = normalize_field(erow.get("inline_image_content_ids"))
    if expected and actual != expected:
        return True
    if expected_inline and actual_inline != expected_inline:
        return True
    return False


def repair_working_row(row) -> dict | None:
    urls = collect_row_lmm_png_urls(row)
    if not urls:
        return None
    out = dict(row)
    changed = False
    for col in ("solution_with_image", "solution_final"):
        text = normalize_field(out.get(col))
        if not text:
            continue
        fixed = solution_with_diagram_urls(text, urls)
        if fixed != text:
            out[col] = fixed
            changed = True
    if not changed:
        return None
    return out


def repair_working_parquet(
    wdir: Path,
    *,
    dry_run: bool = False,
    eng_by: dict[tuple[str, str], pd.Series] | None = None,
) -> list[tuple[str, str]]:
    wdir = Path(wdir)
    data = load_working(wdir)
    if eng_by is None:
        eng_by = _load_eng_by_key(wdir)
    repaired: list[tuple[str, str]] = []
    updates: dict[int, dict] = {}

    for idx, row in data.iterrows():
        q = normalize_field(question_id_of(row))
        v = normalize_field(version_id_of(row))
        eng_text = ""
        if q and v:
            er = eng_by.get((q, v))
            if er is not None:
                eng_text = normalize_field(er.get("llm_solution_text_with_images"))
        if not _row_needs_working_repair(row, eng_text=eng_text):
            continue
        patched = repair_working_row(row)
        if patched is None:
            continue
        repaired.append((q, v))
        updates[idx] = patched

    if not updates or dry_run:
        return repaired

    for idx, patched in updates.items():
        for key, val in patched.items():
            data.at[idx, key] = val
    data.to_parquet(working_path(wdir), index=False)
    return repaired


def patch_eng_final_for_identities(
    wdir: Path,
    data: pd.DataFrame,
    identities: set[tuple[str, str]],
    *,
    dry_run: bool = False,
) -> Path | None:
    if not identities:
        return None
    eng_path = latest_eng_final_csv(wdir)
    if eng_path is None or not eng_path.is_file():
        return None

    parquet_path = eng_path.with_suffix(".parquet")
    if parquet_path.is_file():
        eng = pd.read_parquet(parquet_path)
    else:
        eng = pd.read_csv(eng_path, low_memory=False)
    eng["_q"] = eng["question_id"].map(normalize_field)
    eng["_v"] = eng["version_id"].map(normalize_field)
    w_by: dict[tuple[str, str], pd.Series] = {}
    for _, row in data.iterrows():
        q = normalize_field(question_id_of(row))
        v = normalize_field(version_id_of(row))
        if q and v:
            w_by[(q, v)] = row

    n = 0
    for i, erow in eng.iterrows():
        key = (erow["_q"], erow["_v"])
        if key not in identities:
            continue
        wrow = w_by.get(key)
        if wrow is None:
            continue
        delivery = delivery_row_from_merged(wrow)
        for col in ("llm_solution_text_with_images", "inline_image_content_ids"):
            if col not in eng.columns:
                continue
            val = delivery.get(col, "")
            if eng[col].dtype != object:
                eng[col] = eng[col].astype(object)
            eng.at[i, col] = val
        n += 1

    if n == 0 or dry_run:
        return eng_path if n else None

    eng = eng.drop(columns=["_q", "_v"], errors="ignore")
    eng.to_csv(eng_path, index=False)
    eng.to_parquet(eng_path.with_suffix(".parquet"), index=False)
    return eng_path


def collect_eng_patch_identities(wdir: Path, data: pd.DataFrame) -> set[tuple[str, str]]:
    """Eng_final rows that still need delivery text / inline map aligned with working."""
    eng_by = _load_eng_by_key(wdir)
    if not eng_by:
        return set()
    w_by: dict[tuple[str, str], pd.Series] = {}
    for _, row in data.iterrows():
        q = normalize_field(question_id_of(row))
        v = normalize_field(version_id_of(row))
        if q and v:
            w_by[(q, v)] = row
    out: set[tuple[str, str]] = set()
    for key, erow in eng_by.items():
        wrow = w_by.get(key)
        if wrow is None:
            continue
        if _eng_row_needs_patch(wrow, erow):
            out.add(key)
    return out


def repair_wave(wdir: Path, *, dry_run: bool = False) -> tuple[list[tuple[str, str]], Path | None]:
    wdir = Path(wdir)
    eng_by = _load_eng_by_key(wdir)
    repaired_working = repair_working_parquet(wdir, dry_run=dry_run, eng_by=eng_by)
    if dry_run:
        eng_ids = collect_eng_patch_identities(wdir, load_working(wdir))
        return list(set(repaired_working) | eng_ids), None
    data = load_working(wdir)
    eng_ids = collect_eng_patch_identities(wdir, data)
    all_ids = set(repaired_working) | eng_ids
    eng_path = patch_eng_final_for_identities(wdir, data, all_ids, dry_run=False)
    return list(all_ids), eng_path


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Normalize diagram placeholders and inject LMM PNG URLs in working + latest Eng_final."
    )
    parser.add_argument("--wave", required=True)
    parser.add_argument("--root", type=Path, default=PROD_ROOT)
    parser.add_argument("--product", default="jee_mains", choices=["jee_mains", "pre_medical", "pncf"])
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args(argv)

    from wave_campaign import resolve_product, waves_root_dir

    wdir = waves_root_dir(args.root, resolve_product(args.product)) / args.wave.strip()
    repaired, eng_path = repair_wave(wdir, dry_run=args.dry_run)
    if not repaired:
        print("repair-diagram-delivery: nothing to fix")
        return 0
    print(f"repair-diagram-delivery: {len(repaired)} row(s):")
    for q, v in repaired[:10]:
        print(f"  {q}::{v}")
    if len(repaired) > 10:
        print(f"  ... and {len(repaired) - 10} more")
    if args.dry_run:
        print("(dry-run: working and Eng_final unchanged)")
        return 0
    if eng_path:
        print(f"  updated {eng_path}")
        print(f"  updated {eng_path.with_suffix('.parquet')}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
