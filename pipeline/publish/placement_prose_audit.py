"""After placement, before judge: flag rows where placement changed bot prose (not just diagram slots)."""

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

import pandas as pd

PROD_ROOT = _repo_root.REPO_ROOT
if str(PROD_ROOT) not in sys.path:
    sys.path.insert(0, str(PROD_ROOT))

from gds_schema import is_diagram_yes, normalize_field, question_id_of, version_id_of
from sanity_checks_in_each_WAVE.solution_compare import normalize_solution_prose
from solution_placement import is_pcm_row
from wave_io import load_working
from wave_campaign import waves_root_dir

DRIFT_CSV = "placement_prose_drift.csv"


def audit_placement_prose_drift(
    wdir: Path,
    *,
    only_placement_ok: bool = True,
) -> pd.DataFrame:
    """Rows where ``solution_with_image`` prose ≠ ``bot_response_solution`` (images/slots stripped)."""
    wdir = Path(wdir)
    data = load_working(wdir)
    rows: list[dict] = []

    for _, row in data.iterrows():
        if not is_diagram_yes(row.get("diagram_required")):
            continue
        if only_placement_ok:
            st = normalize_field(row.get("placement_batch_status"))
            if st and st not in ("ok", ""):
                continue
        if not is_pcm_row(row) and normalize_field(row.get("subject")).lower() != "biology":
            continue

        bot = normalize_solution_prose(row.get("bot_response_solution"))
        placed = normalize_solution_prose(row.get("solution_with_image"))
        if not bot or not placed or bot == placed:
            continue

        bot_raw = normalize_field(row.get("bot_response_solution"))
        placed_raw = normalize_field(row.get("solution_with_image"))
        rows.append(
            {
                "question_id": question_id_of(row),
                "version_id": version_id_of(row),
                "subject": normalize_field(row.get("subject")),
                "bot_len": len(bot_raw),
                "placed_len": len(placed_raw),
                "bot_tail": bot_raw[-80:].replace("\n", "\\n"),
                "placed_tail": placed_raw[-80:].replace("\n", "\\n"),
            }
        )
    return pd.DataFrame(rows)


def write_placement_prose_audit(wdir: Path, *, only_placement_ok: bool = True) -> Path | None:
    wdir = Path(wdir)
    df = audit_placement_prose_drift(wdir, only_placement_ok=only_placement_ok)
    out = wdir / DRIFT_CSV
    if df.empty:
        if out.is_file():
            out.unlink()
        return None
    df.to_csv(out, index=False)
    return out


def print_placement_prose_summary(wdir: Path, df: pd.DataFrame) -> None:
    wave = Path(wdir).name
    if df.empty:
        print(
            f"[placement-prose-audit] {wave}: placement did not change bot prose "
            "(diagram-yes PCM/Bio rows with placement ok)",
            flush=True,
        )
        return
    print(
        f"[placement-prose-audit] {wave}: {len(df)} row(s) where placement edited prose "
        f"(review before judge; see {DRIFT_CSV})",
        flush=True,
    )
    for _, r in df.head(5).iterrows():
        print(f"  • {r['question_id']}::{r['version_id']}", flush=True)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Audit bot vs solution_with_image prose after placement (before judge)."
    )
    parser.add_argument("--wave", required=True)
    parser.add_argument("--root", type=Path, default=PROD_ROOT)
    parser.add_argument("--product", default="jee_mains", choices=["jee_mains", "pre_medical", "pncf"])
    parser.add_argument("--include-failed-placement", action="store_true")
    args = parser.parse_args(argv)

    from wave_campaign import resolve_product, waves_root_dir

    wdir = waves_root_dir(args.root, resolve_product(args.product)) / args.wave.strip()
    df = audit_placement_prose_drift(wdir, only_placement_ok=not args.include_failed_placement)
    print_placement_prose_summary(wdir, df)
    write_placement_prose_audit(wdir, only_placement_ok=not args.include_failed_placement)
    return 1 if len(df) else 0


if __name__ == "__main__":
    raise SystemExit(main())
