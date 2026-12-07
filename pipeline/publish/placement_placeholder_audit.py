"""After placement: verify ``<diagram_n>`` tokens are well-formed on diagram-yes rows."""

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
from solution_placement import expected_diagram_count, is_pcm_row
from solution_png_export import DIAGRAM_PLACEHOLDER_RE, diagram_placeholder_issues
from wave_io import load_working
from wave_campaign import waves_root_dir

ISSUES_CSV = "placement_placeholder_issues.csv"


def audit_placement_placeholders(
    wdir: Path,
    *,
    only_placement_ok: bool = True,
) -> pd.DataFrame:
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

        swi = normalize_field(row.get("solution_with_image"))
        if not swi:
            swi = normalize_field(row.get("solution_final"))
        expected = expected_diagram_count(row)
        issues = diagram_placeholder_issues(swi, expected_count=expected)
        if not issues:
            continue
        rows.append(
            {
                "question_id": question_id_of(row),
                "version_id": version_id_of(row),
                "subject": normalize_field(row.get("subject")),
                "expected_diagram_placeholders": expected,
                "issues": "; ".join(issues),
                "placeholder_tokens": "|".join(m.group(0) for m in DIAGRAM_PLACEHOLDER_RE.finditer(swi)),
                "solution_tail": swi[-120:].replace("\n", "\\n"),
            }
        )
    return pd.DataFrame(rows)


def write_placement_placeholder_audit(wdir: Path, *, only_placement_ok: bool = True) -> Path | None:
    wdir = Path(wdir)
    df = audit_placement_placeholders(wdir, only_placement_ok=only_placement_ok)
    out = wdir / ISSUES_CSV
    if df.empty:
        if out.is_file():
            out.unlink()
        return None
    df.to_csv(out, index=False)
    return out


def print_placement_placeholder_summary(wdir: Path, df: pd.DataFrame) -> None:
    wave = Path(wdir).name
    if df.empty:
        print(f"[placement-placeholder-audit] {wave}: all diagram-yes rows have canonical <diagram_n> tokens")
        return
    print(
        f"[placement-placeholder-audit] {wave}: {len(df)} row(s) with placeholder issues "
        f"(see {ISSUES_CSV})",
        flush=True,
    )
    for _, r in df.head(5).iterrows():
        print(
            f"  • {r['question_id']}::{r['version_id']} — {r['issues']}",
            flush=True,
        )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Audit solution_with_image diagram placeholders after placement.")
    parser.add_argument("--wave", required=True)
    parser.add_argument("--root", type=Path, default=PROD_ROOT)
    parser.add_argument("--product", default="jee_mains", choices=["jee_mains", "pre_medical", "pncf"])
    parser.add_argument("--include-failed-placement", action="store_true")
    args = parser.parse_args(argv)

    from wave_campaign import resolve_product, waves_root_dir

    wdir = waves_root_dir(args.root, resolve_product(args.product)) / args.wave.strip()
    df = audit_placement_placeholders(wdir, only_placement_ok=not args.include_failed_placement)
    print_placement_placeholder_summary(wdir, df)
    out = write_placement_placeholder_audit(wdir, only_placement_ok=not args.include_failed_placement)
    if out:
        print(f"  wrote {out}", flush=True)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
