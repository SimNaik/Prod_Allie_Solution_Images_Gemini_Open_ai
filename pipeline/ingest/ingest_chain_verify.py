"""Detect cross-wave ingest overlap before expensive downstream steps."""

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

import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import pandas as pd

from gds_schema import parse_identity_key
from ingest_gates import audit_bot_solution_lmm_urls_frame, ingest_verify_fail_on_bot_lmm_urls
from wave_io import PROD_ROOT, validate_wave_id
from wave_campaign import waves_root_dir

DEFAULT_PLAN_PATH = waves_root_dir(PROD_ROOT) / "ingest_plan.json"

_EXTRA_AFTER_LAST = re.compile(
    r"after_id=(?P<after>[^;]*);\s*last=(?P<last>[^;]+)",
    re.IGNORECASE,
)


def compare_identity_keys(a: str, b: str) -> int:
    """Same ordering as ClickHouse ORDER BY question_id, version_id."""
    aq, av = parse_identity_key(a or "")
    bq, bv = parse_identity_key(b or "")
    if aq != bq:
        return -1 if aq < bq else 1
    if av != bv:
        return -1 if av < bv else 1
    return 0


def parse_ingest_run_extra(extra: str) -> tuple[str, str]:
    """Return (after_id, last) from ingest run_status extra field."""
    text = (extra or "").strip()
    if not text:
        return "", ""
    m = _EXTRA_AFTER_LAST.search(text)
    if not m:
        return "", ""
    return (m.group("after") or "").strip(), (m.group("last") or "").strip()


def load_ingest_cursors(waves_root: Path, wave_id: str) -> dict[str, str] | None:
    """Latest completed ingest row: after_id and last CH cursor."""
    rs = waves_root / wave_id / "run_status.csv"
    if not rs.is_file():
        return None
    df = pd.read_csv(rs)
    sub = df[(df["wave_id"] == wave_id) & (df["step"] == "ingest")].sort_values("t_start")
    sub = sub[sub["status"].astype(str).str.lower() == "ok"]
    if sub.empty:
        return None
    extra = sub.iloc[-1].get("extra")
    after_id, last = parse_ingest_run_extra(str(extra) if pd.notna(extra) else "")
    return {"after_id": after_id, "last": last}


def working_identity_keys(waves_root: Path, wave_id: str) -> set[str] | None:
    p = waves_root / wave_id / "working.parquet"
    if not p.is_file():
        return None
    df = pd.read_parquet(p, columns=["question_id", "version_id"])
    return {
        str(q).strip() + "__" + str(v).strip()
        for q, v in zip(df["question_id"], df["version_id"], strict=False)
    }


@dataclass
class CursorLinkIssue:
    prev_wave: str
    wave: str
    prev_last: str
    after_id: str
    kind: str  # overlap_risk | gap
    detail: str


@dataclass
class OverlapPair:
    wave_a: str
    wave_b: str
    count: int


@dataclass
class VerifyReport:
    wave_ids: list[str]
    cursor_issues: list[CursorLinkIssue] = field(default_factory=list)
    overlap_pairs: list[OverlapPair] = field(default_factory=list)
    duplicate_id_count: int = 0
    within_wave_dupes: dict[str, int] = field(default_factory=dict)
    missing_working: list[str] = field(default_factory=list)
    plan_mismatches: list[str] = field(default_factory=list)
    # ingest run_status ``last`` vs plan ``end_after_id`` (expected with --from-plan + page size drift)
    plan_end_drift: list[str] = field(default_factory=list)

    @property
    def failed(self) -> bool:
        if self.cursor_issues or self.overlap_pairs or self.duplicate_id_count:
            return True
        if any(n > 0 for n in self.within_wave_dupes.values()):
            return True
        return False


def verify_plan_vs_ingest(
    plan: dict[str, Any],
    waves_root: Path,
    wave_ids: list[str],
) -> list[str]:
    """Plan after_id should match what ingest actually used (--from-plan drift)."""
    plan_waves = plan.get("waves") or {}
    out: list[str] = []
    for wid in wave_ids:
        spec = plan_waves.get(wid)
        cur = load_ingest_cursors(waves_root, wid)
        if not spec or not cur:
            continue
        planned = (spec.get("after_id") or "").strip()
        actual = cur["after_id"]
        if planned != actual:
            out.append(
                f"{wid}: plan after_id={planned!r} but ingest used after_id={actual!r}"
            )
    return out


def run_verify(
    waves_root: Path,
    wave_ids: list[str],
    *,
    plan_path: Path | None = DEFAULT_PLAN_PATH,
) -> VerifyReport:
    wave_ids = [validate_wave_id(w) for w in wave_ids]
    report = VerifyReport(wave_ids=wave_ids)
    per_wave: dict[str, set[str]] = {}

    for wid in wave_ids:
        keys = working_identity_keys(waves_root, wid)
        if keys is None:
            report.missing_working.append(wid)
            per_wave[wid] = set()
            continue
        per_wave[wid] = keys
        n, u = len(keys), len(set(keys))
        if n != u:
            report.within_wave_dupes[wid] = n - u

    plan_waves: dict[str, Any] = {}
    if plan_path and plan_path.is_file():
        import json

        plan_waves = (json.loads(plan_path.read_text(encoding="utf-8")).get("waves")) or {}

    for i in range(1, len(wave_ids)):
        prev, curr = wave_ids[i - 1], wave_ids[i]
        prev_cur = load_ingest_cursors(waves_root, prev)
        curr_cur = load_ingest_cursors(waves_root, curr)
        if not curr_cur:
            continue
        after_id = curr_cur["after_id"]
        prev_spec = plan_waves.get(prev) or {}
        plan_end = (prev_spec.get("end_after_id") or "").strip()
        # --from-plan: wave boundary is plan end_after_id, not ingest ``last`` (last kept row).
        prev_boundary = plan_end if plan_end else (prev_cur or {}).get("last", "")
        if not prev_boundary:
            continue
        cmp_val = compare_identity_keys(after_id, prev_boundary)
        if cmp_val < 0:
            report.cursor_issues.append(
                CursorLinkIssue(
                    prev_wave=prev,
                    wave=curr,
                    prev_last=prev_boundary,
                    after_id=after_id,
                    kind="overlap_risk",
                    detail=(
                        f"{curr} after_id is before {prev} plan boundary in CH order "
                        f"(same rows can appear in both waves)"
                    ),
                )
            )
        elif cmp_val > 0:
            report.cursor_issues.append(
                CursorLinkIssue(
                    prev_wave=prev,
                    wave=curr,
                    prev_last=prev_boundary,
                    after_id=after_id,
                    kind="gap",
                    detail=f"{curr} starts after a gap — some CH rows were skipped",
                )
            )

    for wid in wave_ids:
        spec = plan_waves.get(wid) or {}
        plan_end = (spec.get("end_after_id") or "").strip()
        if not plan_end:
            continue
        cur = load_ingest_cursors(waves_root, wid)
        if not cur or not cur.get("last"):
            continue
        if compare_identity_keys(plan_end, cur["last"]) != 0:
            report.plan_end_drift.append(
                f"{wid}: ingest last={cur['last']!r} plan end_after_id={plan_end!r} "
                f"(CH rows between may be omitted from all waves; overlap check is authoritative)"
            )

    wl = [w for w in wave_ids if per_wave.get(w)]
    for i, a in enumerate(wl):
        for b in wl[i + 1 :]:
            ov = len(per_wave[a] & per_wave[b])
            if ov:
                report.overlap_pairs.append(OverlapPair(wave_a=a, wave_b=b, count=ov))

    cnt: dict[str, int] = {}
    for w in wl:
        for k in per_wave[w]:
            cnt[k] = cnt.get(k, 0) + 1
    report.duplicate_id_count = sum(1 for c in cnt.values() if c > 1)

    if plan_path and plan_path.is_file():
        import json

        plan = json.loads(plan_path.read_text(encoding="utf-8"))
        report.plan_mismatches = verify_plan_vs_ingest(plan, waves_root, wave_ids)

    return report


def format_report(report: VerifyReport) -> str:
    lines: list[str] = [
        "=== Ingest chain verify ===",
        f"Waves: {', '.join(report.wave_ids)}",
        "",
    ]
    if report.missing_working:
        lines.append(f"MISSING working.parquet: {', '.join(report.missing_working)}")

    if report.within_wave_dupes:
        lines.append("\nWithin-wave duplicate identities:")
        for w, n in sorted(report.within_wave_dupes.items()):
            lines.append(f"  FAIL {w}: {n} duplicate row(s)")

    if report.cursor_issues:
        lines.append("\nCursor chain (prev plan boundary vs next after_id):")
        for issue in report.cursor_issues:
            tag = "OVERLAP RISK" if issue.kind == "overlap_risk" else "GAP"
            lines.append(f"  {tag} {issue.prev_wave} → {issue.wave}: {issue.detail}")
            lines.append(f"    prev boundary={issue.prev_last!r}")
            lines.append(f"    next after_id={issue.after_id!r}")

    if report.plan_end_drift:
        lines.append("\nPlan end_after_id vs ingest last (informational):")
        for m in report.plan_end_drift:
            lines.append(f"  WARN {m}")

    if report.overlap_pairs:
        lines.append("\nCross-wave identity overlap (working.parquet):")
        for p in report.overlap_pairs:
            lines.append(f"  FAIL {p.wave_a} ∩ {p.wave_b}: {p.count:,}")
        lines.append(f"  IDs appearing in >1 wave: {report.duplicate_id_count:,}")
    elif not report.missing_working:
        union = set()
        # union size printed only if we had data
        lines.append("\nCross-wave overlap: OK (no shared identities between waves)")

    if report.plan_mismatches:
        lines.append("\nPlan vs actual ingest after_id:")
        for m in report.plan_mismatches:
            lines.append(f"  WARN {m}")

    lines.append("")
    if report.failed:
        lines.append(
            "RESULT: FAIL — fix ingest (clean + single plan-ingest + ingest --from-plan only) "
            "before images/classifier."
        )
    else:
        lines.append("RESULT: OK — safe to run images / classifier for this wave set.")
    return "\n".join(lines)


def main() -> int:
    import argparse

    p = argparse.ArgumentParser(description="Verify non-overlapping ingest slices across waves.")
    p.add_argument(
        "--waves",
        required=True,
        help="Comma-separated wave ids in CH order (e.g. w001,w002,...,w015)",
    )
    p.add_argument(
        "--waves-root",
        type=Path,
        default=waves_root_dir(PROD_ROOT),
        help="Directory containing w001/, w002/, …",
    )
    p.add_argument("--no-plan-check", action="store_true")
    args = p.parse_args()
    wave_ids = [w.strip() for w in args.waves.split(",") if w.strip()]
    plan = None if args.no_plan_check else DEFAULT_PLAN_PATH
    report = run_verify(args.waves_root, wave_ids, plan_path=plan)
    print(format_report(report))
    return 1 if report.failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
