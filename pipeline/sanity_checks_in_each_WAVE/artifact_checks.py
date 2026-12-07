"""PCM / bio diagram paths on shipped rows (working join)."""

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

import pandas as pd

from gds_schema import normalize_field
from solution_placement import is_biology_row, is_pcm_row
from sanity_checks_in_each_WAVE.findings import SanityFinding
from sanity_checks_in_each_WAVE.working_join import merge_eng_with_working
from solution_png_export import load_pcm_diagram_png_paths


def check_shipped_rows_have_artifacts(eng: pd.DataFrame, working: pd.DataFrame, *, max_samples: int = 5) -> list[SanityFinding]:
    merged = merge_eng_with_working(eng, working)
    if merged.empty:
        return []

    missing: list[dict[str, str]] = []
    bad_gs: list[dict[str, str]] = []

    for _, row in merged.iterrows():
        ident = {"question_id": row["_q"], "version_id": row["_v"]}
        if is_pcm_row(row):
            paths = load_pcm_diagram_png_paths(row.get("pcm_diagram_paths_retry")) or load_pcm_diagram_png_paths(
                row.get("pcm_diagram_paths")
            )
            if not paths:
                missing.append(ident)
            else:
                for p in paths:
                    ps = str(p)
                    if ps.startswith("gs://") and "/pcm_diagrams" not in ps and "/pcm_diagrams_retry" not in ps:
                        bad_gs.append({**ident, "path": ps[:100]})
        elif is_biology_row(row):
            bio = (
                normalize_field(row.get("gpt_image_path_retry"))
                or normalize_field(row.get("gpt_image_gcs_uri_retry"))
                or normalize_field(row.get("gpt_image_path"))
                or normalize_field(row.get("gpt_image_gcs_uri"))
            )
            if not bio:
                missing.append(ident)

    findings: list[SanityFinding] = []
    if missing:
        findings.append(
            SanityFinding(
                "shipped_row_missing_diagram_artifact",
                "warn",
                "Eng_final row has no pcm_diagram_paths / bio image path on working join",
                count=len(missing),
                sample=missing[:max_samples],
            )
        )
    if bad_gs:
        findings.append(
            SanityFinding(
                "pcm_gs_uri_unexpected_path",
                "info",
                "PCM gs:// path does not contain expected pcm_diagrams folder segment",
                count=len(bad_gs),
                sample=bad_gs[:max_samples],
            )
        )
    return findings
