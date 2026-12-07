"""Filename wave id, single-stream file, subject histogram."""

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
from sanity_checks_in_each_WAVE.findings import SanityFinding
from sanity_checks_in_each_WAVE.solution_compare import normalize_stream_token, parse_eng_final_stream_from_filename
from sanity_checks_in_each_WAVE.working_join import merge_eng_with_working


def check_filename_wave_id(wave_id: str, eng_final_path: str) -> list[SanityFinding]:
    name = eng_final_path.split("/")[-1] if eng_final_path else ""
    token = normalize_field(wave_id).lower()
    if not token or not name:
        return []
    # Eng_final_image_10284_w002_jee_mains_...
    if token not in name.lower():
        return [
            SanityFinding(
                "eng_final_filename_wave_mismatch",
                "error",
                f"Eng_final filename does not contain wave id {wave_id}",
                count=1,
            )
        ]
    return []


def check_single_stream_in_eng_file(eng: pd.DataFrame, eng_final_path: str) -> list[SanityFinding]:
    if eng.empty or "stream" not in eng.columns:
        return []
    norms = eng["stream"].map(normalize_field).map(normalize_stream_token)
    unique = sorted({n for n in norms if n})
    file_stream = parse_eng_final_stream_from_filename(eng_final_path.split("/")[-1])
    findings: list[SanityFinding] = []
    if len(unique) > 1:
        findings.append(
            SanityFinding(
                "eng_final_multiple_streams",
                "error",
                f"Eng_final file mixes streams: {unique}",
                count=len(unique),
            )
        )
    if file_stream and len(unique) == 1 and unique[0] != file_stream:
        findings.append(
            SanityFinding(
                "eng_final_filename_stream_mismatch",
                "error",
                f"Filename stream token '{file_stream}' != column stream '{unique[0]}'",
                count=1,
            )
        )
    return findings


def build_subject_histogram(eng: pd.DataFrame, working: pd.DataFrame) -> dict[str, int]:
    merged = merge_eng_with_working(eng, working)
    if merged.empty or "subject" not in merged.columns:
        return {}
    counts = merged["subject"].fillna("Unknown").astype(str).value_counts()
    return {str(k): int(v) for k, v in counts.items()}
