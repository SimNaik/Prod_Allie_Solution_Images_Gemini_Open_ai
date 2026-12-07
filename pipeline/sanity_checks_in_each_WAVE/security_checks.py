"""Disallow internal / QC / secret patterns in Eng_final solution text."""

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

import pandas as pd

from gds_schema import normalize_field
from sanity_checks_in_each_WAVE.findings import SanityFinding

SUSPICIOUS_URL_PATTERNS = [
    re.compile(r"https?://[^\s]*amazonaws\.com[^\s]*[?&]X-Amz-", re.I),
    re.compile(r"https?://doubt-qc\.s3\.amazonaws\.com", re.I),
    re.compile(r"https?://[^\s]*\?[^\\s]*(?:token|signature|auth)=", re.I),
]
SECRET_LIKE = re.compile(
    r"(?i)(bearer\s+[a-z0-9._-]{20,}|LMM_BEARER|api[_-]?key\s*[:=]\s*['\"][^'\"]+)",
)


def check_security_patterns_in_delivery(eng: pd.DataFrame, *, max_samples: int = 5) -> list[SanityFinding]:
    findings: list[SanityFinding] = []
    bad_urls: list[dict[str, str]] = []
    secrets: list[dict[str, str]] = []

    for _, row in eng.iterrows():
        text = normalize_field(row.get("llm_solution_text_with_images"))
        ident = {
            "question_id": normalize_field(row.get("question_id")),
            "version_id": normalize_field(row.get("version_id")),
        }
        for pat in SUSPICIOUS_URL_PATTERNS:
            if pat.search(text):
                bad_urls.append({**ident, "pattern": pat.pattern[:40]})
                break
        if SECRET_LIKE.search(text):
            secrets.append(ident)

    if bad_urls:
        findings.append(
            SanityFinding(
                "suspicious_non_lmm_url_in_delivery",
                "error",
                "Eng_final contains presigned S3 / QC thumbnail / auth query URL in solution text",
                count=len(bad_urls),
                sample=bad_urls[:max_samples],
            )
        )
    if secrets:
        findings.append(
            SanityFinding(
                "possible_secret_in_delivery",
                "error",
                "Eng_final solution text matches secret/token heuristic",
                count=len(secrets),
                sample=secrets[:max_samples],
            )
        )
    return findings
