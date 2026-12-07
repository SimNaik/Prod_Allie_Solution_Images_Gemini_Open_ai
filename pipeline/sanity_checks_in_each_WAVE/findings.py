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

from dataclasses import asdict, dataclass, field
from typing import Any, Literal

Severity = Literal["error", "warn", "info"]


@dataclass
class SanityFinding:
    code: str
    severity: Severity
    message: str
    count: int = 0
    sample: list[dict[str, Any]] = field(default_factory=list)


@dataclass
class WaveSanityReport:
    wave: str
    generated_at_utc: str
    eng_final_path: str = ""
    eng_final_rows: int = 0
    working_rows: int = 0
    ok: bool = True
    error_count: int = 0
    warn_count: int = 0
    info_count: int = 0
    findings: list[SanityFinding] = field(default_factory=list)
    stats: dict[str, Any] = field(default_factory=dict)

    def add(self, finding: SanityFinding) -> None:
        self.findings.append(finding)
        if finding.severity == "error":
            self.error_count += 1
            self.ok = False
        elif finding.severity == "warn":
            self.warn_count += 1
        elif finding.severity == "info":
            self.info_count += 1


def report_to_dict(report: WaveSanityReport) -> dict:
    return asdict(report)
