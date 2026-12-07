import sys as _sys
from pathlib import Path as _BootPath
_boot = _BootPath(__file__).resolve().parent
while _boot.name != "pipeline" and _boot != _boot.parent:
    _boot = _boot.parent
if str(_boot) not in _sys.path:
    _sys.path.insert(0, str(_boot))
import repo_root as _repo_root
_repo_root.install()

"""Post-pipeline (ingest → LMM) per-wave sanity before production handoff.

Run after LMM + Eng_final export::

    python wave_runner.py wave-sanity --wave w001

Or::

    python -m sanity_checks_in_each_WAVE --wave w001
"""

from sanity_checks_in_each_WAVE.findings import SanityFinding, WaveSanityReport
from sanity_checks_in_each_WAVE.sanity_report_csv import write_campaign_sanity_csv, write_wave_sanity_csv
from sanity_checks_in_each_WAVE.wave_sanity import run_wave_sanity, write_wave_sanity_report

__all__ = [
    "run_wave_sanity",
    "write_wave_sanity_csv",
    "write_campaign_sanity_csv",
    "write_wave_sanity_report",
    "SanityFinding",
    "WaveSanityReport",
]
