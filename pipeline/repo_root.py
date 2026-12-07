"""Checkout root and import path for the flat module names.

Stage modules still use `import wave_io`. Subfolders are added to sys.path.
Wave data and the parent `.env` stay anchored at the git checkout (REPO_ROOT).
"""
from __future__ import annotations

import sys
from pathlib import Path

PIPELINE_DIR = Path(__file__).resolve().parent
REPO_ROOT = PIPELINE_DIR.parent
_FOLDERS = ("cli", "runtime", "ingest", "generate", "publish")


def install() -> Path:
    if str(PIPELINE_DIR) not in sys.path:
        sys.path.insert(0, str(PIPELINE_DIR))
    for name in _FOLDERS:
        folder = str(PIPELINE_DIR / name)
        if folder not in sys.path:
            sys.path.insert(0, folder)
    return REPO_ROOT
