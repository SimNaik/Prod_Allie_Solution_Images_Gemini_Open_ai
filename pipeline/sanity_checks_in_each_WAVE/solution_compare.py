"""Normalize solution text for classifier ↔ Eng_final and placement ↔ URL checks."""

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

from gds_schema import normalize_field
from solution_png_export import DIAGRAM_PLACEHOLDER_RE
from wave_delivery_export import LMM_URL_RE, MARKDOWN_IMAGE_RE, lmm_urls_in_solution_text

_IMAGE_SLOT = "\x00"


def normalize_stream_token(value: str) -> str:
    """Match ``wave_delivery_export._safe_token`` stream part (filename vs column)."""
    text = normalize_field(value).lower()
    if text.startswith("stream_"):
        text = text[7:]
    text = re.sub(r"[^a-z0-9]+", "_", text).strip("_")
    return text or "unknown"


def solution_image_template(text: str) -> str:
    """Prose structure with diagram slots collapsed (placeholders and image URLs → one token)."""
    t = normalize_field(text)
    if not t:
        return ""

    def _lmm_url_repl(match: re.Match[str]) -> str:
        url = match.group(0)
        if "lmm-bucket" in url.lower():
            return _IMAGE_SLOT
        return url

    t = MARKDOWN_IMAGE_RE.sub(_IMAGE_SLOT, t)
    t = LMM_URL_RE.sub(_lmm_url_repl, t)
    t = DIAGRAM_PLACEHOLDER_RE.sub(_IMAGE_SLOT, t)
    t = re.sub(r"\s+", " ", t).strip()
    return t


def normalize_solution_prose(text: str) -> str:
    """Compare QB bot solution to delivery text (images stripped)."""
    t = solution_image_template(text)
    t = t.replace(_IMAGE_SLOT, "")
    # Collapse again: removing slots can leave double spaces around former image positions.
    t = re.sub(r"\s+", " ", t).strip()
    return t


def count_diagram_placeholders(text: str) -> int:
    return len(DIAGRAM_PLACEHOLDER_RE.findall(normalize_field(text)))


def count_diagram_delivery_slots(text: str) -> int:
    """Placeholders (pre-LMM) or LMM image URLs (post-LMM) — not both on the same row."""
    raw = normalize_field(text)
    n_ph = count_diagram_placeholders(raw)
    if n_ph:
        return n_ph
    return len(lmm_urls_in_solution_text(raw))


def parse_eng_final_stream_from_filename(filename: str) -> str:
    """Extract normalized stream token from ``Eng_final_image_{n}_{wave}_{stream}_{ist}.csv``."""
    name = filename
    if name.lower().endswith(".csv"):
        name = name[:-4]
    elif name.lower().endswith(".parquet"):
        name = name[:-8]
    parts = name.split("_")
    # Eng_final_image_{count}_{wave}_{stream...}_{YYYYMMDD}_{HHMMSS}
    if len(parts) < 8 or parts[0] != "Eng" or parts[1] != "final" or parts[2] != "image":
        return ""
    stream_parts: list[str] = []
    for token in parts[5:]:
        if re.fullmatch(r"\d{8}", token):
            break
        stream_parts.append(token)
    return normalize_stream_token("_".join(stream_parts))
