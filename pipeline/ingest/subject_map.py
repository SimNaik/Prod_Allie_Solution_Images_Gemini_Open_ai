"""Canonical PCM/Biology labels from meta_process_response subject strings.

Ignored labels never enter classifier / generation. Served labels:

  Physics, Chemistry, Maths → Vertex Gemini (SVG)
  Biology → OpenAI gpt-image (PNG)
"""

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

from typing import Any

SERVED_SUBJECTS = ("Physics", "Chemistry", "Maths", "Biology")
SERVED_SUBJECT_SET = frozenset(s.lower() for s in SERVED_SUBJECTS)

# Per-campaign ingest/classifier gates (default: SERVED_SUBJECTS above).
PRODUCT_SERVED_SUBJECTS: dict[str, tuple[str, ...]] = {
    "jee_mains": ("Physics", "Chemistry", "Maths"),
    "pre_medical": ("Physics", "Chemistry"),
    "pncf": ("Physics", "Chemistry", "Maths"),
    "qa_rag_10k": ("Physics", "Chemistry", "Maths"),
    "rag_2lakh_jee": ("Physics", "Chemistry", "Maths"),
    "trial_pre_medical_bio": ("Biology",),
    "pre_medical_bio": ("Biology",),
    "pncf_bio": ("Biology",),
    "pncf_bio_20261130": ("Biology",),
}


def served_subjects(product: str | None = None) -> tuple[str, ...]:
    """Subjects kept at ingest for this product (uses SVG_PIPELINE_PRODUCT when product omitted)."""
    import os

    key = (product or os.environ.get("SVG_PIPELINE_PRODUCT") or "").strip().lower()
    if key in PRODUCT_SERVED_SUBJECTS:
        return PRODUCT_SERVED_SUBJECTS[key]
    return SERVED_SUBJECTS


PCM_CANONICAL_SUBJECTS = frozenset({"Physics", "Chemistry", "Maths"})


def is_biology_only_product(product: str | None = None) -> bool:
    """True when ingest serves Biology only (e.g. trial_pre_medical_bio)."""
    return served_subjects(product) == ("Biology",)


def assert_biology_only_working(
    df,
    product: str | None = None,
    *,
    context: str = "working.parquet",
) -> None:
    """Fail if a Biology-only product has Physics/Chemistry/Maths rows in the frame."""
    if df is None or getattr(df, "empty", True) or not is_biology_only_product(product):
        return
    from gds_schema import normalize_field

    counts: dict[str, int] = {}
    for _, row in df.iterrows():
        subj = normalize_field(row.get("subject"))
        if subj in PCM_CANONICAL_SUBJECTS:
            counts[subj] = counts.get(subj, 0) + 1
    if not counts:
        return
    total = sum(counts.values())
    detail = ", ".join(f"{k}={v}" for k, v in sorted(counts.items()))
    key = (product or __import__("os").environ.get("SVG_PIPELINE_PRODUCT") or "").strip()
    raise SystemExit(
        f"{context}: product '{key or 'trial_pre_medical_bio'}' is Biology-only; "
        f"found {total} Physics/Chemistry/Maths row(s) ({detail}). "
        "Rebuild cohort with Biology CH filter and ingest with --product trial_pre_medical_bio."
    )

# Exact raw label (lowercased) → canonical served subject. Hindi and
# English/None/empty/Social Science are omitted → ignored.
_EXACT: dict[str, str] = {
    "physics": "Physics",
    "maths": "Maths",
    "math": "Maths",
    "mathematics": "Maths",
    "mental ability": "Maths",
    "chemistry": "Chemistry",
    "chemistry/pc": "Chemistry",
    "chemistry/ioc": "Chemistry",
    "chemistry/oc": "Chemistry",
    "chemistry/biochemistry": "Chemistry",
    "chemistry/environmental chemistry": "Chemistry",
    "chemistry/environmental": "Chemistry",
    "pc": "Chemistry",
    "biology": "Biology",
    "biology/zoology": "Biology",
    "biology/botany": "Biology",
    "biology/biology": "Biology",
    "biology/genetics": "Biology",
    "biology/ecology": "Biology",
    "biology/biotechnology": "Biology",
    "biology/microbiology": "Biology",
    "botany": "Biology",
    "zoology": "Biology",
}

_IGNORE_EXACT = frozenset(
    {
        "english",
        "none",
        "social science",
        "भौतिक विज्ञान",
        "वनस्पति विज्ञान",
        "रसायन विज्ञान",
        "प्राणिविज्ञान",
    }
)


def _raw_key(value: Any) -> str:
    if value is None:
        return ""
    try:
        import pandas as pd

        if isinstance(value, float) and pd.isna(value):
            return ""
    except Exception:
        pass
    text = str(value).strip()
    if not text or text.lower() in {"nan", "n/a", "(empty)"}:
        return ""
    return text


def canonicalize_subject(raw: Any) -> str:
    """Return Physics|Chemistry|Maths|Biology, or '' to drop the row."""
    text = _raw_key(raw)
    if not text:
        return ""
    if text in _IGNORE_EXACT:
        return ""
    key = text.lower()
    if key in _IGNORE_EXACT:
        return ""
    if key in _EXACT:
        return _EXACT[key]
    if key.startswith("biology/") or key.startswith("botany") or key.startswith("zoology"):
        return "Biology"
    if key.startswith("chemistry/") or key.startswith("chem"):
        return "Chemistry"
    if key.startswith("physics") or key.startswith("phys"):
        return "Physics"
    if key.startswith("math"):
        return "Maths"
    return ""


def is_served_subject(value: Any) -> bool:
    return canonicalize_subject(value) in SERVED_SUBJECTS


def generation_model(canonical: Any) -> str:
    name = str(canonical or "").strip()
    if name == "Biology":
        return "openai"
    if name in {"Physics", "Chemistry", "Maths"}:
        return "gemini"
    return "ignore"
