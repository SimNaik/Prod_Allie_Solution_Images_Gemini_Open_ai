"""Product-specific wave directories under svg_pipeline_prod (parallel campaigns)."""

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

import os
from pathlib import Path

PROD_ROOT = _repo_root.REPO_ROOT

# Directory names: svg_pipeline_prod/<dir>/w001/...
CAMPAIGN_DIRS: dict[str, str] = {
    "jee_mains": "Waves_Jee_Mains_20261130",
    "pre_medical": "Waves_Pre_Medical_20261130",
    "pncf": "Waves_Pncf_20261130",
    "qa_rag_10k": "waves_QA/QA_RAG_DATA_10K_wave",
    "rag_2lakh_jee": "waves_QA/RAG_2LAKH_IN_QB_wave",
    "trial_pre_medical_bio": "waves_trial_pre_medical_bio",
    "pre_medical_bio": "Waves_Pre_Medical_Bio_20261130",
    "pncf_bio": "waves_pncf_bio",
    "pncf_bio_20261130": "Waves_Pncf_Bio_20261130",
}

# GCS folder under ``BATCH_GCS_BUCKET`` (wave id is appended per run).
CAMPAIGN_GCS_ROOT: dict[str, str] = {
    "jee_mains": "Waves_Jee_Mains_20261130",
    "pre_medical": "Waves_Pre_Medical_20261130",
    "pncf": "Waves_Pncf_20261130",
    "qa_rag_10k": "svg_batch_778k/qa_rag_10k",
    "rag_2lakh_jee": "svg_batch_778k/rag_2lakh_jee",
    "trial_pre_medical_bio": "svg_batch_778k/trial_pre_medical_bio_5k",
    "pre_medical_bio": "Waves_Pre_Medical_Bio_20261130",
    "pncf_bio": "svg_batch_778k/pncf_bio_40k",
    "pncf_bio_20261130": "Waves_Pncf_Bio_20261130",
}

# Full offline cohort for ``Complete_Eng_final_*`` (superset of ``output_final.csv``).
PRODUCT_COMPLETE_CENSUS_CSV: dict[str, str] = {
    "qa_rag_10k": "waves_QA/DATA/QA_RAG_DATA_10K/QA_RAG_non_QB_inserted_offline_10K.csv",
}

DEFAULT_PRODUCT = "jee_mains"
ENV_PRODUCT = "SVG_PIPELINE_PRODUCT"
ENV_GCS_CAMPAIGN_ROOT = "BATCH_GCS_CAMPAIGN_ROOT"

# When ``BATCH_GCS_CAMPAIGN_ROOT`` is set, it must look like the same campaign as ``product``
# (stale shell exports from another biology/PCM run are a common footgun).
GCS_OVERRIDE_REQUIRED_TOKENS: dict[str, tuple[str, ...]] = {
    "pncf_bio": ("pncf_bio",),
    "pncf_bio_20261130": ("pncf_bio_20261130",),
    "pre_medical_bio": ("pre_medical_bio",),
    "trial_pre_medical_bio": ("pre_medical_bio", "trial_pre_medical_bio"),
    "rag_2lakh_jee": ("rag_2lakh",),
    "qa_rag_10k": ("qa_rag",),
    "pre_medical": ("pre_medical",),
    "pncf": ("pre_nurture", "pre_nuture", "pncf"),
}
GCS_OVERRIDE_FORBIDDEN_TOKENS: dict[str, tuple[str, ...]] = {
    "pre_medical_bio": ("svg_batch_778k", "trial_pre_medical_bio", "pncf_bio"),
    "pncf_bio": ("pre_medical_bio", "trial_pre_medical_bio", "rag_2lakh"),
    "pncf_bio_20261130": ("svg_batch_778k", "pre_medical_bio", "waves_pncf_bio"),
    "trial_pre_medical_bio": ("pncf_bio", "rag_2lakh_jee"),
}


def _validate_gcs_campaign_override(product: str, override: str, expected: str) -> None:
    low = override.lower()
    for token in GCS_OVERRIDE_FORBIDDEN_TOKENS.get(product, ()):
        if token in low:
            raise SystemExit(
                f"{ENV_GCS_CAMPAIGN_ROOT}={override!r} conflicts with --product {product!r} "
                f"(default GCS segment is {expected!r}). "
                f"Run: unset {ENV_GCS_CAMPAIGN_ROOT}"
            )
    required = GCS_OVERRIDE_REQUIRED_TOKENS.get(product, ())
    if required and not any(tok in low for tok in required):
        raise SystemExit(
            f"{ENV_GCS_CAMPAIGN_ROOT}={override!r} does not match --product {product!r} "
            f"(expected a path containing one of {required!r}; default is {expected!r}). "
            f"Run: unset {ENV_GCS_CAMPAIGN_ROOT}"
        )


def infer_product_from_cohort_path(cohort_path: Path | str) -> str | None:
    """Return a fixed product when the cohort file path is under a known campaign."""
    path_s = str(cohort_path).lower()
    if "waves_pncf_bio" in path_s or "pncf_bio" in path_s:
        return "pncf_bio"
    if "trial_pre_medical_bio" in path_s or "biology_trial_cohort" in path_s:
        return "trial_pre_medical_bio"
    return None


def resolve_product(name: str | None = None) -> str:
    raw = (name or os.environ.get(ENV_PRODUCT) or DEFAULT_PRODUCT).strip().lower()
    if raw not in CAMPAIGN_DIRS:
        choices = ", ".join(sorted(CAMPAIGN_DIRS))
        raise SystemExit(f"Unknown product '{raw}' (use: {choices})")
    return raw


def batch_gcs_campaign_root(product: str | None = None) -> str:
    """Campaign segment in GCS (before ``/w001/``). Override with ``BATCH_GCS_CAMPAIGN_ROOT``."""
    prod = resolve_product(product)
    expected = CAMPAIGN_GCS_ROOT[prod]
    override = (os.environ.get(ENV_GCS_CAMPAIGN_ROOT) or "").strip().strip("/")
    if override:
        _validate_gcs_campaign_override(prod, override, expected)
        return override
    return expected


def waves_root_dir(prod_root: Path | None = None, product: str | None = None) -> Path:
    root = Path(prod_root) if prod_root is not None else PROD_ROOT
    return root / CAMPAIGN_DIRS[resolve_product(product)]


def list_wave_ids(prod_root: Path | None = None, product: str | None = None) -> list[str]:
    wroot = waves_root_dir(prod_root, product)
    if not wroot.is_dir():
        return []
    out: list[str] = []
    for p in sorted(wroot.iterdir()):
        name = p.name
        if p.is_dir() and len(name) == 4 and name.startswith("w") and name[1:].isdigit():
            out.append(name)
    return out
