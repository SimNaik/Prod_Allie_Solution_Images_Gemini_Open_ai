"""primary_duplicate_mapping.json: skip secondary question_id::version_id at ingest."""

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

import json
import os
from pathlib import Path

MAPPING_ID_SEP = "::"

# Co-located with pipeline code (not repo root); override via PRIMARY_DUPLICATE_MAPPING_PATH.
_DEFAULT_MAPPING_PATH = _repo_root.REPO_ROOT / "primary_duplicate_mapping.json"

_cache: tuple[frozenset[str], dict[str, str], Path] | None = None
_primary_keys_cache: frozenset[str] | None = None


def default_mapping_path() -> Path:
    return Path(os.getenv("PRIMARY_DUPLICATE_MAPPING_PATH", str(_DEFAULT_MAPPING_PATH)))


def _load_mapping() -> tuple[frozenset[str], dict[str, str], Path]:
    global _cache
    if _cache is not None:
        return _cache
    path = default_mapping_path()
    if not path.is_file():
        raise FileNotFoundError(
            f"primary duplicate mapping not found: {path} "
            "(set PRIMARY_DUPLICATE_MAPPING_PATH)"
        )
    with path.open(encoding="utf-8") as fh:
        mapping: dict[str, list[str]] = json.load(fh)
    secondaries: set[str] = set()
    secondary_to_primary: dict[str, str] = {}
    for primary_key, secondary_keys in mapping.items():
        for secondary_key in secondary_keys:
            secondaries.add(secondary_key)
            secondary_to_primary[secondary_key] = primary_key
    _cache = (frozenset(secondaries), secondary_to_primary, path)
    return _cache


def reset_mapping_cache() -> None:
    """Tests only."""
    global _cache, _primary_keys_cache
    _cache = None
    _primary_keys_cache = None


def ensure_mapping_loaded() -> Path:
    """Fail fast at ingest if the mapping file is missing or invalid."""
    _, _, path = _load_mapping()
    return path


def mapping_identity_key(question_id: str, version_id: str) -> str:
    return f"{question_id.strip()}{MAPPING_ID_SEP}{version_id.strip()}"


def is_secondary_mapping_id(question_id: str, version_id: str) -> bool:
    key = mapping_identity_key(question_id, version_id)
    secondaries, _, _ = _load_mapping()
    return key in secondaries


def primary_key_for_secondary(question_id: str, version_id: str) -> str:
    key = mapping_identity_key(question_id, version_id)
    _, secondary_to_primary, _ = _load_mapping()
    return secondary_to_primary.get(key, "")


def load_primary_mapping_keys() -> frozenset[str]:
    """JSON object keys (primary ``question_id::version_id`` identities)."""
    global _primary_keys_cache
    if _primary_keys_cache is not None:
        return _primary_keys_cache
    path = default_mapping_path()
    with path.open(encoding="utf-8") as fh:
        mapping: dict[str, list[str]] = json.load(fh)
    _primary_keys_cache = frozenset(mapping.keys())
    return _primary_keys_cache


def mapping_key_role(question_id: str, version_id: str) -> str:
    """``primary`` | ``secondary`` | ``not_in_mapping``."""
    if is_secondary_mapping_id(question_id, version_id):
        return "secondary"
    key = mapping_identity_key(question_id, version_id)
    if key in load_primary_mapping_keys():
        return "primary"
    return "not_in_mapping"
