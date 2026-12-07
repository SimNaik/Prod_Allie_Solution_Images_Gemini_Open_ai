"""ClickHouse SQL for meta_process_response subject (matches ch_row_unpack + subject_map)."""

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

from subject_map import PRODUCT_SERVED_SUBJECTS, SERVED_SUBJECTS, _EXACT, _IGNORE_EXACT, served_subjects


def _sql_str_literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _meta_json_sql(meta_column: str) -> str:
    """Non-null JSON string for array extraction."""
    return f"ifNull({meta_column}, '{{}}')"


def subject_raw_from_meta_sql(meta_column: str = "meta_process_response") -> str:
    """
    SQL expression: raw subject_name from meta JSON (stc first, else first classification).

    Mirrors ``ch_row_unpack.subject_from_meta``.
    """
    meta = _meta_json_sql(meta_column)
    results = f"JSONExtractArrayRaw({meta}, 'results')"
    stc_arr = (
        f"arrayMap(elem -> JSONExtractString(elem, 'stc_response', 'subject_name'), {results})"
    )
    class_arr = (
        "arrayMap(elem -> JSONExtractString(elem, 'classification_response', 'subject_name'), "
        f"{results})"
    )
    first_stc = f"arrayFirst(x -> length(trimBoth(x)) > 0, {stc_arr})"
    first_class = f"arrayFirst(x -> length(trimBoth(x)) > 0, {class_arr})"
    return (
        f"coalesce(nullIf(trimBoth({first_stc}), ''), nullIf(trimBoth({first_class}), ''))"
    )


def canonicalize_subject_sql(raw_expr: str) -> str:
    """SQL expression mapping a raw subject string to canonical label or ''."""
    key = f"lower(trimBoth({raw_expr}))"
    branches: list[str] = []
    for ignored in sorted(_IGNORE_EXACT):
        branches.append(f"({key}) = {_sql_str_literal(ignored.lower())}")
        branches.append("''")
    for raw_key in sorted(_EXACT.keys()):
        branches.append(f"({key}) = {_sql_str_literal(raw_key)}")
        branches.append(_sql_str_literal(_EXACT[raw_key]))
    branches.append(
        f"startsWith({key}, 'biology/') OR startsWith({key}, 'botany') OR startsWith({key}, 'zoology')"
    )
    branches.append("'Biology'")
    branches.append(f"startsWith({key}, 'chemistry/') OR startsWith({key}, 'chem')")
    branches.append("'Chemistry'")
    branches.append(f"startsWith({key}, 'physics') OR startsWith({key}, 'phys')")
    branches.append("'Physics'")
    branches.append(f"startsWith({key}, 'math')")
    branches.append("'Maths'")
    branches.append("''")
    return f"multiIf(length(trimBoth({raw_expr})) = 0, '', {', '.join(branches)})"


def canonical_subject_from_meta_sql(meta_column: str = "meta_process_response") -> str:
    raw = subject_raw_from_meta_sql(meta_column)
    return canonicalize_subject_sql(raw)


def served_subjects_ch_in_list() -> str | None:
    """SQL IN list for canonical subjects, or None if no CH pre-filter."""
    import os

    if os.environ.get("INGEST_CH_DISABLE_SUBJECT_PREFILTER", "").strip().lower() in (
        "1",
        "true",
        "yes",
    ):
        return None
    subs = served_subjects()
    if frozenset(subs) == frozenset(SERVED_SUBJECTS):
        return None
    return ", ".join(_sql_str_literal(s) for s in subs)


def ch_subject_prefilter_enabled(product: str | None = None) -> bool:
    import os

    key = (product or os.environ.get("SVG_PIPELINE_PRODUCT") or "").strip().lower()
    return key in PRODUCT_SERVED_SUBJECTS
