"""Write question_id + version_id + vtag_id triples for filter rejects and E2E completions."""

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

from pathlib import Path
from typing import Any, Iterable

import pandas as pd

from gds_schema import normalize_field, question_id_of, version_id_of

IDENTITY_TRIPLE_COLUMNS = ("question_id", "version_id", "vtag_id", "stream", "subject")
FILTER_REJECTED_BASENAME = "filter_rejected_identities"
COMPLETED_BASENAME = "completed_identities"


def identity_triples_from_records(records: Iterable[dict[str, Any]]) -> pd.DataFrame:
    rows: list[dict[str, str]] = []
    for rec in records:
        if hasattr(rec, "get"):
            qid = normalize_field(rec.get("question_id")) or question_id_of(rec)
            vid = normalize_field(rec.get("version_id")) or version_id_of(rec)
            vtag = normalize_field(rec.get("vtag_id"))
        else:
            qid = vid = vtag = ""
        if not qid and not vid:
            continue
        rows.append(
            {
                "question_id": qid,
                "version_id": vid,
                "vtag_id": vtag,
                "stream": normalize_field(rec.get("stream")) if hasattr(rec, "get") else "",
                "subject": normalize_field(rec.get("subject")) if hasattr(rec, "get") else "",
            }
        )
    out = pd.DataFrame(rows, columns=list(IDENTITY_TRIPLE_COLUMNS))
    if out.empty:
        return out
    return out.drop_duplicates().reset_index(drop=True)


def identity_triples_from_dataframe(df: pd.DataFrame) -> pd.DataFrame:
    if df is None or df.empty:
        return pd.DataFrame(columns=list(IDENTITY_TRIPLE_COLUMNS))
    rows: list[dict[str, str]] = []
    for _, row in df.iterrows():
        rows.append(
            {
                "question_id": question_id_of(row),
                "version_id": version_id_of(row),
                "vtag_id": normalize_field(row.get("vtag_id")),
                "stream": normalize_field(row.get("stream")),
                "subject": normalize_field(row.get("subject")),
            }
        )
    out = pd.DataFrame(rows, columns=list(IDENTITY_TRIPLE_COLUMNS))
    if out.empty:
        return out
    return out.drop_duplicates().reset_index(drop=True)


def _write_pair(wdir: Path, basename: str, df: pd.DataFrame) -> Path:
    wdir = Path(wdir)
    wdir.mkdir(parents=True, exist_ok=True)
    csv_path = wdir / f"{basename}.csv"
    parquet_path = wdir / f"{basename}.parquet"
    df.to_csv(csv_path, index=False)
    df.to_parquet(parquet_path, index=False)
    return csv_path


def append_filter_rejected_triples(
    csv_path: Path,
    rejections: list[dict[str, Any]],
    *,
    write_header: bool,
) -> int:
    """Append question_id / version_id / vtag_id rows (for large audit scans)."""
    df = identity_triples_from_records(rejections)
    if df.empty:
        return 0
    csv_path = Path(csv_path)
    csv_path.parent.mkdir(parents=True, exist_ok=True)
    df.to_csv(csv_path, mode="w" if write_header else "a", header=write_header, index=False)
    return len(df)


def write_filter_rejected_identities(wdir: Path, rejections: list[dict[str, Any]]) -> int:
    """Ingest gate drops (subject, secondary mapping, empty solution, missing id)."""
    df = identity_triples_from_records(rejections)
    csv_path = _write_pair(wdir, FILTER_REJECTED_BASENAME, df)
    print(f"wrote {csv_path} ({len(df)} filter-rejected identities)")
    return len(df)


def write_completed_identities_triples(wdir: Path, df: pd.DataFrame) -> int:
    """End-to-end completed rows (caller already filtered to LMM-ok if needed)."""
    triples = identity_triples_from_dataframe(df)
    csv_path = _write_pair(wdir, COMPLETED_BASENAME, triples)
    print(f"wrote {csv_path} ({len(triples)} end-to-end completed identities)")
    return len(triples)
