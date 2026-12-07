"""Map GDS 1200 columns onto the pipeline field names used by prompts and Batch JSONL."""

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

import pandas as pd

SUBJECT_TITLE = {
    "biology": "Biology",
    "bio": "Biology",
    "physics": "Physics",
    "chemistry": "Chemistry",
    "chem": "Chemistry",
    "maths": "Maths",
    "math": "Maths",
    "mathematics": "Maths",
}

# Canonical pipeline columns (479-era names) ← GDS 1200 names, in priority order.
COLUMN_ALIASES = {
    "current_input_text": ("current_input_text",),
    "bot_response_solution": ("bot_response_solution", "sv_final_solution", "qb_solution"),
    "current_input_image_ocr": ("current_input_image_ocr", "mathpix_qb_image_ocr"),
    "static_image_url": ("static_image_url", "question_img_url", "current_input_image_url"),
}

PIPELINE_WORKING_COLUMNS = (
    "diagram_required",
    "justification",
    "svg_code",
    "svg_code_retry",
    "gpt_image_path",
    "gpt_image_path_retry",
    "gpt_image_gcs_uri",
    "gpt_image_gcs_uri_retry",
    "pcm_diagram_paths",
    "pcm_diagram_paths_retry",
    "pcm_materialize_error",
    "solution_with_image",
    "solution_writer_model",
    "solution_writer_error",
    "placement_sanitize_method",
    "placement_sanitize_reason",
    "bio_solution_png_path",
    "bio_solution_png_path_retry",
    "tech_judge_json",
    "tech_judge_overall_verdict",
    "tech_judge_json_after_retry",
    "tech_judge_overall_verdict_after_retry",
    "question_image_path",
    "question_image_gcs_uri",
    "batch_line_id",
    "subject_raw",
    "classifier_batch_status",
    "pcm_svg_batch_status",
    "bio_image_batch_status",
    "placement_batch_status",
    "judge_batch_status",
    "pcm_retry_batch_status",
    "bio_retry_batch_status",
    "judge_retry_batch_status",
)


def normalize_field(value) -> str:
    if value is None or (isinstance(value, float) and pd.isna(value)):
        return ""
    text = str(value).strip()
    return "" if text.lower() in {"", "nan", "none", "n/a"} else text


def is_diagram_yes(value) -> bool:
    return normalize_field(value).lower() in {"yes", "y", "true", "1"}


def title_subject(value) -> str:
    raw = normalize_field(value)
    if not raw:
        return ""
    return SUBJECT_TITLE.get(raw.lower(), raw[:1].upper() + raw[1:].lower())


# ClickHouse question_id + version_id. Used for Batch ids, GCS stems, LMM, paging.
IDENTITY_SEP = "__"


def _safe_token(value: str) -> str:
    return (
        value.replace("/", "_")
        .replace("\\", "_")
        .replace(" ", "_")
        .replace(":", "_")
    )


def question_id_of(row) -> str:
    if hasattr(row, "get"):
        return normalize_field(row.get("question_id")) or normalize_field(row.get("id"))
    return ""


def version_id_of(row) -> str:
    if hasattr(row, "get"):
        return normalize_field(row.get("version_id"))
    return ""


def parse_identity_key(key: str) -> tuple[str, str]:
    """Split `question_id__version_id` from --after-id. Bare question_id → version ''."""
    text = (key or "").strip()
    if not text:
        return "", ""
    if IDENTITY_SEP in text:
        qid, vid = text.split(IDENTITY_SEP, 1)
        return qid.strip(), vid.strip()
    return text, ""


def batch_line_id(row, idx) -> str:
    """Stable Vertex/OpenAI/GCS key: `{question_id}__{version_id}`."""
    qid = question_id_of(row)
    vid = version_id_of(row)
    if qid and vid:
        return f"{_safe_token(qid)}{IDENTITY_SEP}{_safe_token(vid)}"
    if qid:
        return _safe_token(qid)
    return f"row_{int(idx):04d}"


def ensure_gds_id_column(df: pd.DataFrame) -> pd.DataFrame:
    """Fill ``gds_id`` from ``batch_line_id`` (same key LMM checkpoint uses for joins)."""
    if df is None or df.empty:
        return df
    out = df.copy()
    if "gds_id" not in out.columns:
        out["gds_id"] = [batch_line_id(row, idx) for idx, row in out.iterrows()]
        return out
    for idx, row in out.iterrows():
        if not normalize_field(row.get("gds_id")):
            bid = normalize_field(row.get("batch_line_id")) or batch_line_id(row, idx)
            out.at[idx, "gds_id"] = bid
    return out


def split_duplicate_questions(df):
    """(kept, duplicates): first row per question_id + version_id stays; later repeats go to duplicates.

    Rows without both ids are kept so ingest can dead-letter them as missing_identity.
    """
    import pandas as pd

    if df is None or df.empty:
        return df, pd.DataFrame(columns=list(getattr(df, "columns", [])))
    keys = []
    for _, row in df.iterrows():
        qid = normalize_field(row.get("question_id")) or normalize_field(row.get("id"))
        vid = normalize_field(row.get("version_id"))
        keys.append(f"{qid}{IDENTITY_SEP}{vid}" if qid and vid else None)
    key = pd.Series(keys, index=df.index, dtype=object)
    dup_mask = key.notna() & key.duplicated(keep="first")
    dups = df.loc[dup_mask].copy()
    if not dups.empty:
        dups.insert(0, "duplicate_of", key[dup_mask].values)
    return df.loc[~dup_mask].copy(), dups


def pick(row, *columns: str) -> str:
    for col in columns:
        if col in getattr(row, "index", []) or (isinstance(row, dict) and col in row):
            text = normalize_field(row.get(col) if hasattr(row, "get") else row[col])
            if text:
                return text
    return ""


def map_gds_dataframe(df: pd.DataFrame) -> pd.DataFrame:
    """Copy alias columns onto canonical names; title-case subject; ensure working cols."""
    out = df.copy()
    for canonical, aliases in COLUMN_ALIASES.items():
        if canonical in out.columns and out[canonical].astype(str).str.strip().ne("").any():
            continue
        series = None
        for alias in aliases:
            if alias in out.columns:
                series = out[alias]
                break
        if series is not None:
            out[canonical] = series
        elif canonical not in out.columns:
            out[canonical] = ""
    if "question_id" not in out.columns or out["question_id"].astype(str).str.strip().eq("").all():
        if "id" in out.columns:
            out["question_id"] = out["id"]
    if "question_id" in out.columns and (
        "id" not in out.columns or out["id"].astype(str).str.strip().eq("").all()
    ):
        out["id"] = out["question_id"]
    if "version_id" not in out.columns:
        out["version_id"] = ""
    if "subject_raw" not in out.columns and "subject" in out.columns:
        out["subject_raw"] = out["subject"]
    if "subject" in out.columns or "subject_raw" in out.columns:
        from subject_map import canonicalize_subject

        raw = out["subject_raw"] if "subject_raw" in out.columns else out["subject"]
        out["subject"] = raw.map(canonicalize_subject)
    for col in PIPELINE_WORKING_COLUMNS:
        if col not in out.columns:
            out[col] = ""
        else:
            out[col] = out[col].fillna("").astype(object)
    return out.reset_index(drop=True)


def load_input_csv(path: Path | str) -> pd.DataFrame:
    return map_gds_dataframe(pd.read_csv(path))


def load_input_clickhouse(
    *,
    limit: int | None = None,
    stream: str | None = None,
    require_vtag: bool = False,
    after_id: str | None = None,
    pull: int | None = None,
) -> pd.DataFrame:
    """Servable rows from ClickHouse (allowed solution_tag) → pipeline column names.

    `pull` overrides how many raw rows are fetched per CH query (per-track quotas need more than `limit`).

    When `wave_runner ingest --limit N` is used without per-track quotas, the runner sets `limit=None` here and applies N after ingest gates (see `wave_runner.py`).
    """
    from bot_agent_clickhouse import load_servable_for_pipeline

    if pull is None:
        pull = None if limit is None else max(int(limit) * 4, int(limit))
    mapped = map_gds_dataframe(
        load_servable_for_pipeline(
            limit=pull,
            stream=stream,
            require_vtag=require_vtag,
            after_id=after_id,
        )
    )
    from subject_map import SERVED_SUBJECTS

    served = mapped[mapped["subject"].astype(str).isin(SERVED_SUBJECTS)].copy()
    dropped = len(mapped) - len(served)
    print(
        f"subject filter: kept {len(served)} served "
        f"(Physics/Chemistry/Maths/Biology), dropped {dropped} ignored"
    )
    if not served.empty:
        print(served["subject"].value_counts().to_string())
    if limit is not None:
        served = served.head(int(limit))
        if len(served) < int(limit):
            print(
                f"warning: only {len(served)} served rows after filter "
                f"(asked --limit {limit}). Raise --limit or check stream mix."
            )
    return served.reset_index(drop=True)


BIO_SUBJECTS = {"Biology"}
PCM_SUBJECTS = {"Physics", "Chemistry", "Maths"}


def take_per_track(df: pd.DataFrame, *, bio_n: int | None, pcm_n: int | None) -> pd.DataFrame:
    """First bio_n Biology rows and first pcm_n Physics/Chemistry/Maths rows, in fetch order.

    None means no cap for that track; 0 means take none.
    """
    subj = df["subject"].astype(str).str.strip()
    keep = pd.Series(False, index=df.index)
    for name, subjects, n in (("Bio", BIO_SUBJECTS, bio_n), ("PCM", PCM_SUBJECTS, pcm_n)):
        track = subj.isin(subjects)
        idx = df.index[track] if n is None else df.index[track][: int(n)]
        keep.loc[idx] = True
        if n is not None and len(idx) < int(n):
            print(f"warning: only {len(idx)} {name} rows in this pull (wanted {n}). Raise --pull or check the stream.")
    return df.loc[keep].reset_index(drop=True)


def load_pipeline_csv(path: Path | str) -> pd.DataFrame:
    """Reload the working table and recast empty pipeline columns to object (not float64)."""
    return map_gds_dataframe(pd.read_csv(path))


def shard_dataframe(df: pd.DataFrame, n: int | None) -> pd.DataFrame:
    """Stratified-by-subject sample for the 20-row rehearsal; n=None keeps all rows."""
    if n is None or n >= len(df):
        return df.reset_index(drop=True)
    if "subject" not in df.columns:
        return df.head(n).reset_index(drop=True)
    parts = []
    grouped = list(df.groupby("subject", sort=False))
    if not grouped:
        return df.head(n).reset_index(drop=True)
    per = max(1, n // len(grouped))
    taken_pos: set[int] = set()
    for _, g in grouped:
        chunk = g.head(per)
        parts.append(chunk)
        taken_pos.update(chunk.index.tolist())
    out = pd.concat(parts, ignore_index=False)
    if len(out) < n:
        rest = df.loc[~df.index.isin(taken_pos)].head(n - len(out))
        out = pd.concat([out, rest])
    return out.head(n).reset_index(drop=True)


def shard_dataframe_by_counts(df: pd.DataFrame, per_subject: dict[str, int]) -> pd.DataFrame:
    """Take N rows per subject title (e.g. Chemistry=10, Biology=20). Order follows per_subject keys."""
    if not per_subject:
        return df.reset_index(drop=True)
    parts: list[pd.DataFrame] = []
    for subject_key, n in per_subject.items():
        if n <= 0:
            continue
        title = title_subject(subject_key)
        sub = df[df["subject"].astype(str).str.strip().str.lower() == title.lower()]
        if sub.empty:
            sub = df[df["subject"].astype(str).str.strip().str.lower() == subject_key.strip().lower()]
        chunk = sub.head(int(n))
        if len(chunk) < int(n):
            print(f"Warning: {title or subject_key} only has {len(chunk)} rows (wanted {n})")
        parts.append(chunk)
    if not parts:
        return df.head(0).reset_index(drop=True)
    return pd.concat(parts, ignore_index=False).reset_index(drop=True)
