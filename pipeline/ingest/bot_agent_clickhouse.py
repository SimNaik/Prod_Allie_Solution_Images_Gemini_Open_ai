"""Read servable rows from quantum_data.bot_agent_qb_question_solutions for the SVG pipeline."""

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
from typing import Any

import pandas as pd

from ch_row_unpack import enrich_bot_agent_dataframe
from clickhouse_client import get_clickhouse_client

TABLE = "quantum_data.bot_agent_qb_question_solutions"
TABLE_SHORT = "bot_agent_qb_question_solutions"

ALLOWED_SOLUTION_TAGS = ("unified_prompt_mpv_verified_solution",)
LEGACY_SOLUTION_TAG = "base_solution_v1"
AUDIT_SOLUTION_TAGS = (
    "unified_prompt_mpv_verified_solution",
    LEGACY_SOLUTION_TAG,
)

_TAG_LIST_SQL = ", ".join(f"'{t}'" for t in ALLOWED_SOLUTION_TAGS)


def servable_where_for_tags(solution_tags: tuple[str, ...]) -> str:
    tag_sql = ", ".join(f"'{t}'" for t in solution_tags)
    return f"""
processing_status = 'solution_generation_completed'
AND is_servable = 1
AND solution_tag IN ({tag_sql})
""".strip()


SERVABLE_WHERE = servable_where_for_tags(ALLOWED_SOLUTION_TAGS)

# ReplacingMergeTree (and similar): read with FINAL so unmerged parts do not
# surface duplicate (question_id, version_id) rows to the pipeline.
SERVABLE_FROM = f"{TABLE} AS baqqs FINAL"

# question_id stays as its own column. Pipeline `id` is a copy for older code.
# ClickHouse also has UInt64 `id` — renamed to ch_row_id so it is not confused
# with question_id.
CLICKHOUSE_TO_PIPELINE_RENAME: dict[str, str] = {
    "id": "ch_row_id",
    "image_url": "question_img_url",
}


def fetch_column_schema(client: Any | None = None) -> pd.DataFrame:
    client = client or get_clickhouse_client()
    result = client.query(
        f"""
        SELECT name, type, default_kind, comment
        FROM system.columns
        WHERE database = 'quantum_data'
          AND table = '{TABLE_SHORT}'
        ORDER BY position
        """
    )
    return pd.DataFrame(
        result.result_rows,
        columns=["name", "type", "default_kind", "comment"],
    )


def count_for_where(where: str, client: Any | None = None) -> int:
    client = client or get_clickhouse_client()
    result = client.query(
        f"""
        SELECT count() AS n
        FROM {SERVABLE_FROM}
        WHERE {where}
        """
    )
    return int(result.result_rows[0][0])


def fetch_servable_sample(limit: int = 3, client: Any | None = None) -> pd.DataFrame:
    client = client or get_clickhouse_client()
    result = client.query(
        f"""
        SELECT *
        FROM {SERVABLE_FROM}
        WHERE {SERVABLE_WHERE}
        LIMIT {int(limit)}
        """
    )
    return pd.DataFrame(result.result_rows, columns=result.column_names)


def load_servable_identity_chunk(
    *,
    solution_tags: tuple[str, ...],
    limit: int,
    after_id: str | None = None,
    stream: str | None = None,
    client: Any | None = None,
) -> pd.DataFrame:
    """Lightweight paginated pull: question_id, version_id, stream (audit scripts only)."""
    client = client or get_clickhouse_client()
    where = servable_where_for_tags(solution_tags)
    extra: list[str] = [diagram_flag_unset_sql()]
    if stream:
        safe_stream = stream.replace("'", "''")
        extra.append(f"stream = '{safe_stream}'")
    if after_id:
        from gds_schema import parse_identity_key

        after_qid, after_vid = parse_identity_key(after_id)
        safe_q = after_qid.replace("'", "''")
        if after_vid:
            safe_v = after_vid.replace("'", "''")
            extra.append(
                f"(question_id > '{safe_q}' OR (question_id = '{safe_q}' AND version_id > '{safe_v}'))"
            )
        elif after_qid:
            extra.append(f"question_id > '{safe_q}'")
    if extra:
        where = f"{where}\nAND " + "\nAND ".join(extra)
    result = client.query(
        f"""
        SELECT question_id, version_id, stream
        FROM {SERVABLE_FROM}
        WHERE {where}
        ORDER BY question_id, version_id
        LIMIT {int(limit)}
        """
    )
    return pd.DataFrame(result.result_rows, columns=result.column_names)


# Columns needed for ingest gates in plan-ingest (avoid SELECT * / heavy blobs on CH).
INGEST_PLAN_SELECT_COLUMNS = (
    "question_id",
    "version_id",
    "stream",
    "vtag_id",
    "meta_process_response",
    "bot_get_solution_response",
)

# Full ingest: plan columns + question image URL (skip SELECT * / job_meta on CH).
INGEST_SELECT_COLUMNS = INGEST_PLAN_SELECT_COLUMNS + ("image_url",)


def diagram_flag_unset_sql() -> str:
    """Rows whose job_meta diagram_required is neither true nor false.

    Keeps the remainder: the flag is missing or blank. Drops JSON true/yes/1
    and JSON false/no/0.
    """
    job = "ifNull(job_meta, '')"
    raw = f"lower(JSONExtractRaw({job}, 'image_job_meta', 'diagram_required'))"
    as_string = f"lower(JSONExtractString({job}, 'image_job_meta', 'diagram_required'))"
    is_true = (
        f"({raw} = 'true' "
        f"OR JSONExtractBool({job}, 'image_job_meta', 'diagram_required') "
        f"OR {as_string} IN ('true', 'yes', '1'))"
    )
    is_false = f"({raw} = 'false' OR {as_string} IN ('false', 'no', '0'))"
    return f"NOT {is_true} AND NOT {is_false}"


def _servable_where_extras(
    *,
    stream: str | None,
    require_vtag: bool,
    after_id: str | None,
) -> list[str]:
    extra: list[str] = [diagram_flag_unset_sql()]
    if stream:
        safe_stream = stream.replace("'", "''")
        extra.append(f"stream = '{safe_stream}'")
    if require_vtag:
        extra.append("vtag_id IS NOT NULL AND length(trim(vtag_id)) > 0")
    if after_id:
        from gds_schema import parse_identity_key

        after_qid, after_vid = parse_identity_key(after_id)
        safe_q = after_qid.replace("'", "''")
        if after_vid:
            safe_v = after_vid.replace("'", "''")
            extra.append(
                f"(question_id > '{safe_q}' OR (question_id = '{safe_q}' AND version_id > '{safe_v}'))"
            )
        elif after_qid:
            extra.append(f"question_id > '{safe_q}'")
    return extra


def _servable_select_query(
    *,
    select_sql: str,
    where: str,
    limit_sql: str,
    subject_in_list: str | None,
) -> str:
    """Build SELECT; optional WHERE on canonical subject (same row scan as ingest cursor + LIMIT)."""
    if subject_in_list:
        from clickhouse_subject import canonical_subject_from_meta_sql

        canon = canonical_subject_from_meta_sql("meta_process_response")
        where = f"{where}\nAND ({canon}) IN ({subject_in_list})"
    return f"""
        SELECT {select_sql}
        FROM {SERVABLE_FROM}
        WHERE {where}
        ORDER BY question_id, version_id
        {limit_sql}
        """


def load_servable_for_pipeline(
    *,
    limit: int | None = None,
    stream: str | None = None,
    require_vtag: bool = False,
    after_id: str | None = None,
    client: Any | None = None,
    select_columns: tuple[str, ...] | None = None,
) -> pd.DataFrame:
    """Pull servable rows (allowed solution_tag); rename known columns for gds_schema.map_gds_dataframe."""
    from clickhouse_subject import served_subjects_ch_in_list

    client = client or get_clickhouse_client()
    limit_sql = f"LIMIT {int(limit)}" if limit is not None else ""
    extra = _servable_where_extras(stream=stream, require_vtag=require_vtag, after_id=after_id)
    where = SERVABLE_WHERE
    if extra:
        where = f"{SERVABLE_WHERE}\nAND " + "\nAND ".join(extra)
    select_sql = "*"
    if select_columns:
        select_sql = ", ".join(select_columns)
    query = _servable_select_query(
        select_sql=select_sql,
        where=where,
        limit_sql=limit_sql,
        subject_in_list=served_subjects_ch_in_list(),
    )
    result = client.query(query)
    df = pd.DataFrame(result.result_rows, columns=result.column_names)
    rename = {k: v for k, v in CLICKHOUSE_TO_PIPELINE_RENAME.items() if k in df.columns}
    if rename:
        df = df.rename(columns=rename)
    if "question_id" in df.columns:
        df["id"] = df["question_id"]
    if "question_img_url" in df.columns and "static_image_url" not in df.columns:
        df["static_image_url"] = df["question_img_url"]
    df = enrich_bot_agent_dataframe(df)
    return df


def load_servable_for_ingest_plan(
    *,
    limit: int,
    stream: str | None = None,
    require_vtag: bool = False,
    after_id: str | None = None,
    client: Any | None = None,
) -> pd.DataFrame:
    """Lightweight servable page for plan-ingest only (ingest gates, not full working row)."""
    return load_servable_for_pipeline(
        limit=limit,
        stream=stream,
        require_vtag=require_vtag,
        after_id=after_id,
        client=client,
        select_columns=INGEST_PLAN_SELECT_COLUMNS,
    )


def load_servable_for_ingest(
    *,
    limit: int,
    stream: str | None = None,
    require_vtag: bool = False,
    after_id: str | None = None,
    client: Any | None = None,
) -> pd.DataFrame:
    """Servable page for wave ingest (gates + images); avoids SELECT * on ClickHouse."""
    return load_servable_for_pipeline(
        limit=limit,
        stream=stream,
        require_vtag=require_vtag,
        after_id=after_id,
        client=client,
        select_columns=INGEST_SELECT_COLUMNS,
    )


def _identity_pair_where_clauses(pairs: list[tuple[str, str]]) -> str:
    clauses: list[str] = []
    for qid, vid in pairs:
        sq = str(qid).replace("'", "''")
        sv = str(vid).replace("'", "''")
        clauses.append(f"(question_id = '{sq}' AND version_id = '{sv}')")
    return " OR ".join(clauses)


def load_servable_for_identity_pairs(
    pairs: list[tuple[str, str]],
    *,
    stream: str,
    client: Any | None = None,
) -> pd.DataFrame:
    """Fetch servable ingest columns for explicit (question_id, version_id) pairs — no stream scan."""
    if not pairs:
        return pd.DataFrame()
    client = client or get_clickhouse_client()
    safe_stream = stream.replace("'", "''")
    or_sql = _identity_pair_where_clauses(pairs)
    select_sql = ", ".join(INGEST_SELECT_COLUMNS)
    query = f"""
        SELECT {select_sql}
        FROM {SERVABLE_FROM}
        WHERE {SERVABLE_WHERE}
        AND stream = '{safe_stream}'
        AND ({or_sql})
        ORDER BY question_id, version_id
    """
    result = client.query(query)
    df = pd.DataFrame(result.result_rows, columns=result.column_names)
    rename = {k: v for k, v in CLICKHOUSE_TO_PIPELINE_RENAME.items() if k in df.columns}
    if rename:
        df = df.rename(columns=rename)
    if "question_id" in df.columns:
        df["id"] = df["question_id"]
    return enrich_bot_agent_dataframe(df)


def write_schema_csv(path: Path | str, client: Any | None = None) -> Path:
    path = Path(path)
    schema = fetch_column_schema(client)
    path.parent.mkdir(parents=True, exist_ok=True)
    schema.to_csv(path, index=False)
    return path


def fetch_processing_status_breakdown(client: Any | None = None) -> pd.DataFrame:
    client = client or get_clickhouse_client()
    result = client.query(
        f"""
        SELECT processing_status, solution_tag, is_servable, count() AS n
        FROM {TABLE}
        GROUP BY processing_status, solution_tag, is_servable
        ORDER BY n DESC
        LIMIT 50
        """
    )
    return pd.DataFrame(
        result.result_rows,
        columns=["processing_status", "solution_tag", "is_servable", "n"],
    )


def fetch_servable_field_fill_rates(client: Any | None = None) -> pd.DataFrame:
    """Non-empty rate per column on the servable slice (ALLOWED_SOLUTION_TAGS)."""
    client = client or get_clickhouse_client()
    schema = fetch_column_schema(client)
    rows: list[dict[str, Any]] = []
    for name, typ, _, _ in schema.itertuples(index=False, name=None):
        # Skip heavy JSON blobs in fill-rate scan unless small sample — use length>0
        safe = name.replace("`", "")
        try:
            result = client.query(
                f"""
                SELECT
                    count() AS total,
                    countIf(length(toString(`{safe}`)) > 0) AS non_empty
                FROM {SERVABLE_FROM}
                WHERE {SERVABLE_WHERE}
                """
            )
            total, non_empty = result.result_rows[0]
            rows.append(
                {
                    "column": name,
                    "type": typ,
                    "non_empty": int(non_empty),
                    "total": int(total),
                    "pct_non_empty": round(100.0 * non_empty / total, 1) if total else 0.0,
                }
            )
        except Exception as exc:  # noqa: BLE001
            rows.append(
                {
                    "column": name,
                    "type": typ,
                    "non_empty": -1,
                    "total": -1,
                    "pct_non_empty": -1.0,
                    "note": str(exc)[:200],
                }
            )
    return pd.DataFrame(rows).sort_values("pct_non_empty", ascending=False)


def count_all_rows(client: Any | None = None) -> int:
    client = client or get_clickhouse_client()
    result = client.query(f"SELECT count() FROM {TABLE}")
    return int(result.result_rows[0][0])


def _where_sql(extra_where: str | None) -> str:
    if not extra_where:
        return ""
    return f"WHERE {extra_where.strip()}"


def fetch_stream_counts(
    client: Any | None = None, *, where: str | None = None, use_final: bool = False
) -> pd.DataFrame:
    client = client or get_clickhouse_client()
    from_clause = SERVABLE_FROM if use_final else TABLE
    result = client.query(
        f"""
        SELECT stream, count() AS n
        FROM {from_clause}
        {_where_sql(where)}
        GROUP BY stream
        ORDER BY n DESC
        """
    )
    return pd.DataFrame(result.result_rows, columns=["stream", "n"])


def fetch_servable_stream_counts(
    client: Any | None = None,
    *,
    solution_tags: tuple[str, ...] | None = None,
) -> pd.DataFrame:
    """Servable slice on ``FINAL``. Default tags = prod ``ALLOWED_SOLUTION_TAGS``."""
    where = servable_where_for_tags(solution_tags or ALLOWED_SOLUTION_TAGS)
    return fetch_stream_counts(client, where=where, use_final=True)


def fetch_servable_stream_solution_tag_counts(
    client: Any | None = None,
    *,
    solution_tags: tuple[str, ...] | None = None,
) -> pd.DataFrame:
    """Per stream × solution_tag on ``FINAL``."""
    client = client or get_clickhouse_client()
    where = servable_where_for_tags(solution_tags or AUDIT_SOLUTION_TAGS)
    result = client.query(
        f"""
        SELECT stream, solution_tag, count() AS n_rows
        FROM {SERVABLE_FROM}
        WHERE {where}
        GROUP BY stream, solution_tag
        ORDER BY stream, solution_tag
        """
    )
    return pd.DataFrame(result.result_rows, columns=["stream", "solution_tag", "n_rows"])


def fetch_stream_vtag_solution_breakdown(
    client: Any | None = None, *, where: str | None = None
) -> pd.DataFrame:
    """Per stream: rows, rows with vtag_id, distinct vtag_id, breakdown by solution_tag."""
    client = client or get_clickhouse_client()
    result = client.query(
        f"""
        SELECT
            stream,
            solution_tag,
            count() AS n_rows,
            countIf(vtag_id IS NOT NULL AND length(trim(vtag_id)) > 0) AS n_with_vtag,
            uniqExact(vtag_id) AS distinct_vtag_ids
        FROM {TABLE}
        {_where_sql(where)}
        GROUP BY stream, solution_tag
        ORDER BY stream, n_rows DESC
        """
    )
    return pd.DataFrame(
        result.result_rows,
        columns=["stream", "solution_tag", "n_rows", "n_with_vtag", "distinct_vtag_ids"],
    )


def fetch_ocr_text_stats(client: Any | None = None, *, where: str | None = None) -> pd.DataFrame:
    """
    OCR lives in meta_process_response (JSON). Count non-empty meta and JSON ocr-ish fields.
    """
    client = client or get_clickhouse_client()
    result = client.query(
        f"""
        SELECT
            count() AS total_rows,
            countIf(
                meta_process_response IS NOT NULL
                AND length(trim(meta_process_response)) > 0
            ) AS has_meta_process_response,
            countIf(
                positionCaseInsensitive(coalesce(meta_process_response, ''), 'ocr') > 0
            ) AS meta_contains_ocr_key,
            countIf(
                length(trim(coalesce(
                    JSONExtractString(meta_process_response, 'ocr_text'), ''
                ))) > 0
            ) AS json_ocr_text_nonempty,
            countIf(
                length(trim(coalesce(
                    JSONExtractString(meta_process_response, 'current_input_image_ocr'), ''
                ))) > 0
            ) AS json_current_input_image_ocr_nonempty
        FROM {TABLE}
        {_where_sql(where)}
        """
    )
    cols = [
        "total_rows",
        "has_meta_process_response",
        "meta_contains_ocr_key",
        "json_ocr_text_nonempty",
        "json_current_input_image_ocr_nonempty",
    ]
    return pd.DataFrame([result.result_rows[0]], columns=cols)


def fetch_status_created_updated_breakdown(
    client: Any | None = None, *, where: str | None = None
) -> dict[str, pd.DataFrame]:
    client = client or get_clickhouse_client()
    out: dict[str, pd.DataFrame] = {}
    for label, col in (
        ("processing_status", "processing_status"),
        ("created_by", "created_by"),
        ("updated_by", "updated_by"),
    ):
        result = client.query(
            f"""
            SELECT `{col}` AS value, count() AS n
            FROM {TABLE}
            {_where_sql(where)}
            GROUP BY `{col}`
            ORDER BY n DESC
            """
        )
        out[label] = pd.DataFrame(result.result_rows, columns=["value", "n"])
    return out


def fetch_vtag_summary(client: Any | None = None, *, where: str | None = None) -> pd.DataFrame:
    """Single-row summary: rows with vtag_id and distinct vtag_id count."""
    client = client or get_clickhouse_client()
    result = client.query(
        f"""
        SELECT
            count() AS n_rows,
            countIf(vtag_id IS NOT NULL AND length(trim(vtag_id)) > 0) AS n_with_vtag,
            uniqExact(vtag_id) AS distinct_vtag_ids
        FROM {TABLE}
        {_where_sql(where)}
        """
    )
    return pd.DataFrame(
        [result.result_rows[0]],
        columns=["n_rows", "n_with_vtag", "distinct_vtag_ids"],
    )


def pipeline_column_coverage(schema_df: pd.DataFrame) -> pd.DataFrame:
    """Map ClickHouse columns to gds_schema.COLUMN_ALIASES expectations."""
    from gds_schema import COLUMN_ALIASES

    ch_names = set(schema_df["name"].astype(str))
    rows: list[dict[str, str]] = []
    for canonical, aliases in COLUMN_ALIASES.items():
        found = [a for a in aliases if a in ch_names]
        extra = [c for c in CLICKHOUSE_TO_PIPELINE_RENAME if c in ch_names]
        rows.append(
            {
                "pipeline_column": canonical,
                "aliases_in_ch": ", ".join(found) if found else "(none)",
                "rename_map": ", ".join(
                    f"{k}->{v}" for k, v in CLICKHOUSE_TO_PIPELINE_RENAME.items() if k in ch_names and v == canonical
                ),
            }
        )
    if "id" not in {r["pipeline_column"] for r in rows}:
        id_src = "question_id" if "question_id" in ch_names else ""
        rows.insert(
            0,
            {
                "pipeline_column": "batch_line_id",
                "aliases_in_ch": "question_id + version_id",
                "rename_map": "id(UInt64)->ch_row_id; id(pipeline)=question_id",
            },
        )
        rows.insert(0, {"pipeline_column": "id", "aliases_in_ch": id_src, "rename_map": "copy of question_id"})
    return pd.DataFrame(rows)
