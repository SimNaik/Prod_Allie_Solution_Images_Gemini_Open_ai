"""Token + latency tracking for final_pipeline.ipynb.

Writes a companion CSV (e.g. PCMB_500_pipeline_metrics.csv) aligned by row_index
with the main pipeline output CSV.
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

from pathlib import Path
from typing import Any

import pandas as pd

# Step prefixes → column stem (each step gets _input_token, _output_token, _thinking_token, _latency)
PREFIX_CLASSIFIER = "classifier_3.1"
PREFIX_PCM = "pcm_3.5_flash"
PREFIX_BIO_IMAGE = "bio_gpt_2"
PREFIX_SOLUTION_PLACEMENT = "solution_placement"
PREFIX_VERIFIER = "verifier"
PREFIX_PCM_RETRY = "pcm_retry"
PREFIX_BIO_RETRY = "bio_retry"
PREFIX_VERIFIER_RETRY = "verifier_retry"

ALL_PREFIXES = (
    PREFIX_CLASSIFIER,
    PREFIX_PCM,
    PREFIX_BIO_IMAGE,
    PREFIX_SOLUTION_PLACEMENT,
    PREFIX_VERIFIER,
    PREFIX_PCM_RETRY,
    PREFIX_BIO_RETRY,
    PREFIX_VERIFIER_RETRY,
)

SUFFIXES = ("input_token", "output_token", "thinking_token", "latency")


def metrics_csv_path(pipeline_csv: Path | str) -> Path:
    path = Path(pipeline_csv)
    return path.with_name(f"{path.stem}_metrics{path.suffix}")


def all_metric_columns() -> list[str]:
    cols = ["row_index"]
    for prefix in ALL_PREFIXES:
        for suffix in SUFFIXES:
            cols.append(f"{prefix}_{suffix}")
    return cols


def _blank_metrics_row() -> dict[str, Any]:
    row: dict[str, Any] = {"row_index": ""}
    for prefix in ALL_PREFIXES:
        for suffix in SUFFIXES:
            row[f"{prefix}_{suffix}"] = ""
    return row


def load_metrics_df(metrics_path: Path | str, n_rows: int) -> pd.DataFrame:
    """Load or create a metrics frame with one row per pipeline row (0 .. n_rows-1)."""
    metrics_path = Path(metrics_path)
    cols = all_metric_columns()

    if metrics_path.is_file():
        df = pd.read_csv(metrics_path, low_memory=False)
        for col in cols:
            if col not in df.columns:
                df[col] = ""
        df = df[cols]
        if len(df) < n_rows:
            extra = pd.DataFrame([_blank_metrics_row() for _ in range(n_rows - len(df))])
            df = pd.concat([df, extra], ignore_index=True)
        elif len(df) > n_rows:
            df = df.iloc[:n_rows].reset_index(drop=True)
    else:
        rows = [_blank_metrics_row() for _ in range(n_rows)]
        for i, row in enumerate(rows):
            row["row_index"] = i
        df = pd.DataFrame(rows, columns=cols)

    df["row_index"] = range(n_rows)
    for col in cols:
        if col == "row_index":
            continue
        df[col] = df[col].fillna("").astype(str)
    return df


def save_metrics_df(metrics_df: pd.DataFrame, metrics_path: Path | str) -> None:
    metrics_path = Path(metrics_path)
    metrics_df.to_csv(metrics_path, index=False)


def pipeline_row_index(row, local_index: int) -> int:
    """Map subset/local index → pipeline row_index (uses _pipeline_idx when present)."""
    if hasattr(row, "index") and "_pipeline_idx" in row.index:
        raw = row.get("_pipeline_idx")
        if raw is not None and str(raw).strip() != "":
            try:
                return int(raw)
            except (TypeError, ValueError):
                pass
    return int(local_index)


def pipeline_row_png_name(pipeline_idx: int) -> str:
    """Diagram PNG filename keyed by pipeline CSV row (same convention as pcm_diagrams/)."""
    return f"row_{int(pipeline_idx):04d}.png"


def pipeline_row_png_path(out_dir, pipeline_idx: int):
    """Full path for a pipeline-row diagram PNG."""
    from pathlib import Path

    return Path(out_dir) / pipeline_row_png_name(pipeline_idx)


def gpt_image_path_matches_pipeline_row(path_str: str, pipeline_idx: int) -> bool:
    """True when path basename matches row_{pipeline_idx:04d}.png."""
    from pathlib import Path

    path = Path(str(path_str or "").strip())
    return path.name == pipeline_row_png_name(pipeline_idx)


def bio_gpt_image_path_valid(row, pipeline_idx: int | None = None) -> bool:
    """True when row has an on-disk gpt_image_path named for its pipeline row."""
    from pathlib import Path

    if pipeline_idx is None:
        if hasattr(row, "index") and "_pipeline_idx" in row.index:
            pipeline_idx = int(row.get("_pipeline_idx"))
        else:
            return False
    path = Path(str(row.get("gpt_image_path", "") or "").strip())
    return path.is_file() and gpt_image_path_matches_pipeline_row(str(path), pipeline_idx)


def set_step_metrics(
    metrics_df: pd.DataFrame,
    row_index: int,
    prefix: str,
    *,
    input_token: Any = "",
    output_token: Any = "",
    thinking_token: Any = "",
    latency: Any = "",
) -> None:
    if row_index < 0 or row_index >= len(metrics_df):
        return
    metrics_df.at[row_index, f"{prefix}_input_token"] = _fmt_token(input_token)
    metrics_df.at[row_index, f"{prefix}_output_token"] = _fmt_token(output_token)
    metrics_df.at[row_index, f"{prefix}_thinking_token"] = _fmt_token(thinking_token)
    metrics_df.at[row_index, f"{prefix}_latency"] = _fmt_latency(latency)


def _fmt_token(value: Any) -> str:
    if value is None or value == "":
        return ""
    if isinstance(value, float) and pd.isna(value):
        return ""
    try:
        return str(int(value))
    except (TypeError, ValueError):
        return str(value)


def _fmt_latency(seconds: Any) -> str:
    if seconds is None or seconds == "":
        return ""
    if isinstance(seconds, float) and pd.isna(seconds):
        return ""
    try:
        return f"{float(seconds):.3f}"
    except (TypeError, ValueError):
        return str(seconds)


def gemini_usage(response, latency_s: float) -> dict[str, Any]:
    """Extract token counts from a google.genai GenerateContentResponse."""
    um = getattr(response, "usage_metadata", None)
    input_t = getattr(um, "prompt_token_count", "") if um else ""
    output_t = getattr(um, "candidates_token_count", "") if um else ""
    thinking_t = getattr(um, "thoughts_token_count", "") if um else ""
    return {
        "input_token": input_t,
        "output_token": output_t,
        "thinking_token": thinking_t,
        "latency": latency_s,
    }


def openai_chat_usage(response, latency_s: float) -> dict[str, Any]:
    usage = getattr(response, "usage", None)
    if not usage:
        return {"input_token": "", "output_token": "", "thinking_token": "", "latency": latency_s}
    input_t = getattr(usage, "prompt_tokens", "") or getattr(usage, "input_tokens", "")
    output_t = getattr(usage, "completion_tokens", "") or getattr(usage, "output_tokens", "")
    thinking_t = ""
    details = getattr(usage, "completion_tokens_details", None)
    if details:
        thinking_t = getattr(details, "reasoning_tokens", "") or ""
    return {
        "input_token": input_t,
        "output_token": output_t,
        "thinking_token": thinking_t,
        "latency": latency_s,
    }


def openai_image_usage(response, latency_s: float) -> dict[str, Any]:
    """gpt-image-* responses may omit token usage — record latency always."""
    usage = getattr(response, "usage", None)
    input_t = output_t = thinking_t = ""
    if usage:
        input_t = getattr(usage, "input_tokens", "") or getattr(usage, "prompt_tokens", "")
        output_t = getattr(usage, "output_tokens", "") or getattr(usage, "completion_tokens", "")
    return {
        "input_token": input_t,
        "output_token": output_t,
        "thinking_token": thinking_t,
        "latency": latency_s,
    }


def apply_usage(metrics_df: pd.DataFrame, row_index: int, prefix: str, usage: dict[str, Any]) -> None:
    set_step_metrics(
        metrics_df,
        row_index,
        prefix,
        input_token=usage.get("input_token", ""),
        output_token=usage.get("output_token", ""),
        thinking_token=usage.get("thinking_token", ""),
        latency=usage.get("latency", ""),
    )


def _metric_filled(series: pd.Series) -> pd.Series:
    return series.fillna("").astype(str).str.strip().ne("")


def audit_step_metrics(metrics_df: pd.DataFrame, prefix: str) -> dict[str, int]:
    """Summarize logged token/latency counts for one pipeline step prefix."""
    latency_col = f"{prefix}_latency"
    input_col = f"{prefix}_input_token"
    output_col = f"{prefix}_output_token"
    thinking_col = f"{prefix}_thinking_token"

    latency = _metric_filled(metrics_df.get(latency_col, pd.Series(dtype=str)))
    input_token = _metric_filled(metrics_df.get(input_col, pd.Series(dtype=str)))
    output_token = _metric_filled(metrics_df.get(output_col, pd.Series(dtype=str)))
    thinking_token = _metric_filled(metrics_df.get(thinking_col, pd.Series(dtype=str)))

    return {
        "latency": int(latency.sum()),
        "input_token": int(input_token.sum()),
        "output_token": int(output_token.sum()),
        "thinking_token": int(thinking_token.sum()),
        "latency_missing_input": int((latency & ~input_token).sum()),
    }
