"""Per-stage token + wall-clock logs, and scale-up from a 6k trial to 6 lakh rows."""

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
from dataclasses import dataclass, fields
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable

import pandas as pd

USAGE_CSV_NAME = "wave_usage.csv"
ESTIMATE_JSON_NAME = "scale_estimate.json"

USAGE_COLUMNS = [
    "ts",
    "wave_id",
    "run_id",
    "stage",
    "vendor",
    "n_rows",
    "n_ok",
    "elapsed_s",
    "input_tokens",
    "output_tokens",
    "thinking_tokens",
    "total_tokens",
    "enqueue_tokens_est",
    "n_images",
    "n_usage_lines",
    "token_source",
    "extra",
]

_INPUT_KEYS = {
    "prompttokencount",
    "prompt_token_count",
    "input_tokens",
    "inputtokens",
    "prompt_tokens",
}
_OUTPUT_KEYS = {
    "candidatestokencount",
    "candidates_token_count",
    "responsetokencount",
    "response_token_count",
    "output_tokens",
    "outputtokens",
    "completion_tokens",
}
_THINK_KEYS = {
    "thoughtstokencount",
    "thoughts_token_count",
    "reasoning_tokens",
    "thinking_tokens",
}
_TOTAL_KEYS = {
    "totaltokencount",
    "total_token_count",
    "total_tokens",
}
_USAGE_NEST_KEYS = {"usagemetadata", "usage_metadata", "usage"}


def _as_int(value: Any) -> int:
    if value is None or value is False:
        return 0
    if isinstance(value, bool):
        return 0
    try:
        if isinstance(value, float) and pd.isna(value):
            return 0
    except Exception:
        pass
    try:
        return int(value)
    except (TypeError, ValueError):
        return 0


def _norm_key(key: Any) -> str:
    return str(key or "").replace("-", "_").lower()


@dataclass
class UsageTotals:
    input_tokens: int = 0
    output_tokens: int = 0
    thinking_tokens: int = 0
    total_tokens: int = 0
    n_usage_lines: int = 0
    n_images: int = 0
    enqueue_tokens_est: int = 0
    token_source: str = ""

    def add(self, other: "UsageTotals") -> "UsageTotals":
        self.input_tokens += other.input_tokens
        self.output_tokens += other.output_tokens
        self.thinking_tokens += other.thinking_tokens
        self.total_tokens += other.total_tokens
        self.n_usage_lines += other.n_usage_lines
        self.n_images += other.n_images
        self.enqueue_tokens_est += other.enqueue_tokens_est
        if other.token_source and other.token_source not in self.token_source:
            self.token_source = ",".join(p for p in (self.token_source, other.token_source) if p)
        return self

    def fill_total(self) -> "UsageTotals":
        if self.total_tokens <= 0:
            self.total_tokens = self.input_tokens + self.output_tokens + self.thinking_tokens
        return self


def _collect_usage_nests(node: Any, out: list[dict]) -> None:
    if isinstance(node, dict):
        for key, val in node.items():
            if _norm_key(key) in _USAGE_NEST_KEYS and isinstance(val, dict):
                out.append(val)
            else:
                _collect_usage_nests(val, out)
    elif isinstance(node, list):
        for item in node:
            _collect_usage_nests(item, out)


def _read_usage_fields(blob: dict[str, Any]) -> UsageTotals:
    found = UsageTotals()
    for key, val in blob.items():
        nk = _norm_key(key)
        n = _as_int(val)
        if n and nk in _INPUT_KEYS:
            found.input_tokens += n
        elif n and nk in _OUTPUT_KEYS:
            found.output_tokens += n
        elif n and nk in _THINK_KEYS:
            found.thinking_tokens += n
        elif n and nk in _TOTAL_KEYS:
            found.total_tokens += n
    return found


def extract_usage_from_mapping(obj: Any) -> UsageTotals:
    """Pull Gemini/OpenAI usage fields from a nested prediction or response body."""
    found = UsageTotals()
    if not isinstance(obj, dict):
        return found
    nests: list[dict] = []
    _collect_usage_nests(obj, nests)
    blobs = nests or [obj]
    for blob in blobs:
        found.add(_read_usage_fields(blob))
    if found.input_tokens or found.output_tokens or found.thinking_tokens or found.total_tokens:
        found.n_usage_lines = 1
        found.token_source = "vendor_json"
        found.fill_total()
    else:
        found.n_usage_lines = 0
    return found


def sum_vertex_prediction_usage(paths: Iterable[Path | str]) -> UsageTotals:
    totals = UsageTotals(token_source="vertex_predictions")
    for path in paths:
        path = Path(path)
        if not path.is_file():
            continue
        try:
            lines = path.read_text(encoding="utf-8").splitlines()
        except OSError:
            continue
        for line in lines:
            line = line.strip()
            if not line:
                continue
            try:
                obj = json.loads(line)
            except json.JSONDecodeError:
                continue
            if isinstance(obj, dict):
                totals.add(extract_usage_from_mapping(obj))
    return totals.fill_total()


def sum_openai_body_usage(bodies: Iterable[dict[str, Any]]) -> UsageTotals:
    totals = UsageTotals(token_source="openai_image_body")
    for body in bodies:
        if isinstance(body, dict):
            part = extract_usage_from_mapping(body)
            if part.n_usage_lines:
                totals.add(part)
            totals.n_images += 1
    if totals.n_usage_lines == 0:
        totals.token_source = "openai_image_count"
    return totals.fill_total()


def usage_csv_path(wdir: Path | str) -> Path:
    return Path(wdir) / USAGE_CSV_NAME


def append_usage_event(wdir: Path | str, row: dict[str, Any]) -> Path:
    path = usage_csv_path(wdir)
    path.parent.mkdir(parents=True, exist_ok=True)
    record = {col: row.get(col, "") for col in USAGE_COLUMNS}
    if not record["ts"]:
        record["ts"] = datetime.now(timezone.utc).isoformat()
    for key in (
        "n_rows",
        "n_ok",
        "elapsed_s",
        "input_tokens",
        "output_tokens",
        "thinking_tokens",
        "total_tokens",
        "enqueue_tokens_est",
        "n_images",
        "n_usage_lines",
    ):
        record[key] = _as_int(record.get(key)) if key != "elapsed_s" else record.get(key) or 0
        if key == "elapsed_s":
            try:
                record[key] = round(float(row.get(key) or 0), 2)
            except (TypeError, ValueError):
                record[key] = 0.0
    df = pd.DataFrame([record])
    if path.is_file():
        prev = pd.read_csv(path)
        df = pd.concat([prev, df], ignore_index=True)
    df.to_csv(path, index=False)
    return path


def record_usage(
    wdir: Path | str,
    *,
    wave_id: str,
    run_id: str,
    stage: str,
    vendor: str,
    n_rows: int = 0,
    n_ok: int = 0,
    elapsed_s: float = 0.0,
    totals: UsageTotals | None = None,
    extra: str = "",
) -> UsageTotals:
    totals = (totals or UsageTotals()).fill_total()
    append_usage_event(
        wdir,
        {
            "wave_id": wave_id,
            "run_id": run_id,
            "stage": str(stage).replace("-", "_"),
            "vendor": vendor,
            "n_rows": n_rows,
            "n_ok": n_ok,
            "elapsed_s": elapsed_s,
            "input_tokens": totals.input_tokens,
            "output_tokens": totals.output_tokens,
            "thinking_tokens": totals.thinking_tokens,
            "total_tokens": totals.total_tokens,
            "enqueue_tokens_est": totals.enqueue_tokens_est,
            "n_images": totals.n_images,
            "n_usage_lines": totals.n_usage_lines,
            "token_source": totals.token_source,
            "extra": extra,
        },
    )
    return totals


def format_usage_line(stage: str, totals: UsageTotals, *, elapsed_s: float = 0.0, n_rows: int = 0) -> str:
    bits = [
        f"[usage] {stage}: in={totals.input_tokens:,} out={totals.output_tokens:,} "
        f"think={totals.thinking_tokens:,} total={totals.total_tokens:,}"
    ]
    if totals.n_usage_lines:
        bits.append(f"lines={totals.n_usage_lines}")
    if totals.n_images:
        bits.append(f"images={totals.n_images}")
    if totals.enqueue_tokens_est:
        bits.append(f"enqueue_est={totals.enqueue_tokens_est:,}")
    if elapsed_s:
        bits.append(f"wall={elapsed_s:.1f}s")
    if n_rows:
        bits.append(f"rows={n_rows}")
    if totals.token_source:
        bits.append(f"src={totals.token_source}")
    return " ".join(bits)


def load_usage(wdir: Path | str) -> pd.DataFrame:
    path = usage_csv_path(wdir)
    if not path.is_file():
        return pd.DataFrame(columns=USAGE_COLUMNS)
    df = pd.read_csv(path)
    for col in USAGE_COLUMNS:
        if col not in df.columns:
            df[col] = ""
    return df


def _safe_div(num: float, den: float) -> float:
    if not den:
        return 0.0
    return float(num) / float(den)


def _wave_mix(wdir: Path) -> dict[str, float | int]:
    work = Path(wdir) / "working.parquet"
    out = {"n_rows": 0, "n_yes": 0, "n_pcm": 0, "n_bio": 0, "yes_rate": 0.0, "pcm_rate": 0.0, "bio_rate": 0.0}
    if not work.is_file():
        return out
    df = pd.read_parquet(work)
    n = len(df)
    out["n_rows"] = n
    if n == 0:
        return out
    from batch_stages import bio_yes_mask, pcm_yes_mask
    from gds_schema import is_diagram_yes

    if "diagram_required" in df.columns:
        yes = int(df["diagram_required"].map(is_diagram_yes).sum())
    else:
        yes = 0
    pcm = int(pcm_yes_mask(df).sum()) if n else 0
    bio = int(bio_yes_mask(df).sum()) if n else 0
    out.update(
        {
            "n_yes": yes,
            "n_pcm": pcm,
            "n_bio": bio,
            "yes_rate": _safe_div(yes, n),
            "pcm_rate": _safe_div(pcm, n),
            "bio_rate": _safe_div(bio, n),
        }
    )
    return out


def _wave_wall_s(wdir: Path) -> float:
    rs = Path(wdir) / "run_status.csv"
    if not rs.is_file():
        return 0.0
    df = pd.read_csv(rs)
    if df.empty or "t_start" not in df.columns:
        return 0.0
    starts = pd.to_datetime(df["t_start"], utc=True, errors="coerce")
    ends = pd.to_datetime(df.get("t_end"), utc=True, errors="coerce")
    if starts.notna().any() and ends.notna().any():
        span = (ends.max() - starts.min()).total_seconds()
        return max(0.0, float(span))
    return 0.0


def _best_stage_row(usage: pd.DataFrame, stage: str) -> dict[str, Any]:
    """Per wave take the richest row (max tokens / max wall), then sum across waves."""
    stage_n = stage.replace("-", "_")
    if usage is None or usage.empty or "stage" not in usage.columns:
        return {}
    hit = usage[usage["stage"].astype(str).str.replace("-", "_") == stage_n]
    if hit.empty:
        return {}
    numeric = [
        "elapsed_s",
        "input_tokens",
        "output_tokens",
        "thinking_tokens",
        "total_tokens",
        "enqueue_tokens_est",
        "n_images",
        "n_rows",
        "n_ok",
        "n_usage_lines",
    ]
    wave_col = "wave_id" if "wave_id" in hit.columns else None
    groups = list(hit.groupby(hit[wave_col].astype(str))) if wave_col else [(None, hit)]
    acc = {col: 0.0 for col in numeric}
    vendor = ""
    for _, g in groups:
        vendor = str(g.iloc[-1].get("vendor") or vendor)
        for col in numeric:
            if col not in g.columns:
                continue
            series = pd.to_numeric(g[col], errors="coerce").fillna(0)
            acc[col] += float(series.max())
    row: dict[str, Any] = {"stage": stage_n, "vendor": vendor}
    for col in numeric:
        row[col] = acc[col] if col == "elapsed_s" else int(acc[col])
    return row


SCALE_STAGES = (
    "ingest",
    "images",
    "classifier",
    "pcm_svg",
    "bio_image",
    "materialize",
    "placement",
    "judge",
    "retry",
    "finalize",
)


def build_scale_estimate(
    wave_dirs: list[Path],
    *,
    target_n: int = 600_000,
) -> dict[str, Any]:
    """Linear scale from observed mix + tokens + wall. Bio queue is called out separately."""
    mixes = [_wave_mix(Path(w)) for w in wave_dirs]
    n_trial = sum(int(m["n_rows"]) for m in mixes)
    n_yes = sum(int(m["n_yes"]) for m in mixes)
    n_pcm = sum(int(m["n_pcm"]) for m in mixes)
    n_bio = sum(int(m["n_bio"]) for m in mixes)
    yes_rate = _safe_div(n_yes, n_trial)
    pcm_rate = _safe_div(n_pcm, n_trial)
    bio_rate = _safe_div(n_bio, n_trial)

    usage_frames = [load_usage(w) for w in wave_dirs]
    usage = pd.concat(usage_frames, ignore_index=True) if any(len(f) for f in usage_frames) else pd.DataFrame(columns=USAGE_COLUMNS)

    stages: list[dict[str, Any]] = []
    tokens_trial = 0
    wall_sum_s = 0.0
    for stage in SCALE_STAGES:
        rec = _best_stage_row(usage, stage)
        elapsed = float(rec.get("elapsed_s") or 0)
        tokens = int(rec.get("total_tokens") or 0)
        n_ref = int(rec.get("n_usage_lines") or rec.get("n_ok") or rec.get("n_rows") or 0)
        if stage in {"pcm_svg", "materialize"}:
            scale_n = pcm_rate * target_n
            denom = n_pcm or n_ref
        elif stage == "bio_image":
            scale_n = bio_rate * target_n
            denom = n_bio or n_ref
        elif stage in {"placement", "judge", "retry"}:
            scale_n = yes_rate * target_n
            denom = n_yes or n_ref
        else:
            scale_n = float(target_n)
            denom = n_trial or n_ref
        tok_per = _safe_div(tokens, denom) if tokens else 0.0
        sec_per = _safe_div(elapsed, denom) if elapsed else 0.0
        est_tokens = tok_per * scale_n
        est_s = sec_per * scale_n
        tokens_trial += tokens
        wall_sum_s += elapsed
        stages.append(
            {
                "stage": stage,
                "vendor": rec.get("vendor") or "",
                "trial_elapsed_s": round(elapsed, 1),
                "trial_tokens": tokens,
                "trial_input_tokens": int(rec.get("input_tokens") or 0),
                "trial_output_tokens": int(rec.get("output_tokens") or 0),
                "trial_thinking_tokens": int(rec.get("thinking_tokens") or 0),
                "trial_enqueue_tokens_est": int(rec.get("enqueue_tokens_est") or 0),
                "trial_images": int(rec.get("n_images") or 0),
                "per_eligible_row_tokens": round(tok_per, 2),
                "per_eligible_row_s": round(sec_per, 4),
                "target_eligible_rows": int(round(scale_n)),
                "target_tokens": int(round(est_tokens)),
                "target_elapsed_s": round(est_s, 1),
                "target_elapsed_h": round(est_s / 3600.0, 2),
            }
        )

    wall_observed = sum(_wave_wall_s(Path(w)) for w in wave_dirs)
    if wall_observed <= 0:
        wall_observed = wall_sum_s
    per_q_wall = _safe_div(wall_observed, n_trial)
    sequential_s = per_q_wall * target_n
    n_waves_at_trial_size = _safe_div(target_n, (n_trial / max(len(wave_dirs), 1))) if n_trial else 0
    wave_size = int(round(n_trial / max(len(wave_dirs), 1))) if n_trial else 0

    report = {
        "ts": datetime.now(timezone.utc).isoformat(),
        "target_n": int(target_n),
        "trial_waves": [Path(w).name for w in wave_dirs],
        "trial_rows": n_trial,
        "trial_yes": n_yes,
        "trial_pcm_yes": n_pcm,
        "trial_bio_yes": n_bio,
        "yes_rate": round(yes_rate, 4),
        "pcm_rate": round(pcm_rate, 4),
        "bio_rate": round(bio_rate, 4),
        "trial_tokens_logged": tokens_trial,
        "trial_wall_s": round(wall_observed, 1),
        "trial_wall_h": round(wall_observed / 3600.0, 3),
        "seconds_per_question_wall": round(per_q_wall, 4),
        "target_tokens": int(round(sum(s["target_tokens"] for s in stages))),
        "target_wall_sequential_s": round(sequential_s, 1),
        "target_wall_sequential_h": round(sequential_s / 3600.0, 1),
        "target_wall_sequential_d": round(sequential_s / 86400.0, 2),
        "implied_wave_size": wave_size,
        "implied_wave_count": int(round(n_waves_at_trial_size)),
        "stages": stages,
        "caveats": [
            "Tokens come from Vertex prediction usageMetadata when present. If a stage has 0 tokens, the vendor omitted usage in that JSONL.",
            "OpenAI gpt-image-2 often bills per image; enqueue_tokens_est is the 1M queue estimate (~2200/line), not invoice tokens.",
            "Wall time includes Batch queue wait. Two overlapping trial waves share one OpenAI 1M cap, so 6 lakh is not 100× faster if you start many Bio waves at once.",
            "Retry volume at 6 lakh follows this trial's Fail rate only if the mix stays the same.",
            "This is not a dollar invoice. Apply your Vertex/OpenAI contract rates to the token and image counts.",
        ],
    }
    return report


def write_scale_estimate(report: dict[str, Any], dest: Path | str) -> Path:
    dest = Path(dest)
    dest.parent.mkdir(parents=True, exist_ok=True)
    dest.write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8")
    return dest


def format_scale_report(report: dict[str, Any]) -> str:
    lines = [
        f"Trial: {report['trial_rows']:,} rows on waves {', '.join(report['trial_waves'])}",
        f"Mix: Yes {report['yes_rate']:.1%}  PCM-Yes {report['pcm_rate']:.1%}  Bio-Yes {report['bio_rate']:.1%}",
        f"Trial wall: {report['trial_wall_h']:.2f} h   tokens logged: {report['trial_tokens_logged']:,}",
        f"Scale target: {report['target_n']:,} questions",
        f"Scaled tokens (sum of stages with logs): {report['target_tokens']:,}",
        f"Scaled wall if you keep the same seconds/question, one wave after another: "
        f"{report['target_wall_sequential_d']:.1f} days ({report['target_wall_sequential_h']:.0f} h)",
        f"Same wave size ({report['implied_wave_size']:,}): ~{report['implied_wave_count']} waves",
        "",
        f"{'stage':<14} {'trial_s':>10} {'trial_tok':>12} {'tok/row':>10} {'6L tok':>14} {'6L hours':>10}",
    ]
    for s in report["stages"]:
        lines.append(
            f"{s['stage']:<14} {s['trial_elapsed_s']:>10.1f} {s['trial_tokens']:>12,} "
            f"{s['per_eligible_row_tokens']:>10.1f} {s['target_tokens']:>14,} {s['target_elapsed_h']:>10.2f}"
        )
    lines.append("")
    for c in report["caveats"]:
        lines.append(f"- {c}")
    return "\n".join(lines)


def apply_totals_to_timing(timing: Any, totals: UsageTotals) -> None:
    """Copy usage onto a StageTiming if those fields exist."""
    names = {f.name for f in fields(timing)} if hasattr(timing, "__dataclass_fields__") else set()
    mapping = {
        "input_tokens": totals.input_tokens,
        "output_tokens": totals.output_tokens,
        "thinking_tokens": totals.thinking_tokens,
        "total_tokens": totals.total_tokens,
        "n_usage_lines": totals.n_usage_lines,
        "token_source": totals.token_source,
    }
    for key, val in mapping.items():
        if key in names:
            setattr(timing, key, val)
