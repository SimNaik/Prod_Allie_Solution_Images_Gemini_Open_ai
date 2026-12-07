"""Shared diagram placement step (PCM + Biology) for final_pipeline.ipynb."""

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

import mimetypes
import re
from pathlib import Path

from gds_schema import is_diagram_yes, normalize_field
from solution_png_export import DIAGRAM_PLACEHOLDER_RE, load_pcm_diagram_png_paths

PCM_SUBJECTS = frozenset({"physics", "chemistry", "maths", "math"})


def is_biology_row(row) -> bool:
    return normalize_field(row.get("subject")).lower() == "biology"


def is_pcm_row(row) -> bool:
    return normalize_field(row.get("subject")).lower() in PCM_SUBJECTS


def pick_row_value(row, columns) -> str:
    for col in columns:
        if col not in row.index:
            continue
        value = normalize_field(row.get(col))
        if value:
            return value
    return ""


def guess_mime_type(path_or_url: str, content_type: str | None = None) -> str:
    if content_type and content_type.split(";")[0].strip().startswith("image/"):
        return content_type.split(";")[0].strip()
    guessed, _ = mimetypes.guess_type(path_or_url)
    if guessed:
        return guessed
    if (path_or_url or "").lower().endswith(".png"):
        return "image/png"
    return "image/jpeg"


def read_local_image(path_str: str):
    path = Path(path_str)
    if not path.is_file():
        return None, None
    return path.read_bytes(), guess_mime_type(str(path))


def _diagram_is_usable(path: str) -> bool:
    text = normalize_field(path)
    if not text:
        return False
    if text.startswith("gs://"):
        return True
    return Path(text).is_file()


def diagram_paths_for_row(row, *, gpt_image_path_column: str = "gpt_image_path") -> list[str]:
    """Local files or gs:// URIs. After --cleanup-local the parquet usually has gs:// only."""
    if is_biology_row(row):
        path = normalize_field(row.get(gpt_image_path_column))
        if _diagram_is_usable(path):
            return [path]
        gcs_col = "gpt_image_gcs_uri_retry" if str(gpt_image_path_column).endswith("_retry") else "gpt_image_gcs_uri"
        uri = normalize_field(row.get(gcs_col))
        return [uri] if uri.startswith("gs://") else []
    if is_pcm_row(row):
        col = "pcm_diagram_paths_retry" if str(gpt_image_path_column).endswith("_retry") else "pcm_diagram_paths"
        paths = load_pcm_diagram_png_paths(row.get(col))
        return [p for p in paths if _diagram_is_usable(p)]
    return []


def row_ready_for_placement(row, *, gpt_image_path_column: str = "gpt_image_path") -> bool:
    if not is_diagram_yes(row.get("diagram_required")):
        return False
    if is_biology_row(row) or is_pcm_row(row):
        return bool(diagram_paths_for_row(row, gpt_image_path_column=gpt_image_path_column))
    return False


def strip_diagram_tags(text: str) -> str:
    """Remove diagram placeholder tokens; leave solution prose unchanged."""
    return DIAGRAM_PLACEHOLDER_RE.sub("", str(text or ""))


def normalize_for_compare(text: str) -> str:
    """Compare placement output to original while ignoring whitespace."""
    return re.sub(r"\s+", "", strip_diagram_tags(text))


def placement_text_matches_original(original: str, candidate: str) -> bool:
    return normalize_for_compare(original) == normalize_for_compare(candidate)


def first_mismatch_line(original: str, candidate: str) -> str:
    """Return a short description of the first normalized text divergence."""
    gt_stripped = strip_diagram_tags(original)
    gt_norm = normalize_for_compare(original)
    sw_norm = normalize_for_compare(candidate)
    if gt_norm == sw_norm:
        return ""

    min_len = min(len(gt_norm), len(sw_norm))
    diff_idx = next(
        (i for i in range(min_len) if gt_norm[i] != sw_norm[i]),
        min_len,
    )

    running = 0
    for line_no, line in enumerate(gt_stripped.splitlines(), start=1):
        line_norm_len = len(re.sub(r"\s+", "", line))
        if running + line_norm_len > diff_idx:
            preview = line.strip()[:200]
            if len(gt_norm) != len(sw_norm):
                return (
                    f"line {line_no}: {preview!r} "
                    f"(normalized char mismatch at index {diff_idx}; "
                    f"gt_len={len(gt_norm)}, sw_len={len(sw_norm)})"
                )
            return f"line {line_no}: {preview!r} (normalized char mismatch at index {diff_idx})"
        running += line_norm_len

    return (
        f"normalized char mismatch at index {diff_idx} "
        f"(gt_len={len(gt_norm)}, sw_len={len(sw_norm)})"
    )


def _norm_index_to_orig_pos(original: str, norm_index: int) -> int:
    """Map an index in normalize_for_compare(original) to an insert position in original."""
    running = 0
    for i, ch in enumerate(original):
        if ch.isspace():
            continue
        if running >= norm_index:
            return i
        running += 1
    return len(original)


def _best_anchor(before_text: str, *, max_lines: int = 2) -> str:
    lines = [line for line in before_text.splitlines() if line.strip()]
    if not lines:
        return ""
    for n in range(min(max_lines, len(lines)), 0, -1):
        return "\n".join(lines[-n:])
    return lines[-1]


def find_unique_insert_position(original: str, anchor: str) -> int | None:
    """Return the character position in original immediately after a unique anchor match."""
    anchor = str(anchor or "").strip()
    if not anchor:
        return None

    anchor_norm = normalize_for_compare(anchor)
    if not anchor_norm:
        return None

    orig_norm = normalize_for_compare(original)
    if orig_norm.count(anchor_norm) != 1:
        shorter = _best_anchor(anchor, max_lines=1)
        shorter_norm = normalize_for_compare(shorter)
        if shorter_norm and orig_norm.count(shorter_norm) == 1:
            anchor_norm = shorter_norm
        else:
            return None

    pos = orig_norm.find(anchor_norm)
    if pos < 0:
        return None
    return _norm_index_to_orig_pos(original, pos + len(anchor_norm))


def extract_diagram_insertions(llm_output: str) -> list[tuple[int, str]]:
    """Return [(diagram_index, anchor_before_tag), ...] in LLM output order."""
    text = str(llm_output or "")
    insertions: list[tuple[int, str]] = []
    for match in DIAGRAM_PLACEHOLDER_RE.finditer(text):
        number = re.search(r"(\d+)", match.group(0))
        if not number:
            continue
        before = strip_diagram_tags(text[: match.start()])
        insertions.append((int(number.group(1)), _best_anchor(before)))
    return insertions


def apply_insertions(original: str, insertions: list[tuple[int, int]]) -> str:
    """Insert <diagram_n> tokens into original at the given character positions."""
    result = original
    for diagram_index, position in sorted(insertions, key=lambda item: item[1], reverse=True):
        token = f"\n<diagram_{diagram_index}>\n"
        pos = max(0, min(position, len(result)))
        result = result[:pos] + token + result[pos:]
    return result


def _fallback_insert_positions(original: str, diagram_count: int) -> list[tuple[int, int]]:
    if diagram_count <= 0:
        return []

    lines = original.splitlines(keepends=True)
    line_starts: list[int] = []
    cursor = 0
    for line in lines:
        line_starts.append(cursor)
        cursor += len(line)

    candidates: list[int] = []
    for idx, line in enumerate(lines):
        stripped = line.strip()
        if stripped == "---" or stripped.startswith("### "):
            candidates.append(line_starts[idx] + len(line))

    if not candidates and lines:
        candidates.append(line_starts[min(1, len(lines) - 1)] + len(lines[min(1, len(lines) - 1)]))

    if not candidates:
        return [(index, len(original)) for index in range(1, diagram_count + 1)]

    if diagram_count == 1:
        return [(1, candidates[0])]

    if len(candidates) >= diagram_count:
        return [(index + 1, candidates[index]) for index in range(diagram_count)]

    positions = [(index + 1, candidates[index]) for index in range(len(candidates))]
    while len(positions) < diagram_count:
        positions.append((len(positions) + 1, len(original)))
    return positions


def fallback_place(original: str, diagram_count: int) -> str:
    return apply_insertions(original, _fallback_insert_positions(original, diagram_count))


def recover_placements_from_llm(original: str, llm_output: str) -> str:
    insertions: list[tuple[int, int]] = []
    for diagram_index, anchor in extract_diagram_insertions(llm_output):
        position = find_unique_insert_position(original, anchor)
        if position is None:
            raise ValueError(f"anchor not found for diagram_{diagram_index}")
        insertions.append((diagram_index, position))
    if not insertions:
        raise ValueError("no diagram placeholders found in LLM output")
    return apply_insertions(original, insertions)


def sanitize_placement(original: str, llm_output: str, diagram_count: int) -> tuple[str, dict]:
    """Keep LLM output when text matches; otherwise rebuild from original + anchors/fallback."""
    original = str(original or "")
    llm_output = str(llm_output or "")
    meta = {
        "method": "verbatim_ok",
        "sanitized": False,
        "text_preserved": True,
        "reason": "",
    }

    if diagram_count <= 0:
        return original, meta

    if not llm_output.strip():
        result = fallback_place(original, diagram_count)
        meta.update(
            method="fallback",
            sanitized=True,
            text_preserved=placement_text_matches_original(original, result),
            reason="empty_llm_output",
        )
        return result, meta

    if placement_text_matches_original(original, llm_output):
        return llm_output, meta

    try:
        result = recover_placements_from_llm(original, llm_output)
        meta.update(
            method="anchor_recovery",
            sanitized=True,
            text_preserved=placement_text_matches_original(original, result),
            reason="",
        )
        return result, meta
    except Exception as exc:
        result = fallback_place(original, diagram_count)
        meta.update(
            method="fallback",
            sanitized=True,
            text_preserved=placement_text_matches_original(original, result),
            reason=str(exc),
        )
        return result, meta


def diagram_placeholder_indices(text) -> list[int]:
    """Return placeholder diagram indices in order of appearance (e.g. [1, 2])."""
    indices: list[int] = []
    for match in DIAGRAM_PLACEHOLDER_RE.finditer(str(text or "")):
        number = re.search(r"(\d+)", match.group(0))
        if number:
            indices.append(int(number.group(1)))
    return indices


def expected_diagram_count(row, *, gpt_image_path_column: str = "gpt_image_path") -> int:
    return len(diagram_paths_for_row(row, gpt_image_path_column=gpt_image_path_column))


def validate_row_placement(row, *, gpt_image_path_column: str = "gpt_image_path") -> dict:
    """Compare solution_with_image placeholders to attached diagram PNG count."""
    expected = expected_diagram_count(row, gpt_image_path_column=gpt_image_path_column)
    solution = normalize_field(row.get("solution_with_image"))
    found = diagram_placeholder_indices(solution)
    unique = sorted(set(found))
    expected_set = list(range(1, expected + 1)) if expected else []
    ok = (
        len(found) == expected
        and unique == expected_set
        and (not found or max(found) <= expected)
    )
    extra = sorted({idx for idx in unique if idx > expected or found.count(idx) > 1})
    missing = sorted(set(expected_set) - set(unique))
    return {
        "ok": ok,
        "expected": expected,
        "found_count": len(found),
        "unique_count": len(unique),
        "placeholder_indices": found,
        "missing_indices": missing,
        "extra_or_duplicate_indices": extra,
    }


def fix_extra_placeholders(text, max_diagrams: int) -> str:
    """Keep at most one placeholder per index in 1..max_diagrams; drop the rest."""
    if max_diagrams <= 0:
        cleaned = DIAGRAM_PLACEHOLDER_RE.sub("", str(text or ""))
        return re.sub(r"\n{3,}", "\n\n", cleaned).strip()

    seen: set[int] = set()

    def _replace(match: re.Match) -> str:
        number = re.search(r"(\d+)", match.group(0))
        if not number:
            return ""
        index = int(number.group(1))
        if index < 1 or index > max_diagrams or index in seen:
            return ""
        seen.add(index)
        return f"<diagram_{index}>"

    cleaned = DIAGRAM_PLACEHOLDER_RE.sub(_replace, str(text or ""))
    return re.sub(r"\n{3,}", "\n\n", cleaned).strip()


def audit_placement_dataframe(df, *, gpt_image_path_column: str = "gpt_image_path"):
    """Return a summary DataFrame of placeholder vs diagram mismatches."""
    import pandas as pd

    rows = []
    for idx, row in df.iterrows():
        if not is_diagram_yes(row.get("diagram_required")):
            continue
        if not is_biology_row(row) and not is_pcm_row(row):
            continue
        check = validate_row_placement(row, gpt_image_path_column=gpt_image_path_column)
        if check["expected"] <= 0 and not check["found_count"]:
            continue
        rows.append(
            {
                "row_index": idx,
                "subject": normalize_field(row.get("subject")),
                "expected_diagrams": check["expected"],
                "placeholder_count": check["found_count"],
                "placeholder_indices": check["placeholder_indices"],
                "missing_indices": check["missing_indices"],
                "extra_or_duplicate_indices": check["extra_or_duplicate_indices"],
                "ok": check["ok"],
            }
        )
    return pd.DataFrame(rows)


def build_placement_user_block(
    row,
    *,
    user_template: str,
    input_text_columns,
    input_ocr_columns,
    solution_columns,
    has_question_image: bool,
    diagram_count: int,
) -> str:
    subject = normalize_field(row.get("subject")) or "Unknown"
    user_block = (
        user_template.replace("{{subject}}", subject)
        .replace("{{input_text}}", pick_row_value(row, input_text_columns) or "[none provided]")
        .replace("{{input_image}}", "[attached below]" if has_question_image else "[none provided]")
        .replace("{{input_ocr}}", pick_row_value(row, input_ocr_columns) or "[none provided]")
        .replace("{{solution}}", pick_row_value(row, solution_columns) or "[none provided]")
        .strip()
    )
    if diagram_count <= 0:
        diagram_note = "[none — return SOLUTION unchanged, no placeholders]"
        attachment_order = (
            "ATTACHMENT ORDER (images after this text):\n"
            + (
                "  1. QUESTION_IMAGE (INPUT_IMAGE) — context only; do NOT create any placeholder for this\n"
                if has_question_image
                else "  (no question image attached)\n"
            )
            + "  (no generated diagrams attached)"
        )
    elif diagram_count == 1:
        diagram_note = "[count=1 — insert ONLY <diagram_1>]"
        attachment_order = "ATTACHMENT ORDER (images after this text):\n"
        img_idx = 1
        if has_question_image:
            attachment_order += f"  {img_idx}. QUESTION_IMAGE (INPUT_IMAGE) — context only; do NOT create any placeholder\n"
            img_idx += 1
        attachment_order += (
            f"  {img_idx}. GENERATED_DIAGRAM_1 → insert exactly one placeholder: <diagram_1>\n"
            "  Do NOT insert <diagram_2> or any other placeholder."
        )
    else:
        diagram_note = f"[count={diagram_count} — insert ONLY <diagram_1> .. <diagram_{diagram_count}>]"
        attachment_order = "ATTACHMENT ORDER (images after this text):\n"
        img_idx = 1
        if has_question_image:
            attachment_order += f"  {img_idx}. QUESTION_IMAGE (INPUT_IMAGE) — context only; do NOT create any placeholder\n"
            img_idx += 1
        for d in range(1, diagram_count + 1):
            attachment_order += f"  {img_idx}. GENERATED_DIAGRAM_{d} → insert exactly one placeholder: <diagram_{d}>\n"
            img_idx += 1
        attachment_order = attachment_order.rstrip()
    return (
        f"{user_block}\n\n"
        f"GENERATED_DIAGRAMS: {diagram_note}\n"
        f"{attachment_order}\n"
    )


def build_placement_contents(
    row,
    *,
    user_template: str,
    image_url_columns,
    input_text_columns,
    input_ocr_columns,
    solution_columns,
    gpt_image_path_column: str = "gpt_image_path",
    fetch_image_bytes=None,
):
    from google.genai import types

    question_url = pick_row_value(row, image_url_columns)
    question_bytes, question_mime = (None, None)
    if question_url and fetch_image_bytes:
        question_bytes, question_mime = fetch_image_bytes(question_url)

    diagram_paths = diagram_paths_for_row(row, gpt_image_path_column=gpt_image_path_column)
    user_text = build_placement_user_block(
        row,
        user_template=user_template,
        input_text_columns=input_text_columns,
        input_ocr_columns=input_ocr_columns,
        solution_columns=solution_columns,
        has_question_image=bool(question_bytes),
        diagram_count=len(diagram_paths),
    )
    parts = [types.Part.from_text(text=user_text)]
    if question_bytes:
        parts.append(types.Part.from_bytes(data=question_bytes, mime_type=question_mime or "image/jpeg"))
    for path in diagram_paths:
        diagram_bytes, diagram_mime = read_local_image(path)
        if diagram_bytes:
            parts.append(types.Part.from_bytes(data=diagram_bytes, mime_type=diagram_mime or "image/png"))
    return [types.Content(role="user", parts=parts)]
