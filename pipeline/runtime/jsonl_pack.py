"""Pack Batch JSONL as whole records under line + byte caps.

Never splits a line, never rewrites payload text. A record larger than the
vendor hard byte cap cannot go in any file and must be skipped.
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

import json
import os
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable

VERTEX_BATCH_MAX_LINES = 200_000
VERTEX_BATCH_MAX_BYTES = 1 * 1024**3
VERTEX_PACK_BYTES_DEFAULT = 900 * 1024**2
OPENAI_BATCH_MAX_LINES = 50_000
OPENAI_BATCH_MAX_BYTES = 200 * 1024**2
OPENAI_PACK_BYTES_DEFAULT = 180 * 1024**2
# gpt-image-2 Batch rejects files near ~1M enqueued tokens.
# Measured on biology edits: ~2200 tokens/line; ~453 lines in flight filled 1M.
OPENAI_IMAGE_MAX_ENQUEUE_TOKENS_DEFAULT = 150_000


@dataclass(frozen=True)
class PackedRecords:
    shards: list[list[int]]
    oversized: list[int]


@dataclass
class BatchJsonlAudit:
    stage: str
    path: str
    backend: str
    lines: int
    bytes: int
    max_lines: int
    max_bytes: int
    ok: bool
    notes: list[str]

    @property
    def mb(self) -> float:
        return self.bytes / (1024**2)

    @property
    def gb(self) -> float:
        return self.bytes / (1024**3)

    def shards_needed(self) -> int:
        if self.lines == 0:
            return 0
        by_lines = (self.lines + self.max_lines - 1) // self.max_lines
        by_bytes = (self.bytes + self.max_bytes - 1) // self.max_bytes if self.max_bytes else 1
        return max(by_lines, by_bytes, 1)


def pack_record_sizes(
    sizes: list[int],
    *,
    max_lines: int,
    pack_bytes: int,
    hard_bytes: int,
) -> PackedRecords:
    """Greedy pack by index. `sizes` are UTF-8 byte lengths of full JSONL lines (including newline).

    - `hard_bytes`: vendor cap. Over this → oversized (not submitted).
    - `pack_bytes`: target per file (headroom). A line with pack_bytes < n <= hard_bytes
      gets its own shard so the job can still submit.
    """
    max_lines = max(1, int(max_lines))
    pack_bytes = max(1, int(pack_bytes))
    hard_bytes = max(1, int(hard_bytes))
    pack_bytes = min(pack_bytes, hard_bytes)

    shards: list[list[int]] = []
    oversized: list[int] = []
    current: list[int] = []
    cur_bytes = 0

    def flush() -> None:
        nonlocal current, cur_bytes
        if current:
            shards.append(current)
            current = []
            cur_bytes = 0

    for i, n in enumerate(sizes):
        n = int(n)
        if n > hard_bytes:
            oversized.append(i)
            continue
        if n > pack_bytes:
            flush()
            shards.append([i])
            continue
        if current and (len(current) >= max_lines or cur_bytes + n > pack_bytes):
            flush()
        current.append(i)
        cur_bytes += n
    flush()
    return PackedRecords(shards=shards, oversized=oversized)


def jsonl_utf8_line(obj: dict[str, Any]) -> bytes:
    return (json.dumps(obj, ensure_ascii=False) + "\n").encode("utf-8")


def write_jsonl_bytes(path: Path, chunks: Iterable[bytes]) -> Path:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("wb") as fh:
        for chunk in chunks:
            fh.write(chunk)
    return path


def write_jsonl(path: Path, rows: Iterable[dict[str, Any]]) -> Path:
    return write_jsonl_bytes(path, (jsonl_utf8_line(row) for row in rows))


def pack_serialized_records(
    records: list[tuple[Any, bytes, str]],
    *,
    max_lines: int,
    pack_bytes: int,
    hard_bytes: int,
) -> tuple[list[list[tuple[Any, bytes, str]]], list[tuple[Any, bytes, str]]]:
    packed = pack_record_sizes(
        [len(raw) for _, raw, _ in records],
        max_lines=max_lines,
        pack_bytes=pack_bytes,
        hard_bytes=hard_bytes,
    )
    shards = [[records[i] for i in group] for group in packed.shards]
    oversized = [records[i] for i in packed.oversized]
    return shards, oversized


def write_payload_too_large_file(
    path: Path,
    oversized: list[tuple[Any, bytes, str]],
    *,
    hard_bytes: int,
    id_key: str = "id",
) -> Path | None:
    if not oversized:
        return None
    rows = []
    for _, raw, line_id in oversized:
        mb = len(raw) / (1024**2)
        cap = hard_bytes / (1024**2)
        rows.append(
            {
                id_key: line_id,
                "error": (
                    f"payload_too_large: {mb:.1f} MB JSONL line exceeds "
                    f"{cap:.0f} MB Batch hard cap; not submitted"
                ),
            }
        )
    write_jsonl(path, rows)
    print(
        f"[batch shard] {len(oversized)} request(s) skipped (single line over hard cap) → {path.name}",
        flush=True,
    )
    return path


def vertex_pack_limits() -> tuple[int, int, int]:
    max_lines = int(os.getenv("VERTEX_MAX_LINES", str(VERTEX_BATCH_MAX_LINES)))
    max_lines = max(1, min(max_lines, VERTEX_BATCH_MAX_LINES))
    pack_bytes = int(os.getenv("VERTEX_MAX_BYTES", str(VERTEX_PACK_BYTES_DEFAULT)))
    pack_bytes = max(1, min(pack_bytes, VERTEX_BATCH_MAX_BYTES))
    return max_lines, pack_bytes, VERTEX_BATCH_MAX_BYTES


def openai_pack_limits() -> tuple[int, int, int]:
    max_lines = int(os.getenv("OPENAI_MAX_LINES", str(OPENAI_BATCH_MAX_LINES)))
    max_lines = max(1, min(max_lines, OPENAI_BATCH_MAX_LINES))
    pack_bytes = int(os.getenv("OPENAI_MAX_BYTES", str(OPENAI_PACK_BYTES_DEFAULT)))
    pack_bytes = max(1, min(pack_bytes, OPENAI_BATCH_MAX_BYTES))
    return max_lines, pack_bytes, OPENAI_BATCH_MAX_BYTES


def openai_image_enqueue_token_limit() -> int:
    """Max estimated enqueued tokens per gpt-image-2 Batch file (headroom under org 1M cap)."""
    raw = (os.getenv("OPENAI_IMAGE_MAX_ENQUEUE_TOKENS") or str(OPENAI_IMAGE_MAX_ENQUEUE_TOKENS_DEFAULT)).strip()
    return max(1, int(raw))


def resolve_openai_edit_source(
    *,
    local_path: str = "",
    gcs_uri: str = "",
    http_url: str = "",
) -> tuple[str, str]:
    """Return (local_file, https_url) for /v1/images/edits. Never pass gs:// as image_url."""
    local = str(local_path or "").strip()
    if local and Path(local).is_file():
        return local, ""
    http = str(http_url or "").strip()
    if http.startswith("http://") or http.startswith("https://"):
        return "", http
    _ = str(gcs_uri or "").strip()
    return "", ""


def note_openai_vendor_fail(current: str, msg: str) -> str:
    msg = str(msg or "").strip()
    if not msg:
        return current
    if not current:
        return msg[:2000]
    if msg[:80] in current:
        return current
    blob = f"{current} | {msg}"
    if "token_limit" in blob.lower() and not blob.lower().startswith("token_limit"):
        blob = f"token_limit | {blob}"
    return blob[:2000]


def unique_openai_batch_lines(lines: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """OpenAI Batch requires unique custom_id per file. Keep the first row of each id."""
    seen: set[str] = set()
    out: list[dict[str, Any]] = []
    dropped = 0
    for obj in lines or []:
        cid = str((obj or {}).get("custom_id") or "").strip()
        if cid and cid in seen:
            dropped += 1
            continue
        if cid:
            seen.add(cid)
        out.append(obj)
    if dropped:
        print(
            f"[openai] dropped {dropped} duplicate custom_id line(s) "
            f"(ClickHouse sent the same question_id__version_id twice)",
            flush=True,
        )
    return out


def jsonl_custom_ids(path: Path | str) -> list[str]:
    path = Path(path)
    if not path.is_file():
        return []
    ids: list[str] = []
    for line in path.read_text(encoding="utf-8").splitlines():
        if not line.strip():
            continue
        try:
            obj = json.loads(line)
        except json.JSONDecodeError:
            continue
        cid = str(obj.get("custom_id") or "").strip()
        if cid:
            ids.append(cid)
    return ids


def estimated_jsonl_line_enqueue_tokens(raw: bytes) -> int:
    """OpenAI Batch enqueue estimate. Biology edits measured ~2,200 tokens/line (~0.275/byte)."""
    per_byte = float(os.getenv("OPENAI_IMAGE_TOKENS_PER_BYTE", "0.275"))
    return max(1, int(len(raw) * per_byte))


def split_records_by_estimated_enqueue_tokens(
    records: list[tuple[Any, bytes, str]],
    *,
    max_tokens: int,
) -> list[list[tuple[Any, bytes, str]]]:
    """Further split a byte-packed shard so each file stays under enqueued-token cap."""
    max_tokens = max(1, int(max_tokens))
    shards: list[list[tuple[Any, bytes, str]]] = []
    current: list[tuple[Any, bytes, str]] = []
    cur_tokens = 0
    for rec in records:
        n = estimated_jsonl_line_enqueue_tokens(rec[1])
        if n > max_tokens:
            if current:
                shards.append(current)
                current = []
                cur_tokens = 0
            shards.append([rec])
            continue
        if current and cur_tokens + n > max_tokens:
            shards.append(current)
            current = []
            cur_tokens = 0
        current.append(rec)
        cur_tokens += n
    if current:
        shards.append(current)
    return shards


def _print_batch_jsonl_audit(audit: BatchJsonlAudit, label: str) -> None:
    size_str = f"{audit.mb:.2f} MB" if audit.mb < 1024 else f"{audit.gb:.3f} GB"
    status = "OK" if audit.ok else "BLOCKED"
    print(
        f"[batch audit] {audit.stage} ({label}): {audit.lines:,} lines, {size_str} "
        f"(max {audit.max_lines:,} lines, {audit.max_bytes / 1024**2:.0f} MB) — {status}",
        flush=True,
    )
    for note in audit.notes:
        print(f"  · {note}", flush=True)


def persist_jsonl_audit(audit: BatchJsonlAudit) -> None:
    """Sidecar + optional wave CSV so Streamlit can show OK / BLOCKED and MB."""
    payload = {
        "ts": datetime.now(timezone.utc).isoformat(),
        "stage": audit.stage,
        "backend": audit.backend,
        "path": audit.path,
        "file": Path(audit.path).name,
        "lines": audit.lines,
        "bytes": audit.bytes,
        "mb": round(audit.mb, 4),
        "gb": round(audit.gb, 6),
        "max_lines": audit.max_lines,
        "max_bytes": audit.max_bytes,
        "ok": audit.ok,
        "verdict": "OK" if audit.ok else "BLOCKED",
        "notes": "; ".join(audit.notes),
    }
    jsonl = Path(audit.path)
    if jsonl.parent.is_dir() and jsonl.name:
        sidecar = jsonl.with_name(jsonl.name + ".audit.json")
        try:
            sidecar.write_text(json.dumps(payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        except OSError as exc:
            print(f"[batch audit] could not write {sidecar}: {exc}", flush=True)
    csv_path = (os.getenv("BATCH_JSONL_AUDIT_CSV") or "").strip()
    if not csv_path:
        return
    import pandas as pd

    out = Path(csv_path)
    out.parent.mkdir(parents=True, exist_ok=True)
    row = {k: payload[k] for k in payload}
    if out.is_file():
        df = pd.read_csv(out)
        df = pd.concat([df, pd.DataFrame([row])], ignore_index=True)
    else:
        df = pd.DataFrame([row])
    df.to_csv(out, index=False)


def audit_batch_jsonl(
    path: Path | str,
    *,
    stage: str = "",
    backend: str = "vertex",
    raise_on_fail: bool = True,
) -> BatchJsonlAudit:
    """Check JSONL size/lines against Batch hard limits before submit."""
    path = Path(path)
    if backend == "openai":
        max_lines, max_bytes = OPENAI_BATCH_MAX_LINES, OPENAI_BATCH_MAX_BYTES
        label = "OpenAI Batch"
    else:
        max_lines, max_bytes = VERTEX_BATCH_MAX_LINES, VERTEX_BATCH_MAX_BYTES
        label = "Vertex Batch"

    if not path.is_file():
        audit = BatchJsonlAudit(
            stage=stage or path.parent.name,
            path=str(path),
            backend=backend,
            lines=0,
            bytes=0,
            max_lines=max_lines,
            max_bytes=max_bytes,
            ok=True,
            notes=["file missing (empty stage)"],
        )
        _print_batch_jsonl_audit(audit, label)
        return audit

    nbytes = path.stat().st_size
    lines = sum(1 for line in path.open(encoding="utf-8") if line.strip())
    notes: list[str] = []
    ok = True

    if lines > max_lines:
        ok = False
        shards = max((lines + max_lines - 1) // max_lines, 1)
        notes.append(f"lines {lines:,} > {max_lines:,} — split into ~{shards} shard(s)")
    if nbytes > max_bytes:
        ok = False
        shards = max((nbytes + max_bytes - 1) // max_bytes, 1)
        notes.append(f"size {nbytes / 1024**2:.1f} MB > {max_bytes / 1024**2:.0f} MB — split into ~{shards} shard(s)")

    if lines and nbytes:
        per_row_kb = nbytes / lines / 1024
        notes.append(f"~{per_row_kb:.1f} KB/line JSONL (text + gs:// URIs; PNG bytes live on GCS)")

    if backend == "openai" and path.is_file():
        ids = jsonl_custom_ids(path)
        dup_n = len(ids) - len(set(ids))
        if dup_n:
            ok = False
            notes.append(
                f"duplicate custom_id ({dup_n} extra line(s)) — OpenAI fails the whole batch"
            )

    if ok and lines:
        notes.append("OK to submit")

    audit = BatchJsonlAudit(
        stage=stage or path.parent.name,
        path=str(path),
        backend=backend,
        lines=lines,
        bytes=nbytes,
        max_lines=max_lines,
        max_bytes=max_bytes,
        ok=ok,
        notes=notes,
    )
    _print_batch_jsonl_audit(audit, label)
    persist_jsonl_audit(audit)
    if raise_on_fail and not ok:
        raise RuntimeError(
            f"{label} input over limit for {audit.stage}: {path.name}. "
            f"{lines:,} lines, {audit.mb:.2f} MB. Split JSONL before submitting."
        )
    return audit
