"""Allen LMM primary PNG upload (bulk_create + multipart + materialInfo).

Maps 1:1 to the Allen BFF curls.

Production only: https://api.allen-live.in
Staging BFF is rejected.

1. POST /internal-bff/api/v1/learningMaterials/bulk_create
2. POST /lmm/initMultipartUploadForContent (ORIGINAL / png)
3. PUT  presigned S3 URL
4. POST /lmm/completeMultipartUploadForContent
5. Repeat 2–4 for SECONDARY_CONTENTS / svg (+ upload_meta.key) when present
6. POST /v1/cal-svc/materialInfoWithFileContentBulk (poll until secondary URL when needed)

After upload, ``reconcile_checkpoint_secondary_urls`` can upgrade mistaken ``uploaded_png_only``
rows when SVG is already on the material (set ``LMM_RECONCILE_SECONDARY_URLS=0`` to skip).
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

import base64
import json
import os
import re
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pandas as pd
import requests

PROD_ROOT = _repo_root.REPO_ROOT
if str(PROD_ROOT) not in sys.path:
    sys.path.insert(0, str(PROD_ROOT))

from gds_schema import batch_line_id  # noqa: E402

VERIFIED_STATUSES = {"verified", "verified_after_retry"}
LMM_SUCCESS_STATUSES = frozenset({"uploaded", "uploaded_png_only", "ok"})
BULK_CREATE_BATCH_SIZE = 25
DEFAULT_LMM_PREP_WORKERS = 7
DIAGRAM_PLACEHOLDER = "<diagram_1>"
# CloudFront answers bursts with an HTML 403 "Request blocked"; it clears within a minute or two.
THROTTLE_MAX_WAITS = 6
THROTTLE_BASE_WAIT_S = 10.0
THROTTLE_MAX_WAIT_S = 90.0


def _is_edge_throttle(resp) -> bool:
    if resp.status_code not in (403, 503):
        return False
    text = (resp.text or "")[:2000]
    return "Request blocked" in text or "The request could not be satisfied" in text


@dataclass(frozen=True)
class SecondaryDiagramAttempt:
    """Sidecar upload: suffix on disk, MIME for S3 PUT, LMM file_format values to try."""

    file_suffix: str
    mime_type: str
    file_formats: tuple[str, ...]


PROD_LMM_BFF = "https://api.allen-live.in"

DEFAULT_SECONDARY_DIAGRAM_ATTEMPTS: tuple[SecondaryDiagramAttempt, ...] = (
    SecondaryDiagramAttempt(".svg", "image/svg+xml", ("svg",)),
)

SECONDARY_JSON_DIAGRAM_ATTEMPTS: tuple[SecondaryDiagramAttempt, ...] = (
    SecondaryDiagramAttempt(".json", "application/json", ("json",)),
)


@dataclass
class LMMConfig:
    bff_base: str = PROD_LMM_BFF
    bearer_token: str = ""
    sub_type: str = "QB_LLM_SOLUTION_IMAGES"
    client_id: str = "DOUBTS"
    tenant_id: str = "ALLEN"
    material_type: str = "AI_GENERATED_CONTENT"
    created_by: str = "DOUBTS"
    origin: str = "https://astra.allen.in"
    is_public: bool = True
    bulk_create_workers: int = 5
    upload_workers: int = 5
    request_timeout_s: int = 120
    max_retries: int = 3
    retry_backoff_s: float = 2.0
    url_poll_s: float = 120.0
    url_poll_interval_s: float = 5.0
    secondary_diagram_attempts: tuple[SecondaryDiagramAttempt, ...] = DEFAULT_SECONDARY_DIAGRAM_ATTEMPTS
    # Console/LMM curls use SECONDARY_CONTENTS + upload_meta (not content_type=SECONDARY).
    secondary_content_type: str = "SECONDARY_CONTENTS"
    secondary_content_key: str = "svg"
    secondary_is_public: bool = False
    # Secondary file on disk: "svg" (raw markup) or "json" (wrapper with content field).
    secondary_sidecar_format: str = "svg"

    def __post_init__(self) -> None:
        self.bff_base = normalize_bff_base(self.bff_base)
        self.secondary_sidecar_format = (self.secondary_sidecar_format or "svg").strip().lower()

    @classmethod
    def from_env(cls) -> LMMConfig:
        token = os.environ.get("LMM_BEARER_TOKEN", "").strip()
        base = os.environ.get("LMM_BFF_BASE", PROD_LMM_BFF).strip() or PROD_LMM_BFF
        return cls(
            bff_base=require_prod_bff(base),
            bearer_token=token,
            sub_type=os.environ.get("LMM_SUB_TYPE", cls.sub_type),
            bulk_create_workers=int(os.environ.get("LMM_BULK_CREATE_WORKERS", cls.bulk_create_workers)),
            upload_workers=int(os.environ.get("LMM_UPLOAD_WORKERS", cls.upload_workers)),
        )


def require_prod_bff(url: str) -> str:
    base = normalize_bff_base(url) or PROD_LMM_BFF
    host = base.lower()
    if "allen-stage" in host or "api.allen-live.in" not in host:
        raise ValueError(
            f"LMM must use production BFF {PROD_LMM_BFF} (got {base!r}). "
            "Staging is not allowed."
        )
    return PROD_LMM_BFF


def normalize_bff_base(url: str) -> str:
    """Keep host origin only. Accepts https://host or https://host/internal-bff/api/v1/."""
    text = (url or "").strip()
    if not text:
        return text
    text = text.rstrip("/")
    for suffix in ("/internal-bff/api/v1", "/internal-bff/api", "/internal-bff"):
        if text.endswith(suffix):
            text = text[: -len(suffix)]
            break
    return text.rstrip("/")


def jwt_issuer(token: str) -> str:
    token = (token or "").strip()
    if token.lower().startswith("bearer "):
        token = token[7:].strip()
    parts = token.split(".")
    if len(parts) != 3:
        return ""
    payload = parts[1] + "=" * (-len(parts[1]) % 4)
    try:
        return str(json.loads(base64.urlsafe_b64decode(payload)).get("iss", "") or "")
    except Exception:  # noqa: BLE001
        return ""


def _normalize(value: Any) -> str:
    if value is None or (isinstance(value, float) and pd.isna(value)):
        return ""
    text = str(value).strip()
    return "" if text.lower() in {"", "nan", "none", "n/a"} else text


def _is_biology(subject: Any) -> bool:
    return _normalize(subject).lower() in {"biology", "bio"}


def _load_pcm_paths(raw: Any) -> list[str]:
    if raw is None or (isinstance(raw, float) and pd.isna(raw)):
        return []
    if isinstance(raw, list):
        return [_normalize(p) for p in raw if _normalize(p)]
    text = _normalize(raw)
    if not text:
        return []
    try:
        parsed = json.loads(text)
        if isinstance(parsed, list):
            return [_normalize(p) for p in parsed if _normalize(p)]
    except json.JSONDecodeError:
        pass
    return [text]


def _strip_svg_fence(raw: str) -> str:
    text = (raw or "").strip()
    if text.startswith("```"):
        if "\n" in text:
            text = text.split("\n", 1)[1]
        if text.endswith("```"):
            text = text.rsplit("```", 1)[0]
    return text.strip()


def resolve_svg_code(row: Any) -> str:
    """PCM diagram SVG markup from svg_code / svg_code_retry columns."""
    if _is_biology(row.get("subject") if hasattr(row, "get") else ""):
        return ""
    for col in ("svg_code_retry", "svg_code"):
        raw = _normalize(row.get(col) if hasattr(row, "get") else "")
        if not raw:
            continue
        svg = _strip_svg_fence(raw)
        if "<svg" in svg.lower():
            return svg
    return ""


_PNG_DIR_TO_SVG_DIR = {
    "pcm_diagrams": "pcm_svgs",
    "pcm_diagrams_retry": "pcm_svgs_retry",
    "ok": "svg",
}


def pcm_svg_dir_for_png(png_path: Path) -> Path:
    """PNG stays in pcm_diagrams/; SVG sidecars go in sibling pcm_svgs/."""
    parent = Path(png_path).resolve().parent
    sibling = _PNG_DIR_TO_SVG_DIR.get(parent.name, f"{parent.name}_svg")
    return parent.parent / sibling


def write_diagram_sidecar_file(svg_text: str, png_path: Path, file_suffix: str) -> Path:
    """Persist PCM markup in the SVG folder, never next to the PNG."""
    suffix = file_suffix if file_suffix.startswith(".") else f".{file_suffix}"
    dest_dir = pcm_svg_dir_for_png(png_path)
    dest_dir.mkdir(parents=True, exist_ok=True)
    out = dest_dir / f"{Path(png_path).stem}{suffix}"
    out.write_text(svg_text, encoding="utf-8")
    return out


def write_diagram_svg_file(svg_text: str, png_path: Path) -> Path:
    return write_diagram_sidecar_file(svg_text, png_path, ".svg")


def secondary_upload_meta(key: str) -> dict[str, Any]:
    return {"secondary_content_upload_meta": {"key": key}}


def build_diagram_json_payload(
    gds_id: str,
    svg_text: str,
    *,
    diagram_key: str = "diagram_1",
) -> dict[str, Any]:
    return {
        "gds_id": gds_id,
        "diagram_key": diagram_key,
        "format": "svg",
        "content": svg_text.strip(),
    }


def write_diagram_json_sidecar(
    gds_id: str,
    svg_text: str,
    png_path: Path,
    *,
    diagram_key: str = "diagram_1",
) -> Path:
    dest_dir = pcm_svg_dir_for_png(png_path)
    dest_dir.mkdir(parents=True, exist_ok=True)
    path = dest_dir / f"{Path(png_path).stem}.json"
    payload = build_diagram_json_payload(gds_id, svg_text, diagram_key=diagram_key)
    path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    return path


def secondary_attempts_for_config(config: LMMConfig) -> tuple[SecondaryDiagramAttempt, ...]:
    if config.secondary_sidecar_format == "json":
        return SECONDARY_JSON_DIAGRAM_ATTEMPTS
    return config.secondary_diagram_attempts


def _ensure_local_png(path: str, dest_dir: Path) -> str:
    """Return a local file path, downloading gs:// when cleanup already deleted the PNG."""
    text = _normalize(path)
    if not text:
        return ""
    if Path(text).is_file():
        return text
    if not text.startswith("gs://"):
        return ""
    # Original and retry PNGs share a file name in different GCS folders.
    gcs_parent, _, name = text[len("gs://") :].rpartition("/")
    dest_dir = Path(dest_dir) / gcs_parent.replace("/", "__")
    dest_dir.mkdir(parents=True, exist_ok=True)
    dest = dest_dir / name
    if dest.is_file():
        return str(dest)
    try:
        from vertex_batch import download_gcs_file

        download_gcs_file(text, dest)
    except Exception as exc:
        print(f"[lmm] GCS pull failed {text}: {exc}", flush=True)
        return ""
    return str(dest) if dest.is_file() else ""


def resolve_diagram_png_path(row: Any, dest_dir: Path | None = None) -> str:
    """Pick best PNG for LMM (retry preferred). Pulls gs:// if the local file is gone."""
    dest_dir = Path(dest_dir) if dest_dir is not None else Path(os.getenv("TMPDIR", "/tmp")) / "lmm_pngs"
    artifact = _normalize(row.get("artifact_path") if hasattr(row, "get") else "")
    found = _ensure_local_png(artifact, dest_dir)
    if found:
        return found

    if _is_biology(row.get("subject") if hasattr(row, "get") else ""):
        for col in (
            "gpt_image_path_retry",
            "gpt_image_gcs_uri_retry",
            "gpt_image_path",
            "gpt_image_gcs_uri",
            "bio_solution_png_path_retry",
            "bio_solution_png_path",
        ):
            found = _ensure_local_png(_normalize(row.get(col) if hasattr(row, "get") else ""), dest_dir)
            if found:
                return found
        return ""

    for col in ("pcm_diagram_paths_retry", "pcm_diagram_paths"):
        pcm_paths = _load_pcm_paths(row.get(col) if hasattr(row, "get") else None)
        for path in pcm_paths:
            found = _ensure_local_png(path, dest_dir)
            if found:
                return found
    return ""


def lmm_prep_workers() -> int:
    """Parallel GCS/local PNG resolution before bulk_create (``LMM_PREP_WORKERS``, default 7)."""
    raw = (os.environ.get("LMM_PREP_WORKERS") or str(DEFAULT_LMM_PREP_WORKERS)).strip()
    try:
        return max(1, int(raw))
    except ValueError:
        return DEFAULT_LMM_PREP_WORKERS


def _prepare_one_upload_row(task: tuple[int, Any, Path | None]) -> dict[str, Any] | None:
    """Build one LMM prep dict for a verified row (I/O-heavy; safe to run in a thread pool)."""
    idx, row, dest_dir = task
    status = _normalize(row.get("pipeline_status"))
    png_path = resolve_diagram_png_path(row, dest_dir=dest_dir)
    if not png_path:
        return None
    solution = _normalize(row.get("solution_with_image"))
    if not solution:
        solution = _normalize(row.get("bot_response_solution"))
    svg_text = resolve_svg_code(row)
    return {
        "gds_id": batch_line_id(row, idx),
        "question_id": _normalize(row.get("question_id") or row.get("id")),
        "version_id": _normalize(row.get("version_id")),
        "subject": _normalize(row.get("subject")),
        "pipeline_status": status,
        "diagram_png_path": png_path,
        "diagram_svg_text": svg_text,
        "solution_with_image": solution,
    }


def prepare_upload_rows(df: pd.DataFrame, dest_dir: Path | None = None) -> pd.DataFrame:
    """Filter verified diagram rows with a local PNG and solution placeholder."""
    rows = df.copy()
    if "pipeline_status" in rows.columns:
        rows = rows[rows["pipeline_status"].astype(str).isin(VERIFIED_STATUSES)]
    if "diagram_required" in rows.columns:
        rows = rows[rows["diagram_required"].astype(str).str.lower().isin({"yes", "y"})]

    dest = Path(dest_dir) if dest_dir is not None else None
    tasks = [(int(idx), row, dest) for idx, row in rows.iterrows()]
    n_in = len(tasks)
    if not n_in:
        return pd.DataFrame()

    workers = lmm_prep_workers()
    prepared: list[dict[str, Any]] = []
    progress_every = max(50, min(500, n_in // 20))

    if workers <= 1:
        for i, task in enumerate(tasks, start=1):
            row_out = _prepare_one_upload_row(task)
            if row_out:
                prepared.append(row_out)
            if i == n_in or i % progress_every == 0:
                print(f"[lmm] prep {i}/{n_in} rows ({len(prepared)} with PNG)", flush=True)
    else:
        print(f"[lmm] prep: {n_in} verified rows, workers={workers}", flush=True)
        done = 0
        with ThreadPoolExecutor(max_workers=workers) as pool:
            futures = {pool.submit(_prepare_one_upload_row, task): task for task in tasks}
            for fut in as_completed(futures):
                done += 1
                row_out = fut.result()
                if row_out:
                    prepared.append(row_out)
                if done == n_in or done % progress_every == 0:
                    print(f"[lmm] prep {done}/{n_in} rows ({len(prepared)} with PNG)", flush=True)

    return pd.DataFrame(prepared)


def collect_row_lmm_png_urls(row: Any) -> list[str]:
    """Primary + secondary LMM PNG URLs on a working/publish row (diagram slots 1–3)."""
    urls: list[str] = []
    for col in (
        "lmm_diagram_png_url",
        "lmm_diagram2_png_url",
        "lmm_diagram3_png_url",
    ):
        url = _normalize(row.get(col) if hasattr(row, "get") else "")
        if url.startswith("http") and url not in urls:
            urls.append(url)
    return urls


def solution_with_diagram_urls(solution: str, urls: list[str]) -> str:
    from solution_png_export import (
        DIAGRAM_PLACEHOLDER_RE,
        _placeholder_index_from_match,
        normalize_diagram_placeholders,
    )

    if not solution or not urls:
        return solution or ""
    text = normalize_diagram_placeholders(solution)
    if not DIAGRAM_PLACEHOLDER_RE.search(text):
        return text

    def repl(match: re.Match[str]) -> str:
        idx = _placeholder_index_from_match(match)
        if 1 <= idx <= len(urls):
            return urls[idx - 1]
        return urls[0]

    return DIAGRAM_PLACEHOLDER_RE.sub(repl, text)


def solution_with_url(solution: str, url: str, placeholder: str = DIAGRAM_PLACEHOLDER) -> str:
    if not solution or not url:
        return solution
    from solution_png_export import DIAGRAM_PLACEHOLDER_RE, normalize_diagram_placeholders

    text = normalize_diagram_placeholders(solution)
    if placeholder in text:
        return text.replace(placeholder, url)
    if DIAGRAM_PLACEHOLDER_RE.search(text):
        return solution_with_diagram_urls(text, [url])
    return text


def _dig(data: Any, *keys: str) -> Any:
    cur = data
    for key in keys:
        if not isinstance(cur, dict):
            return None
        cur = cur.get(key)
    return cur


def _find_urls(obj: Any, out: list[str] | None = None) -> list[str]:
    if out is None:
        out = []
    if isinstance(obj, str):
        text = obj.strip()
        if text.startswith("http") and ("amazonaws.com" in text or "allen" in text or "http" in text):
            if text not in out:
                out.append(text)
        return out
    if isinstance(obj, dict):
        for key, value in obj.items():
            if any(token in str(key).lower() for token in ("url", "uri", "href", "cdn")):
                _find_urls(value, out)
            else:
                _find_urls(value, out)
        return out
    if isinstance(obj, list):
        for item in obj:
            _find_urls(item, out)
    return out


def _classify_lmm_content_url(url: str) -> str:
    """Classify a materialInfo URL as primary (PNG), secondary (SVG), or unknown."""
    lower = (url or "").lower()
    if not lower.startswith("http"):
        return "unknown"
    if "secondarycontent.svg" in lower or "/sc/svg/" in lower:
        return "secondary"
    if ".svg" in lower or "/secondary" in lower or "/sc/" in lower:
        return "secondary"
    if "original" in lower or "/original.png" in lower:
        return "primary"
    if ".png" in lower and "bucket" in lower:
        return "primary"
    return "unknown"


def _pick_public_url(payload: Any, *, prefer: str = "primary") -> str:
    urls = [u for u in _find_urls(payload) if "X-Amz-" not in u and "partNumber=" not in u]
    if prefer == "secondary":
        for url in urls:
            if _classify_lmm_content_url(url) == "secondary":
                return url
        return ""
    for url in urls:
        if _classify_lmm_content_url(url) == "primary":
            return url
    for url in urls:
        if "X-Amz-" in url or "partNumber=" in url:
            continue
        return url
    return urls[0] if urls else ""


def _extract_content_urls(payload: Any) -> dict[str, str]:
    urls = [u for u in _find_urls(payload) if "X-Amz-" not in u and "partNumber=" not in u]
    primary = ""
    secondary = ""
    for url in urls:
        kind = _classify_lmm_content_url(url)
        if kind == "primary" and not primary:
            primary = url
        elif kind == "secondary" and not secondary:
            secondary = url
    if not primary:
        primary = _pick_public_url(payload, prefer="primary")
    if not secondary:
        secondary = _pick_public_url(payload, prefer="secondary")
    if not secondary:
        for url in urls:
            if url != primary and _classify_lmm_content_url(url) == "secondary":
                secondary = url
                break
    return {"primary": primary, "secondary": secondary}


def _extract_material_ids(payload: Any, expected: int) -> list[str]:
    seen: list[str] = []

    def walk(node: Any) -> None:
        if isinstance(node, dict):
            for key, val in node.items():
                key_l = str(key).lower()
                if key_l in {"id", "materialid", "learningmaterialid", "learning_material_id"} and isinstance(val, str):
                    mid = val.strip()
                    if mid and mid not in seen and mid.count("-") >= 4:
                        seen.append(mid)
                else:
                    walk(val)
        elif isinstance(node, list):
            for item in node:
                walk(item)

    walk(payload)
    ordered = seen[:expected] if expected else seen
    return ordered


def _extract_presigned_put_url(payload: Any) -> str:
    parts = payload.get("parts") if isinstance(payload, dict) else None
    if parts is None:
        parts = _dig(payload, "data", "parts")
    for key in ("presignedUrls", "presigned_urls"):
        if isinstance(payload, dict) and payload.get(key):
            parts = payload.get(key)
            break
    if isinstance(parts, list) and parts:
        first = parts[0]
        if isinstance(first, str) and first.startswith("http"):
            return first
        if isinstance(first, dict):
            for key in ("presignedUrl", "presigned_url", "url", "signedUrl", "signed_url"):
                val = first.get(key)
                if isinstance(val, str) and val.startswith("http"):
                    return val
    urls = _find_urls(payload)
    for url in urls:
        if "X-Amz-" in url or "uploadId=" in url or "partNumber=" in url:
            return url
    return urls[0] if urls else ""


class LMMClient:
    def __init__(self, config: LMMConfig):
        self.config = config
        if not config.bearer_token:
            raise ValueError("LMM_BEARER_TOKEN is not set")
        token = config.bearer_token.strip()
        if token.lower().startswith("bearer "):
            token = token[7:].strip()
            self.config.bearer_token = token
        iss = jwt_issuer(token)
        self.config.bff_base = require_prod_bff(config.bff_base)
        if "allen-stage" in iss:
            raise ValueError(
                "Staging JWT against prod BFF → 401. Use an authentication.allen-prod token "
                f"and {PROD_LMM_BFF}."
            )

    def _headers(self) -> dict[str, str]:
        return {
            "accept": "application/json",
            "content-type": "application/json",
            "authorization": f"Bearer {self.config.bearer_token}",
            "origin": self.config.origin,
            "referer": f"{self.config.origin}/",
            "x-client-type": "web",
        }

    def _post(self, path: str, body: dict[str, Any]) -> Any:
        url = f"{self.config.bff_base}{path}"
        last_err: Exception | None = None
        throttled = 0
        attempt = 0
        while attempt < self.config.max_retries:
            try:
                resp = requests.post(
                    url,
                    headers=self._headers(),
                    json=body,
                    timeout=self.config.request_timeout_s,
                )
                if _is_edge_throttle(resp) and throttled < THROTTLE_MAX_WAITS:
                    throttled += 1
                    wait = min(THROTTLE_BASE_WAIT_S * (2 ** (throttled - 1)), THROTTLE_MAX_WAIT_S)
                    print(f"[lmm] {path} throttled by CDN ({resp.status_code}); wait {wait:.0f}s", flush=True)
                    time.sleep(wait)
                    continue
                if resp.status_code == 429:
                    attempt += 1
                    time.sleep(self.config.retry_backoff_s * attempt)
                    continue
                if resp.status_code >= 400:
                    snippet = (resp.text or "")[:800]
                    raise RuntimeError(f"HTTP {resp.status_code} {path}: {snippet}")
                if not resp.content:
                    return {}
                return resp.json()
            except Exception as exc:  # noqa: BLE001
                last_err = exc
                attempt += 1
                time.sleep(self.config.retry_backoff_s * attempt)
        raise RuntimeError(f"LMM POST failed for {path}: {last_err}")

    def bulk_create_batch(self, batch: list[dict[str, Any]]) -> list[str]:
        requests_body = []
        for row in batch:
            gds_id = _normalize(row.get("gds_id"))
            filename = f"{gds_id}.png"
            requests_body.append(
                {
                    "learning_material": {
                        "name": gds_id,
                        "type": self.config.material_type,
                        "description": f"Bot solution diagram for {gds_id}",
                        "client_id": self.config.client_id,
                        "tenant_id": self.config.tenant_id,
                        "sub_type": self.config.sub_type,
                        "content_stakeholders": {"created_by": self.config.created_by},
                    },
                    "filename": filename,
                }
            )
        payload = {"requests": requests_body, "draft": False}
        data = self._post("/internal-bff/api/v1/learningMaterials/bulk_create", payload)
        ids = _extract_material_ids(data, expected=len(batch))
        if len(ids) != len(batch):
            raise RuntimeError(
                f"bulk_create returned {len(ids)} ids for {len(batch)} requests: {json.dumps(data)[:600]}"
            )
        return ids

    def init_multipart_upload(
        self,
        material_id: str,
        *,
        content_type: str = "ORIGINAL",
        file_format: str = "png",
        is_public: bool | None = None,
        upload_meta: dict[str, Any] | None = None,
    ) -> tuple[str, str]:
        payload: dict[str, Any] = {
            "content_type": content_type,
            "file_format": file_format,
            "id": material_id,
            "isPublic": is_public if is_public is not None else self.config.is_public,
            "parts": ["1"],
        }
        if upload_meta:
            payload["upload_meta"] = upload_meta
        data = self._post("/lmm/initMultipartUploadForContent", payload)
        upload_id = ""
        if isinstance(data, dict):
            for key in ("upload_id", "uploadId", "uploadID"):
                val = data.get(key) or _dig(data, "data", key)
                if isinstance(val, str) and val.strip():
                    upload_id = val.strip()
                    break
        put_url = _extract_presigned_put_url(data)
        if not upload_id or not put_url:
            raise RuntimeError(f"initMultipartUpload missing upload_id/url: {json.dumps(data)[:600]}")
        return upload_id, put_url

    def put_bytes(
        self,
        put_url: str,
        data: bytes,
        mime_type: str,
        *,
        filename: str | None = None,
    ) -> str:
        headers: dict[str, str] = {"Content-Type": mime_type}
        if filename:
            headers["Content-Disposition"] = f'inline; filename="{filename}"'
        resp = requests.put(
            put_url,
            data=data,
            headers=headers,
            timeout=self.config.request_timeout_s,
        )
        resp.raise_for_status()
        etag = (resp.headers.get("ETag") or "").strip().strip('"')
        if not etag:
            raise RuntimeError("S3 PUT succeeded but ETag header missing")
        return etag

    def put_png(self, put_url: str, png_path: Path) -> str:
        return self.put_bytes(put_url, png_path.read_bytes(), "image/png")

    def complete_multipart_upload(
        self,
        material_id: str,
        upload_id: str,
        etag: str,
        *,
        content_type: str = "ORIGINAL",
        file_format: str | None = "png",
        is_public: bool | None = None,
        upload_meta: dict[str, Any] | None = None,
    ) -> str:
        payload: dict[str, Any] = {
            "content_type": content_type,
            "id": material_id,
            "isPublic": is_public if is_public is not None else self.config.is_public,
            "parts": [{"part_number": 1, "etag": etag}],
            "upload_id": upload_id,
        }
        if file_format is not None:
            payload["file_format"] = file_format
        if upload_meta:
            payload["upload_meta"] = upload_meta
        data = self._post("/lmm/completeMultipartUploadForContent", payload)
        return _pick_public_url(data)

    def fetch_material_urls(self, material_id: str, *, require_secondary: bool = False) -> dict[str, str]:
        """Poll materialInfo until primary (and optionally secondary) URLs are present."""
        payload = {
            "headers": {"Content-Type": "application/json"},
            "ids": [material_id],
            "include_raw_data": True,
            "include_secondary_content": True,
        }
        deadline = time.time() + self.config.url_poll_s
        last: dict[str, str] = {"primary": "", "secondary": ""}
        while True:
            data = self._post("/v1/cal-svc/materialInfoWithFileContentBulk", payload)
            last = _extract_content_urls(data)
            primary_ok = bool(last.get("primary"))
            secondary_ok = bool(last.get("secondary"))
            if require_secondary:
                if primary_ok and secondary_ok:
                    return last
            elif primary_ok:
                return last
            if time.time() >= deadline:
                return last
            time.sleep(self.config.url_poll_interval_s)

    def fetch_material_url(self, material_id: str) -> str:
        return self.fetch_material_urls(material_id).get("primary", "")

    def fetch_material_info_bulk(
        self,
        material_ids: list[str],
        *,
        include_secondary_content: bool = True,
        include_raw_data: bool = True,
    ) -> Any:
        """Raw materialInfoWithFileContentBulk response (for UI-free inspection)."""
        payload = {
            "headers": {"Content-Type": "application/json"},
            "ids": [mid.strip() for mid in material_ids if mid and str(mid).strip()],
            "include_raw_data": include_raw_data,
            "include_secondary_content": include_secondary_content,
        }
        if not payload["ids"]:
            raise ValueError("material_ids is empty")
        return self._post("/v1/cal-svc/materialInfoWithFileContentBulk", payload)

    def upload_content(
        self,
        material_id: str,
        *,
        content_type: str,
        file_format: str,
        body: bytes,
        mime_type: str,
        put_filename: str | None = None,
        is_public: bool | None = None,
        upload_meta: dict[str, Any] | None = None,
        complete_includes_file_format: bool = True,
    ) -> str:
        upload_id, put_url = self.init_multipart_upload(
            material_id,
            content_type=content_type,
            file_format=file_format,
            is_public=is_public,
            upload_meta=upload_meta,
        )
        etag = self.put_bytes(put_url, body, mime_type, filename=put_filename)
        complete_fmt: str | None = file_format if complete_includes_file_format else None
        return self.complete_multipart_upload(
            material_id,
            upload_id,
            etag,
            content_type=content_type,
            file_format=complete_fmt,
            is_public=is_public,
            upload_meta=upload_meta,
        )

    def upload_secondary_contents(
        self,
        material_id: str,
        *,
        file_format: str,
        body: bytes,
        mime_type: str,
        put_filename: str | None = None,
    ) -> str:
        """SECONDARY_CONTENTS multipart (svg/json/etc.) per LMM console curls."""
        meta = secondary_upload_meta(self.config.secondary_content_key)
        return self.upload_content(
            material_id,
            content_type=self.config.secondary_content_type,
            file_format=file_format,
            body=body,
            mime_type=mime_type,
            put_filename=put_filename,
            is_public=self.config.secondary_is_public,
            upload_meta=meta,
            complete_includes_file_format=False,
        )

    def upload_png(self, material_id: str, png_path: Path) -> str:
        url = self.upload_content(
            material_id,
            content_type="ORIGINAL",
            file_format="png",
            body=png_path.read_bytes(),
            mime_type="image/png",
        )
        if not url:
            url = self.fetch_material_url(material_id)
        if not url:
            raise RuntimeError("Upload completed but public PNG URL not found in response")
        return url

    def upload_secondary_diagram_file(
        self,
        material_id: str,
        sidecar_path: Path,
        *,
        file_format: str,
        mime_type: str,
    ) -> str:
        body = sidecar_path.read_bytes()
        url = self.upload_secondary_contents(
            material_id,
            file_format=file_format,
            body=body,
            mime_type=mime_type,
            put_filename=sidecar_path.name,
        )
        if not url:
            urls = self.fetch_material_urls(material_id, require_secondary=True)
            url = urls.get("secondary", "")
        if not url:
            raise RuntimeError("Secondary diagram upload completed but URL not found in response")
        return url

    def upload_secondary_diagram(
        self,
        material_id: str,
        svg_text: str,
        png_path: Path,
        *,
        gds_id: str = "",
    ) -> tuple[str, str]:
        """Try configured sidecar types; returns (public_url, label e.g. '.svg'/'svg')."""
        attempts = secondary_attempts_for_config(self.config)
        last_exc: Exception | None = None
        for variant in attempts:
            if variant.file_suffix == ".json":
                if not gds_id:
                    raise ValueError("gds_id required for secondary JSON sidecar")
                sidecar_path = write_diagram_json_sidecar(gds_id, svg_text, png_path)
            else:
                sidecar_path = write_diagram_sidecar_file(svg_text, png_path, variant.file_suffix)
            for file_format in variant.file_formats:
                label = f"{variant.file_suffix}/{file_format!r}"
                try:
                    url = self.upload_secondary_diagram_file(
                        material_id,
                        sidecar_path,
                        file_format=file_format,
                        mime_type=variant.mime_type,
                    )
                    return url, label
                except Exception as exc:  # noqa: BLE001
                    last_exc = exc
        if last_exc is not None:
            raise last_exc
        raise RuntimeError("No secondary_diagram_attempts configured")

    def upload_png_and_svg(
        self,
        material_id: str,
        png_path: Path,
        svg_text: str | None,
        *,
        gds_id: str = "",
    ) -> tuple[str, str, str]:
        """Returns (png_url, svg_url, svg_error). svg_error empty on success."""
        png_url = self.upload_png(material_id, png_path)
        svg_url = ""
        svg_error = ""
        if _upload_png_only_mode():
            return png_url, "", ""
        if svg_text and "<svg" in svg_text.lower():
            try:
                svg_url, _fmt = self.upload_secondary_diagram(
                    material_id, svg_text, png_path, gds_id=gds_id
                )
            except Exception as exc:  # noqa: BLE001
                svg_error = str(exc)
            if not svg_url:
                recovered = self.fetch_material_urls(material_id, require_secondary=True).get(
                    "secondary", ""
                )
                if recovered:
                    svg_url = recovered
                    svg_error = ""
        return png_url, svg_url, svg_error


def _chunked(items: list[dict[str, Any]], size: int) -> list[list[dict[str, Any]]]:
    return [items[i : i + size] for i in range(0, len(items), size)]


_LMM_CHECKPOINT_STR_COLS = (
    "gds_id",
    "question_id",
    "version_id",
    "subject",
    "pipeline_status",
    "diagram_png_path",
    "diagram_svg_text",
    "solution_with_image",
    "material_id",
    "lmm_diagram_png_url",
    "lmm_diagram_svg_url",
    "lmm_svg_upload_error",
    "solution_final",
    "lmm_upload_status",
    "lmm_upload_error",
)


def normalize_lmm_checkpoint_dtypes(checkpoint: pd.DataFrame) -> pd.DataFrame:
    """Empty URL columns in CSV are read as float64; coerce to str before patching."""
    if checkpoint is None or checkpoint.empty:
        return checkpoint
    out = checkpoint.copy()
    for col in _LMM_CHECKPOINT_STR_COLS:
        if col in out.columns:
            out[col] = out[col].fillna("").astype(str)
    return out


def load_lmm_checkpoint(checkpoint_path: Path | str) -> pd.DataFrame:
    path = Path(checkpoint_path)
    if not path.is_file():
        return pd.DataFrame()
    return normalize_lmm_checkpoint_dtypes(pd.read_csv(path, low_memory=False))


def _checkpoint_omit_svg_on_disk() -> bool:
    return os.environ.get("LMM_CHECKPOINT_OMIT_SVG", "1").strip().lower() not in {"0", "false", "no"}


def _upload_png_only_mode() -> bool:
    """Upload the PNG only. Set LMM_UPLOAD_PNG_ONLY=0 to also send the SVG sidecar."""
    return os.environ.get("LMM_UPLOAD_PNG_ONLY", "1").strip().lower() not in {"0", "false", "no"}


def save_lmm_checkpoint(checkpoint: pd.DataFrame, checkpoint_path: Path | str) -> None:
    out = normalize_lmm_checkpoint_dtypes(checkpoint)
    if _checkpoint_omit_svg_on_disk() and "diagram_svg_text" in out.columns:
        out = out.drop(columns=["diagram_svg_text"])
    out.to_csv(checkpoint_path, index=False)


def enrich_checkpoint_svg_from_working(checkpoint: pd.DataFrame, wdir: Path) -> pd.DataFrame:
    """Fill missing diagram_svg_text from working.parquet (slim checkpoints omit SVG on disk)."""
    if checkpoint is None or checkpoint.empty:
        return checkpoint
    out = normalize_lmm_checkpoint_dtypes(checkpoint)
    if "diagram_svg_text" not in out.columns:
        out["diagram_svg_text"] = ""
    empty_mask = out["diagram_svg_text"].astype(str).str.strip().eq("")
    if not empty_mask.any():
        return out
    from wave_io import load_working

    w = load_working(Path(wdir))
    svg_rows: list[dict[str, str]] = []
    for idx, row in w.iterrows():
        svg_rows.append(
            {
                "gds_id": str(batch_line_id(row, idx)),
                "diagram_svg_text": resolve_svg_code(row),
            }
        )
    if not svg_rows:
        return out
    svg_df = pd.DataFrame(svg_rows).drop_duplicates(subset=["gds_id"], keep="last")
    filled = svg_df.set_index("gds_id")["diagram_svg_text"]
    for i in out.index[empty_mask]:
        gid = str(out.at[i, "gds_id"])
        if gid in filled.index:
            out.at[i, "diagram_svg_text"] = filled.at[gid]
    return out


def smoke_test_one_row(
    client: LMMClient,
    row: dict[str, Any],
    *,
    upload_svg: bool = True,
) -> dict[str, Any]:
    """
    Sequential single-row test: bulk_create → primary PNG → optional secondary SVG.
    Prints each step; use before enabling parallel batch upload.
    """
    gds_id = _normalize(row.get("gds_id"))
    png_path = Path(_normalize(row.get("diagram_png_path")))
    solution = _normalize(row.get("solution_with_image"))
    svg_text = _normalize(row.get("diagram_svg_text")) or resolve_svg_code(row)

    if not gds_id:
        raise ValueError("row missing gds_id")
    if not png_path.is_file():
        raise FileNotFoundError(f"PNG not found: {png_path}")

    print(f"[1] bulk_create  gds_id={gds_id}  png={png_path.name}")
    material_id = client.bulk_create_batch([row])[0]
    print(f"    → material_id={material_id}")

    print("[2] PRIMARY png — init → PUT → complete")
    upload_id, put_url = client.init_multipart_upload(
        material_id, content_type="ORIGINAL", file_format="png"
    )
    print(f"    → upload_id={upload_id[:48]}...")
    size_kb = png_path.stat().st_size / 1024
    print(f"    → S3 PUT ({size_kb:.1f} KB)")
    etag = client.put_png(put_url, png_path)
    png_url = client.complete_multipart_upload(
        material_id, upload_id, etag, content_type="ORIGINAL", file_format="png"
    )
    print(f"    → png_url={png_url or '(empty)'}")

    svg_url = ""
    svg_error = ""
    if upload_svg and svg_text and "<svg" in svg_text.lower():
        meta_key = client.config.secondary_content_key
        sidecar_fmt = client.config.secondary_sidecar_format
        print(
            f"[3] {client.config.secondary_content_type} {sidecar_fmt} "
            f"(upload_meta.key={meta_key!r})"
        )
        try:
            svg_url, label = client.upload_secondary_diagram(
                material_id, svg_text, png_path, gds_id=gds_id
            )
            print(f"    → secondary_url={svg_url or '(empty)'} ({label})")
            svg_error = ""
        except Exception as exc:  # noqa: BLE001
            svg_error = str(exc)
            print(f"    → FAILED: {svg_error}")
    elif upload_svg:
        print("[3] SECONDARY svg — skipped (no svg_code on row)")

    print("[4] materialInfoWithFileContentBulk")
    urls = client.fetch_material_urls(material_id)
    png_url = urls.get("primary") or png_url
    if not svg_url:
        svg_url = urls.get("secondary", "")
    print(f"    → primary={png_url}")
    print(f"    → secondary={svg_url or '(none)'}")

    final_solution = solution_with_url(solution, png_url) if png_url else solution
    status = "uploaded" if png_url else "upload_failed"
    if status == "uploaded" and svg_error:
        status = "uploaded_png_only"

    return {
        **row,
        "diagram_svg_text": svg_text,
        "material_id": material_id,
        "lmm_diagram_png_url": png_url,
        "lmm_diagram_svg_url": svg_url,
        "lmm_svg_upload_error": svg_error,
        "solution_final": final_solution,
        "lmm_upload_status": status,
        "lmm_upload_error": "" if png_url else "no public PNG URL after upload",
    }


def run_bulk_create_phase(
    client: LMMClient,
    pending: pd.DataFrame,
    checkpoint_path: Path,
    *,
    limit: int | None = None,
    parallel: bool = True,
) -> pd.DataFrame:
    checkpoint = load_lmm_checkpoint(checkpoint_path)
    if not checkpoint.empty and "material_id" in checkpoint.columns:
        has_material = checkpoint["material_id"].fillna("").astype(str).str.strip().ne("")
        existing_ids = set(checkpoint.loc[has_material, "gds_id"].astype(str).tolist())
    else:
        existing_ids = set()
    to_create = pending[~pending["gds_id"].astype(str).isin(existing_ids)].to_dict("records")
    if limit:
        to_create = to_create[: int(limit)]
    if not to_create:
        print("bulk_create: nothing new to create")
        return checkpoint

    batches = _chunked(to_create, BULK_CREATE_BATCH_SIZE)
    mode = f"parallel workers={client.config.bulk_create_workers}" if parallel else "sequential"
    print(
        f"bulk_create: {len(to_create)} rows in {len(batches)} batches "
        f"(size={BULK_CREATE_BATCH_SIZE}, {mode})"
    )

    created_rows: list[dict[str, Any]] = []

    def _create_batch(batch: list[dict[str, Any]]) -> list[dict[str, Any]]:
        material_ids = client.bulk_create_batch(batch)
        out: list[dict[str, Any]] = []
        for row, material_id in zip(batch, material_ids):
            out.append(
                {
                    **row,
                    "material_id": material_id,
                    "lmm_diagram_png_url": "",
                    "lmm_diagram_svg_url": "",
                    "lmm_svg_upload_error": "",
                    "solution_final": "",
                    "lmm_upload_status": "pending_upload",
                    "lmm_upload_error": "",
                }
            )
        return out

    workers = client.config.bulk_create_workers if parallel else 1
    with ThreadPoolExecutor(max_workers=workers) as pool:
        futures = {pool.submit(_create_batch, batch): batch for batch in batches}
        for fut in as_completed(futures):
            batch = futures[fut]
            try:
                created_rows.extend(fut.result())
            except Exception as exc:  # noqa: BLE001
                for row in batch:
                    created_rows.append(
                        {
                            **row,
                            "material_id": "",
                            "lmm_diagram_png_url": "",
                            "solution_final": "",
                            "lmm_upload_status": "bulk_create_failed",
                            "lmm_upload_error": str(exc),
                        }
                    )

    new_df = pd.DataFrame(created_rows)
    if not checkpoint.empty:
        redone = set(new_df["gds_id"].astype(str))
        no_material = checkpoint.get("material_id", pd.Series("", index=checkpoint.index))
        stale = checkpoint["gds_id"].astype(str).isin(redone) & no_material.fillna("").astype(str).str.strip().eq("")
        checkpoint = pd.concat([checkpoint.loc[~stale], new_df], ignore_index=True)
    else:
        checkpoint = new_df
    save_lmm_checkpoint(checkpoint, checkpoint_path)
    print("bulk_create done:", checkpoint["lmm_upload_status"].value_counts().to_dict())
    return checkpoint


def run_upload_phase(
    client: LMMClient,
    checkpoint: pd.DataFrame,
    checkpoint_path: Path,
    *,
    limit: int | None = None,
    parallel: bool = True,
) -> pd.DataFrame:
    checkpoint = normalize_lmm_checkpoint_dtypes(checkpoint)
    checkpoint = enrich_checkpoint_svg_from_working(checkpoint, Path(checkpoint_path).parent)
    work = checkpoint[
        checkpoint["lmm_upload_status"].astype(str).isin({"pending_upload", "upload_failed"})
        & checkpoint["material_id"].fillna("").astype(str).str.strip().ne("")
    ].copy()
    if limit:
        work = work.head(int(limit))
    if work.empty:
        print("upload: no pending rows")
        return checkpoint

    workers = client.config.upload_workers if parallel else 1
    mode = f"parallel workers={workers}" if parallel else "sequential (1 at a time)"
    already_ok = int(checkpoint["lmm_upload_status"].astype(str).isin(LMM_SUCCESS_STATUSES).sum())
    print(
        f"upload: {len(work)} pending — {mode} "
        f"({already_ok} already uploaded in checkpoint; progress is per pending row)"
    )

    def _upload_row(row: dict[str, Any]) -> dict[str, Any]:
        gds_id = _normalize(row.get("gds_id"))
        material_id = _normalize(row.get("material_id"))
        png_path = Path(_normalize(row.get("diagram_png_path")))
        solution = _normalize(row.get("solution_with_image"))
        svg_text = _normalize(row.get("diagram_svg_text")) or resolve_svg_code(row)
        try:
            if not material_id:
                raise ValueError("missing material_id")
            if not png_path.is_file():
                raise FileNotFoundError(f"png not found: {png_path}")
            png_url, svg_url, svg_error = client.upload_png_and_svg(
                material_id, png_path, svg_text or None, gds_id=gds_id
            )
            final_solution = solution_with_url(solution, png_url)
            if _upload_png_only_mode():
                status = "uploaded_png_only"
            else:
                status = "uploaded" if not svg_error else "uploaded_png_only"
            return {
                "gds_id": gds_id,
                "lmm_diagram_png_url": png_url,
                "lmm_diagram_svg_url": svg_url,
                "lmm_svg_upload_error": svg_error,
                "solution_final": final_solution,
                "lmm_upload_status": status,
                "lmm_upload_error": "",
            }
        except Exception as exc:  # noqa: BLE001
            return {
                "gds_id": gds_id,
                "lmm_diagram_png_url": "",
                "lmm_diagram_svg_url": "",
                "lmm_svg_upload_error": "",
                "solution_final": "",
                "lmm_upload_status": "upload_failed",
                "lmm_upload_error": str(exc),
            }

    # Flush checkpoint during upload so Ctrl+C does not lose the whole run (override via env).
    checkpoint_flush_every = max(1, int(os.environ.get("LMM_CHECKPOINT_FLUSH_EVERY", "1000")))

    def _apply_patch(patch: dict[str, Any]) -> None:
        gds_id = str(patch["gds_id"])
        mask = checkpoint["gds_id"].astype(str) == gds_id
        for col, val in patch.items():
            if col == "gds_id":
                continue
            checkpoint.loc[mask, col] = val

    print(
        f"upload: starting {len(work)} row(s) — first line appears after the first finish "
        f"(checkpoint file every {checkpoint_flush_every} ok rows)",
        flush=True,
    )
    with ThreadPoolExecutor(max_workers=workers) as pool:
        futures = {pool.submit(_upload_row, row): row for row in work.to_dict("records")}
        done = 0
        for fut in as_completed(futures):
            patch = fut.result()
            _apply_patch(patch)
            done += 1
            if done == len(work) or done % checkpoint_flush_every == 0:
                save_lmm_checkpoint(checkpoint, checkpoint_path)
            print(f"upload progress: {done}/{len(work)}", flush=True)

    save_lmm_checkpoint(checkpoint, checkpoint_path)
    if (
        not _upload_png_only_mode()
        and os.environ.get("LMM_RECONCILE_SECONDARY_URLS", "1").strip().lower() not in {"0", "false", "no"}
    ):
        checkpoint = reconcile_checkpoint_secondary_urls(client, checkpoint)
        save_lmm_checkpoint(checkpoint, checkpoint_path)
    print("upload done:", checkpoint["lmm_upload_status"].value_counts().to_dict(), flush=True)
    return checkpoint


def reconcile_checkpoint_secondary_urls(
    client: LMMClient,
    checkpoint: pd.DataFrame,
    *,
    limit: int | None = None,
) -> pd.DataFrame:
    """Re-fetch secondary SVG URLs for ``uploaded_png_only`` rows (SVG often exists in LMM UI)."""
    if checkpoint is None or checkpoint.empty or "lmm_upload_status" not in checkpoint.columns:
        return checkpoint
    mask = checkpoint["lmm_upload_status"].astype(str).eq("uploaded_png_only")
    sub = checkpoint.loc[mask]
    if sub.empty:
        return checkpoint
    if limit is not None:
        sub = sub.head(int(limit))
    upgraded = 0
    for idx, row in sub.iterrows():
        material_id = _normalize(row.get("material_id"))
        if not material_id:
            continue
        svg_text = _normalize(row.get("diagram_svg_text")) or resolve_svg_code(row)
        if not svg_text or "<svg" not in svg_text.lower():
            continue
        sec = client.fetch_material_urls(material_id, require_secondary=True).get("secondary", "")
        if not sec:
            continue
        checkpoint.at[idx, "lmm_diagram_svg_url"] = sec
        checkpoint.at[idx, "lmm_svg_upload_error"] = ""
        checkpoint.at[idx, "lmm_upload_status"] = "uploaded"
        upgraded += 1
    if upgraded:
        print(
            f"reconcile secondary URLs: uploaded_png_only → uploaded for {upgraded} row(s)",
            flush=True,
        )
    return checkpoint


def rows_missing_secondary_svg(checkpoint: pd.DataFrame) -> pd.DataFrame:
    """PNG uploaded (material exists) but no public secondary SVG URL yet."""
    if checkpoint is None or checkpoint.empty:
        return checkpoint.iloc[0:0] if checkpoint is not None else pd.DataFrame()
    status = checkpoint["lmm_upload_status"].astype(str)
    svg_url = (
        checkpoint.get("lmm_diagram_svg_url", pd.Series("", index=checkpoint.index))
        .fillna("")
        .astype(str)
        .str.strip()
    )
    material = (
        checkpoint.get("material_id", pd.Series("", index=checkpoint.index))
        .fillna("")
        .astype(str)
        .str.strip()
    )
    svg_text = (
        checkpoint.get("diagram_svg_text", pd.Series("", index=checkpoint.index))
        .fillna("")
        .astype(str)
    )
    has_svg = svg_text.str.contains("<svg", case=False, na=False)
    png_ok = status.isin(LMM_SUCCESS_STATUSES) | status.eq("upload_failed")
    need = png_ok & material.ne("") & ~svg_url.str.startswith("http") & has_svg
    return checkpoint.loc[need].copy()


def run_retry_missing_secondary_svg_phase(
    client: LMMClient,
    checkpoint: pd.DataFrame,
    checkpoint_path: Path,
    *,
    parallel: bool = True,
    limit: int | None = None,
) -> pd.DataFrame:
    """Re-upload SECONDARY SVG for rows that already have a material_id + PNG URL."""
    checkpoint = normalize_lmm_checkpoint_dtypes(checkpoint)
    checkpoint = enrich_checkpoint_svg_from_working(checkpoint, Path(checkpoint_path).parent)
    work = rows_missing_secondary_svg(checkpoint)
    if limit is not None:
        work = work.head(int(limit))
    if work.empty:
        return checkpoint

    workers = client.config.upload_workers if parallel else 1
    print(
        f"secondary svg retry: {len(work)} row(s) missing lmm_diagram_svg_url "
        f"(workers={workers})",
        flush=True,
    )

    def _retry_row(row: dict[str, Any]) -> dict[str, Any]:
        gds_id = _normalize(row.get("gds_id"))
        material_id = _normalize(row.get("material_id"))
        png_path = Path(_normalize(row.get("diagram_png_path")))
        solution = _normalize(row.get("solution_with_image"))
        png_url = _normalize(row.get("lmm_diagram_png_url"))
        svg_text = _normalize(row.get("diagram_svg_text")) or resolve_svg_code(row)
        base = {
            "gds_id": gds_id,
            "lmm_diagram_svg_url": "",
            "lmm_svg_upload_error": "",
        }
        try:
            if not material_id:
                raise ValueError("missing material_id")
            if not png_path.is_file():
                raise FileNotFoundError(f"png not found: {png_path}")
            if not svg_text or "<svg" not in svg_text.lower():
                raise ValueError("no svg text on checkpoint row")
            svg_url, _fmt = client.upload_secondary_diagram(
                material_id, svg_text, png_path, gds_id=gds_id
            )
            svg_error = ""
            if not svg_url:
                svg_url = client.fetch_material_urls(material_id, require_secondary=True).get(
                    "secondary", ""
                )
            if not svg_url:
                raise RuntimeError("secondary upload returned no URL")
            final_solution = solution_with_url(solution, png_url) if png_url else solution
            return {
                **base,
                "lmm_diagram_svg_url": svg_url,
                "solution_final": final_solution,
                "lmm_upload_status": "uploaded",
                "lmm_upload_error": "",
            }
        except Exception as exc:  # noqa: BLE001
            return {
                **base,
                "lmm_svg_upload_error": str(exc),
                "lmm_upload_status": "uploaded_png_only" if png_url else _normalize(row.get("lmm_upload_status")),
            }

    flush_every = max(1, int(os.environ.get("LMM_CHECKPOINT_FLUSH_EVERY", "1000")))

    def _apply_patch(patch: dict[str, Any]) -> None:
        gds_id = str(patch["gds_id"])
        mask = checkpoint["gds_id"].astype(str) == gds_id
        for col, val in patch.items():
            if col == "gds_id":
                continue
            checkpoint.loc[mask, col] = val

    done = 0
    with ThreadPoolExecutor(max_workers=workers) as pool:
        futures = {pool.submit(_retry_row, row): row for row in work.to_dict("records")}
        for fut in as_completed(futures):
            _apply_patch(fut.result())
            done += 1
            if done == len(work) or done % flush_every == 0:
                save_lmm_checkpoint(checkpoint, checkpoint_path)
            if done == 1 or done % 50 == 0 or done == len(work):
                print(f"secondary svg retry progress: {done}/{len(work)}", flush=True)

    save_lmm_checkpoint(checkpoint, checkpoint_path)
    checkpoint = reconcile_checkpoint_secondary_urls(client, checkpoint)
    still = len(rows_missing_secondary_svg(checkpoint))
    print(f"secondary svg retry done: {still} row(s) still missing SVG URL", flush=True)
    return checkpoint


LMM_AUTO_RETRY_ROUNDS = 2
LMM_AUTO_RETRY_WAIT_S = 60.0


def _cdn_blocked_error(text: str) -> bool:
    return "Request blocked" in text or "The request could not be satisfied" in text


def summarize_lmm_retry_work(checkpoint: pd.DataFrame) -> dict[str, int]:
    """Counts rows that still need LMM upload or CDN-blocked bulk_create."""
    if checkpoint is None or checkpoint.empty or "lmm_upload_status" not in checkpoint.columns:
        return {"upload_failed": 0, "bulk_create_blocked": 0, "pending_upload": 0, "total": 0}
    status = checkpoint["lmm_upload_status"].astype(str)
    errors = checkpoint.get("lmm_upload_error", pd.Series("", index=checkpoint.index)).fillna("").astype(str)
    material = checkpoint.get("material_id", pd.Series("", index=checkpoint.index)).fillna("").astype(str).str.strip()
    upload_failed = int(status.eq("upload_failed").sum())
    create_blocked = int((status.eq("bulk_create_failed") & errors.map(_cdn_blocked_error)).sum())
    pending_upload = int(
        (status.eq("pending_upload") & material.ne("")).sum()
    )
    total = upload_failed + create_blocked + pending_upload
    return {
        "upload_failed": upload_failed,
        "bulk_create_blocked": create_blocked,
        "pending_upload": pending_upload,
        "total": total,
    }


def write_lmm_failure_report(checkpoint: pd.DataFrame, dest: Path) -> int:
    """Write gds_id + status + error for rows not in LMM_SUCCESS_STATUSES."""
    if checkpoint is None or checkpoint.empty:
        dest.write_text("gds_id,lmm_upload_status,lmm_upload_error\n", encoding="utf-8")
        return 0
    status = checkpoint["lmm_upload_status"].astype(str)
    material = checkpoint.get("material_id", pd.Series("", index=checkpoint.index)).fillna("").astype(str).str.strip()
    bad = ~status.isin(LMM_SUCCESS_STATUSES) & ~(
        status.eq("pending_upload") & material.eq("")
    )
    rows = checkpoint.loc[bad].copy()
    if rows.empty:
        if dest.is_file():
            dest.unlink()
        return 0
    cols = [c for c in ("gds_id", "question_id", "version_id", "lmm_upload_status", "lmm_upload_error", "material_id") if c in rows.columns]
    rows[cols].to_csv(dest, index=False)
    return len(rows)


def _retry_lmm_failures_one_round(
    client: LMMClient,
    pending: pd.DataFrame,
    checkpoint: pd.DataFrame,
    checkpoint_path: Path,
    *,
    limit: int | None = None,
    wait_s: float,
    round_n: int,
    round_total: int,
) -> pd.DataFrame:
    counts = summarize_lmm_retry_work(checkpoint)
    if counts["total"] == 0:
        return checkpoint
    print(
        f"[lmm] retry round {round_n}/{round_total}: "
        f"{counts['upload_failed']} upload_failed, "
        f"{counts['bulk_create_blocked']} bulk_create_blocked (CDN), "
        f"{counts['pending_upload']} pending_upload; wait {wait_s:.0f}s",
        flush=True,
    )
    time.sleep(wait_s)
    status = checkpoint["lmm_upload_status"].astype(str)
    errors = checkpoint.get("lmm_upload_error", pd.Series("", index=checkpoint.index)).fillna("").astype(str)
    create_blocked = status.eq("bulk_create_failed") & errors.map(_cdn_blocked_error)
    if create_blocked.any():
        checkpoint = checkpoint.loc[~create_blocked].reset_index(drop=True)
        save_lmm_checkpoint(checkpoint, checkpoint_path)
        checkpoint = run_bulk_create_phase(client, pending, checkpoint_path, limit=limit, parallel=True)
    return run_upload_phase(client, checkpoint, checkpoint_path, parallel=client.config.upload_workers > 1)


def retry_failed_lmm_rows(
    client: LMMClient,
    pending: pd.DataFrame,
    checkpoint: pd.DataFrame,
    checkpoint_path: Path,
    *,
    limit: int | None = None,
    rounds: int | None = None,
    wait_s: float | None = None,
) -> pd.DataFrame:
    """Extra rounds at the end of the LMM step for rows that still failed.

    upload_failed rows already have a material, so only the upload is resent.
    bulk_create_failed rows are re-created only when the CDN blocked the request
    (it never reached LMM); other create errors may have created a material, so they
    are left for a person to check to avoid a second material for the same question.
    """
    rounds = int(os.getenv("LMM_AUTO_RETRY_ROUNDS", LMM_AUTO_RETRY_ROUNDS)) if rounds is None else rounds
    wait_s = float(os.getenv("LMM_AUTO_RETRY_WAIT_S", LMM_AUTO_RETRY_WAIT_S)) if wait_s is None else wait_s
    for n in range(1, rounds + 1):
        if summarize_lmm_retry_work(checkpoint)["total"] == 0:
            return checkpoint
        checkpoint = _retry_lmm_failures_one_round(
            client,
            pending,
            checkpoint,
            checkpoint_path,
            limit=limit,
            wait_s=wait_s,
            round_n=n,
            round_total=rounds,
        )
    return checkpoint


def retry_lmm_failures_until_clean(
    client: LMMClient,
    pending: pd.DataFrame,
    checkpoint: pd.DataFrame,
    checkpoint_path: Path,
    *,
    limit: int | None = None,
    max_rounds: int | None = None,
    wait_s: float | None = None,
) -> pd.DataFrame:
    """Retry only failed / pending LMM rows until none remain or max_rounds is hit.

    Intended for small tail batches (e.g. dozens of upload_failed after a wave LMM).
    Use low upload_workers on the client (1–2) to reduce CDN 403s.
    """
    max_rounds = int(os.getenv("LMM_RETRY_MAX_ROUNDS", "40")) if max_rounds is None else int(max_rounds)
    wait_s = float(os.getenv("LMM_RETRY_WAIT_S", "45")) if wait_s is None else float(wait_s)
    for n in range(1, max_rounds + 1):
        counts = summarize_lmm_retry_work(checkpoint)
        if counts["total"] == 0:
            print("[lmm] retry: no rows left to fix", flush=True)
            return checkpoint
        checkpoint = _retry_lmm_failures_one_round(
            client,
            pending,
            checkpoint,
            checkpoint_path,
            limit=limit,
            wait_s=wait_s,
            round_n=n,
            round_total=max_rounds,
        )
    left = summarize_lmm_retry_work(checkpoint)
    if left["total"]:
        print(f"[lmm] retry: stopped after {max_rounds} round(s); still {left['total']} row(s) to fix", flush=True)
    return checkpoint
