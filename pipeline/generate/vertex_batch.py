"""Vertex Gemini Batch: JSONL on GCS, submit, poll, parse, stage timing log."""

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
import re
import subprocess
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable

from gemini_client import make_gemini_client, vertex_project, vertex_region
from jsonl_pack import (  # noqa: F401
    BatchJsonlAudit,
    OPENAI_BATCH_MAX_BYTES,
    OPENAI_BATCH_MAX_LINES,
    OPENAI_PACK_BYTES_DEFAULT,
    VERTEX_BATCH_MAX_BYTES,
    VERTEX_BATCH_MAX_LINES,
    VERTEX_PACK_BYTES_DEFAULT,
    audit_batch_jsonl,
    jsonl_utf8_line,
    openai_pack_limits,
    pack_serialized_records,
    persist_jsonl_audit,
    vertex_pack_limits,
    write_jsonl,
    write_jsonl_bytes,
    write_payload_too_large_file,
)

# GCP labels: lowercase, digits, _ and - only. "SVG_Pipeline" is stored as svg_pipeline.
COST_LABEL_KEY = "svg_pipeline"
COST_LABEL_VALUE = "inline-solution-images"


def _gcp_label_token(raw: str, *, fallback: str = "x") -> str:
    """GCP job labels: lowercase, digits, _ and -, max 63 chars."""
    text = str(raw or "").strip().lower().replace(" ", "-").replace(".", "-")
    text = re.sub(r"[^a-z0-9_-]+", "-", text)
    text = text.strip("-_")[:63]
    return text or fallback


def vertex_cost_labels(*, stage: str = "", model: str = "") -> dict[str, str]:
    """GCP labels for Cloud Billing (must be set on BatchPredictionJob create)."""
    key = _gcp_label_token(os.getenv("VERTEX_COST_LABEL_KEY") or COST_LABEL_KEY, fallback=COST_LABEL_KEY)
    val = _gcp_label_token(os.getenv("VERTEX_COST_LABEL_VALUE") or COST_LABEL_VALUE, fallback=COST_LABEL_VALUE)
    labels = {key: val}
    wave = _gcp_label_token(os.getenv("WAVE_ID") or "")
    if wave:
        labels["wave"] = wave
    step = _gcp_label_token(stage or os.getenv("WAVE_CURRENT_STEP") or "")
    if step:
        labels["stage"] = step
    mdl = _gcp_label_token(model)
    if mdl:
        labels["model"] = mdl
    return labels


def vertex_publisher_model(model: str) -> str:
    """Same mapping google-genai uses for Vertex Batch (`publishers/google/models/…`)."""
    text = str(model or "").strip()
    if not text:
        raise ValueError("model is required")
    if text.startswith("projects/") or text.startswith("models/") or text.startswith("publishers/"):
        return text
    if "/" in text:
        publisher, model_id = text.split("/", 1)
        return f"publishers/{publisher}/models/{model_id}"
    return f"publishers/google/models/{text}"


def vertex_batch_create_body(
    *,
    model: str,
    src_uri: str,
    dest_uri: str,
    display_name: str,
    labels: dict[str, str] | None = None,
) -> dict[str, Any]:
    """Body for POST …/batchPredictionJobs — labels on create reach Billing."""
    body: dict[str, Any] = {
        "displayName": display_name,
        "model": vertex_publisher_model(model),
        "inputConfig": {
            "instancesFormat": "jsonl",
            "gcsSource": {"uris": [src_uri]},
        },
        "outputConfig": {
            "predictionsFormat": "jsonl",
            "gcsDestination": {"outputUriPrefix": dest_uri},
        },
    }
    if labels:
        body["labels"] = dict(labels)
    return body


def apply_vertex_batch_labels(job_name: str, labels: dict[str, str]) -> None:
    """PATCH labels on an existing job (console/metadata). Prefer labels on create for billing."""
    name = str(job_name or "").strip()
    if not name or not labels:
        return
    import google.auth
    from google.auth.transport.requests import AuthorizedSession

    creds, _ = google.auth.default(scopes=["https://www.googleapis.com/auth/cloud-platform"])
    loc = vertex_region() or "global"
    host = "https://aiplatform.googleapis.com" if loc == "global" else f"https://{loc}-aiplatform.googleapis.com"
    url = f"{host}/v1/{name}?updateMask=labels"
    session = AuthorizedSession(creds)
    response = session.patch(url, json={"labels": labels}, timeout=60)
    if response.status_code >= 300:
        raise RuntimeError(f"HTTP {response.status_code}: {response.text[:400]}")


def create_vertex_batch_prediction_job(
    *,
    model: str,
    src_uri: str,
    dest_uri: str,
    display_name: str,
    labels: dict[str, str] | None = None,
):
    """Create BatchPredictionJob with labels (same resource as aiplatform.BatchPredictionJob.create)."""
    import google.auth
    from google.auth.transport.requests import AuthorizedSession

    project = vertex_project()
    if not project:
        raise ValueError("VERTEX_AI_PROJECT (or GOOGLE_CLOUD_PROJECT) is required")
    loc = vertex_region() or "global"
    host = "https://aiplatform.googleapis.com" if loc == "global" else f"https://{loc}-aiplatform.googleapis.com"
    url = f"{host}/v1/projects/{project}/locations/{loc}/batchPredictionJobs"
    body = vertex_batch_create_body(
        model=model,
        src_uri=src_uri,
        dest_uri=dest_uri,
        display_name=display_name,
        labels=labels,
    )
    creds, _ = google.auth.default(scopes=["https://www.googleapis.com/auth/cloud-platform"])
    session = AuthorizedSession(creds)
    response = session.post(url, json=body, timeout=120)
    if response.status_code >= 300:
        raise RuntimeError(f"HTTP {response.status_code}: {response.text[:800]}")
    payload = response.json()
    name = str(payload.get("name") or "").strip()
    if not name:
        raise RuntimeError(f"BatchPredictionJob create returned no name: {payload!r}"[:800])

    class _Job:
        pass

    job = _Job()
    job.name = name
    job.raw = payload
    return job

JOB_POLL_STATES_DONE = {
    "JOB_STATE_SUCCEEDED",
    "JOB_STATE_PARTIALLY_SUCCEEDED",
    "JOB_STATE_FAILED",
    "JOB_STATE_CANCELLED",
    "JOB_STATE_EXPIRED",
    "JOB_STATE_PAUSED",
    "SUCCEEDED",
    "FAILED",
    "CANCELLED",
    "CANCELED",
    "EXPIRED",
    "FINISHED",
    "PAUSED",
}

def job_state_token(job) -> str:
    raw = getattr(job, "state", None)
    if raw is None:
        return ""
    name = getattr(raw, "name", None) or getattr(raw, "value", None) or raw
    return str(name).split(".")[-1].upper().replace(" ", "_")


def job_is_done(job) -> bool:
    token = job_state_token(job)
    if token in JOB_POLL_STATES_DONE:
        return True
    return token.endswith("SUCCEEDED") or token.endswith("FAILED") or token.endswith("FINISHED")


@dataclass
class StageTiming:
    stage: str
    n_rows: int
    t_submit: str = ""
    t_job_succeeded: str = ""
    t_merged: str = ""
    elapsed_s: float = 0.0
    job_name: str = ""
    status: str = ""
    extra: str = ""
    input_tokens: int = 0
    output_tokens: int = 0
    thinking_tokens: int = 0
    total_tokens: int = 0
    n_usage_lines: int = 0
    token_source: str = ""


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def gcs_bucket() -> str:
    bucket = (
        os.getenv("BATCH_GCS_BUCKET")
        or os.getenv("VERTEX_BATCH_BUCKET")
        or f"{vertex_project()}-svg-batch"
    ).strip()
    return bucket.removeprefix("gs://").split("/")[0]


def gcs_prefix(root_stem: str = "svg_batch_778k") -> str:
    return os.getenv("BATCH_GCS_PREFIX", root_stem).strip().strip("/")


def gs_uri(*parts: str) -> str:
    clean = "/".join(str(p).strip("/") for p in parts if str(p).strip("/"))
    return f"gs://{gcs_bucket()}/{clean}"


_STORAGE_CLIENT = None
_STORAGE_CLIENT_LOCK = threading.Lock()


def _use_storage_client():
    """One client per process: building one runs `gcloud config get project` (~1-2 s)."""
    global _STORAGE_CLIENT
    if _STORAGE_CLIENT is not None:
        return _STORAGE_CLIENT
    with _STORAGE_CLIENT_LOCK:
        if _STORAGE_CLIENT is not None:
            return _STORAGE_CLIENT
        try:
            from google.cloud import storage  # type: ignore

            _STORAGE_CLIENT = storage.Client(project=vertex_project() or None)
            return _STORAGE_CLIENT
        except Exception as exc:
            print(f"[gcs] python client unused: {exc}", flush=True)
            return None


def gcs_upload_workers() -> int:
    raw = (os.getenv("GCS_UPLOAD_WORKERS") or "16").strip()
    try:
        return max(1, min(int(raw), 64))
    except ValueError:
        return 16


def gcs_blob_exists(gs_path: str, client=None) -> bool:
    """True when the object is already in the bucket. False on any lookup error."""
    gs_path = str(gs_path or "").strip()
    if not gs_path.startswith("gs://"):
        return False
    try:
        storage_client = client if client is not None else _use_storage_client()
        if storage_client is None:
            return False
        bucket_name, blob_name = _split_gs_uri(gs_path)
        if not bucket_name or not blob_name:
            return False
        return bool(storage_client.bucket(bucket_name).blob(blob_name).exists())
    except Exception:
        return False


def _retry_upload(local_path: Path, gs_path: str, *, client=None, attempts: int = 4, skip_existing: bool = True) -> str:
    if skip_existing and gcs_blob_exists(gs_path, client=client):
        return gs_path
    last: Exception | None = None
    for i in range(attempts):
        try:
            return upload_file_to_gcs(local_path, gs_path, client=client)
        except Exception as exc:  # noqa: BLE001
            last = exc
            wait = min(2 ** i, 16)
            print(f"[gcs] retry {i + 1}/{attempts} {gs_path}: {exc} (sleep {wait}s)", flush=True)
            time.sleep(wait)
    raise RuntimeError(f"GCS upload failed after {attempts} tries: {gs_path}") from last


def upload_file_to_gcs(local_path: Path, gs_path: str, client=None) -> str:
    """Upload a local file to gs://... and return the gs URI. ADC / Python client first; gcloud optional."""
    local_path = Path(local_path)
    gs_path = gs_path if gs_path.startswith("gs://") else gs_uri(gs_path)
    storage_client = client if client is not None else _use_storage_client()
    if storage_client is not None:
        bucket_name, blob_name = _split_gs_uri(gs_path)
        storage_client.bucket(bucket_name).blob(blob_name).upload_from_filename(str(local_path))
        return gs_path
    try:
        _upload_file_to_gcs_adc(local_path, gs_path)
        return gs_path
    except RuntimeError:
        raise
    except Exception as exc:
        print(f"[gcs] ADC upload failed: {exc}", flush=True)
    import shutil

    if not shutil.which("gcloud"):
        raise RuntimeError(
            "GCS upload needs Application Default Credentials, not the gcloud CLI.\n"
            "On the instance:\n"
            '  export GOOGLE_APPLICATION_CREDENTIALS=/path/to/vertex-sa.json\n'
            "Grant that SA Storage Object Admin on the batch bucket. "
            "google-cloud-storage is already in requirements.txt."
        )
    proc = subprocess.run(
        ["gcloud", "storage", "cp", str(local_path), gs_path],
        check=False,
        capture_output=True,
        text=True,
    )
    if proc.returncode != 0:
        err = (proc.stderr or proc.stdout or "").strip()
        raise RuntimeError(
            f"gcloud storage cp failed ({proc.returncode}): {gs_path}\n{err}"
        )
    return gs_path


def _adc_principal(creds) -> str:
    for attr in ("service_account_email", "signer_email", "_service_account_email"):
        email = getattr(creds, attr, None)
        if email:
            return str(email)
    info = getattr(creds, "_json_key", None) or {}
    if isinstance(info, dict) and info.get("client_email"):
        return str(info["client_email"])
    return type(creds).__name__


def assert_adc() -> dict[str, str]:
    """Verify notebook ADC. Poll/upload/download use this, not `gcloud auth login`."""
    import google.auth
    import google.auth.transport.requests

    key_path = (os.getenv("GOOGLE_APPLICATION_CREDENTIALS") or "").strip()
    try:
        creds, detected_project = google.auth.default(
            scopes=["https://www.googleapis.com/auth/cloud-platform"]
        )
        creds.refresh(google.auth.transport.requests.Request())
    except Exception as exc:
        raise RuntimeError(
            "No Application Default Credentials in this notebook kernel.\n"
            "Set a service-account JSON in the auth cell (do not paste the key):\n"
            '  os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = "/path/to/sa.json"\n'
            "Then re-run that cell. Terminal `gcloud auth login` is not required "
            "and expires independently of this path."
        ) from exc

    info = {
        "principal": _adc_principal(creds),
        "project": vertex_project() or str(detected_project or ""),
        "credentials_file": key_path or "(not set; using default ADC)",
        "token_ok": "yes" if getattr(creds, "token", None) else "no",
    }
    print("ADC ok — poll / GCS upload / download use this, not `gcloud auth login`.")
    print("  principal:", info["principal"])
    print("  project:", info["project"])
    print("  GOOGLE_APPLICATION_CREDENTIALS:", info["credentials_file"])
    return info


def _adc_access_token() -> str:
    """Token from application-default credentials (notebook/Vertex), not gcloud user login."""
    try:
        import google.auth
        import google.auth.transport.requests

        creds, _ = google.auth.default(
            scopes=["https://www.googleapis.com/auth/cloud-platform"]
        )
        creds.refresh(google.auth.transport.requests.Request())
        return creds.token
    except Exception:
        pass
    import shutil

    if not shutil.which("gcloud"):
        raise RuntimeError(
            "No Application Default Credentials. Set GOOGLE_APPLICATION_CREDENTIALS "
            "to a Vertex service-account JSON on this machine. The gcloud CLI is not required."
        )
    proc = subprocess.run(
        ["gcloud", "auth", "application-default", "print-access-token"],
        check=False,
        capture_output=True,
        text=True,
    )
    token = (proc.stdout or "").strip()
    if proc.returncode != 0 or not token:
        raise RuntimeError(
            "No Application Default Credentials in this process. "
            "In the notebook auth cell set GOOGLE_APPLICATION_CREDENTIALS "
            "to a service-account JSON path (do not paste the key)."
        )
    return token


def _split_gs_uri(gs_path: str) -> tuple[str, str]:
    without = gs_path[len("gs://") :]
    bucket_name, _, blob_name = without.partition("/")
    return bucket_name, blob_name


def _upload_file_to_gcs_adc(local_path: Path, gs_path: str) -> None:
    """Upload via GCS JSON API using ADC. Avoids expired `gcloud auth login` tokens."""
    import urllib.error
    import urllib.parse
    import urllib.request

    bucket_name, blob_name = _split_gs_uri(gs_path)
    token = _adc_access_token()
    project = vertex_project()
    quoted = urllib.parse.quote(blob_name, safe="")
    url = (
        f"https://storage.googleapis.com/upload/storage/v1/b/{bucket_name}/o"
        f"?uploadType=media&name={quoted}"
    )
    data = local_path.read_bytes()
    req = urllib.request.Request(url, data=data, method="POST")
    req.add_header("Authorization", f"Bearer {token}")
    req.add_header("Content-Type", "application/octet-stream")
    if project:
        req.add_header("x-goog-user-project", project)
    try:
        with urllib.request.urlopen(req, timeout=120) as resp:
            resp.read()
    except urllib.error.HTTPError as exc:
        body = exc.read().decode("utf-8", errors="replace")[:2000]
        raise RuntimeError(
            f"GCS upload failed ({exc.code}) {gs_path}\n{body}\n"
            "If 404: create the bucket, e.g.\n"
            f"  gcloud storage buckets create gs://{bucket_name} "
            f"--project={project or 'YOUR_PROJECT'} --location=us\n"
            "If 401/403: re-run the notebook auth cell with a valid "
            "GOOGLE_APPLICATION_CREDENTIALS JSON, and grant Storage Object Admin "
            "on that bucket."
        ) from exc


def upload_bytes_to_gcs(data: bytes, gs_path: str, content_type: str = "application/octet-stream") -> str:
    gs_path = gs_path if gs_path.startswith("gs://") else gs_uri(gs_path)
    tmp = Path(os.getenv("TMPDIR", "/tmp")) / Path(gs_path).name
    tmp.write_bytes(data)
    try:
        return upload_file_to_gcs(tmp, gs_path)
    finally:
        tmp.unlink(missing_ok=True)


def download_gcs_file(gs_uri: str, dest: Path) -> Path:
    """Download one gs:// object to dest."""
    gs_uri = str(gs_uri or "").strip()
    if not gs_uri.startswith("gs://"):
        raise ValueError(f"not a gs:// URI: {gs_uri!r}")
    dest = Path(dest)
    dest.parent.mkdir(parents=True, exist_ok=True)
    without = gs_uri[len("gs://") :]
    bucket_name, _, blob_name = without.partition("/")
    client = _use_storage_client()
    if client is None:
        raise RuntimeError(f"No GCS client to download {gs_uri}")
    client.bucket(bucket_name).blob(blob_name).download_to_filename(str(dest))
    return dest


def download_gcs_prefix(gs_dir: str, dest_dir: Path) -> list[Path]:
    dest_dir = Path(dest_dir)
    dest_dir.mkdir(parents=True, exist_ok=True)
    prefix = gs_dir if gs_dir.endswith("/") else gs_dir + "/"
    client = _use_storage_client()
    downloaded: list[Path] = []
    if client is not None:
        without = prefix[len("gs://") :]
        bucket_name, _, blob_prefix = without.partition("/")
        for blob in client.bucket(bucket_name).list_blobs(prefix=blob_prefix):
            if blob.name.endswith("/"):
                continue
            out = dest_dir / Path(blob.name).name
            blob.download_to_filename(str(out))
            downloaded.append(out)
        return downloaded
    downloaded = _download_gcs_prefix_adc(prefix, dest_dir)
    if downloaded:
        return downloaded
    proc = subprocess.run(
        ["gcloud", "storage", "cp", "-r", prefix + "*", str(dest_dir)],
        check=False,
        capture_output=True,
        text=True,
    )
    if proc.returncode != 0:
        err = (proc.stderr or proc.stdout or "").strip()
        raise RuntimeError(f"GCS download failed for {prefix}\n{err}")
    return sorted(p for p in dest_dir.glob("*") if p.is_file())


def _download_gcs_prefix_adc(gs_prefix: str, dest_dir: Path) -> list[Path]:
    """List + download objects with ADC. Avoids hung `gcloud auth login` prompts."""
    import urllib.error
    import urllib.parse
    import urllib.request

    bucket_name, blob_prefix = _split_gs_uri(gs_prefix)
    token = _adc_access_token()
    project = vertex_project()
    params = urllib.parse.urlencode({"prefix": blob_prefix})
    list_url = f"https://storage.googleapis.com/storage/v1/b/{bucket_name}/o?{params}"
    req = urllib.request.Request(list_url)
    req.add_header("Authorization", f"Bearer {token}")
    if project:
        req.add_header("x-goog-user-project", project)
    with urllib.request.urlopen(req, timeout=120) as resp:
        payload = json.loads(resp.read().decode("utf-8"))
    items = payload.get("items") or []
    downloaded: list[Path] = []
    for item in items:
        name = str(item.get("name") or "")
        if not name or name.endswith("/"):
            continue
        quoted = urllib.parse.quote(name, safe="")
        media_url = (
            f"https://storage.googleapis.com/storage/v1/b/{bucket_name}/o/"
            f"{quoted}?alt=media"
        )
        get_req = urllib.request.Request(media_url)
        get_req.add_header("Authorization", f"Bearer {token}")
        if project:
            get_req.add_header("x-goog-user-project", project)
        out = dest_dir / Path(name).name
        with urllib.request.urlopen(get_req, timeout=120) as resp:
            out.write_bytes(resp.read())
        downloaded.append(out)
    return downloaded


def file_data_part(gs_path: str, mime_type: str = "image/jpeg") -> dict[str, Any]:
    return {"fileData": {"fileUri": gs_path, "mimeType": mime_type}}


def text_part(text: str) -> dict[str, Any]:
    return {"text": text}


def generate_content_request(
    *,
    user_parts: list[dict[str, Any]],
    system_instruction: str | None = None,
    temperature: float = 1.0,
    thinking_level: str | None = None,
    response_mime_type: str | None = None,
) -> dict[str, Any]:
    request: dict[str, Any] = {
        "contents": [{"role": "user", "parts": user_parts}],
        "generationConfig": {"temperature": temperature},
    }
    if system_instruction:
        request["systemInstruction"] = {"parts": [{"text": system_instruction}]}
    if thinking_level:
        request["generationConfig"]["thinkingConfig"] = {
            "thinkingLevel": str(thinking_level).upper()
        }
    if response_mime_type:
        request["generationConfig"]["responseMimeType"] = response_mime_type
    return request


def serialize_vertex_request(item: tuple) -> tuple[tuple, bytes, str]:
    idx, req, line_id = _unpack_request(item)
    raw = jsonl_utf8_line({"id": line_id, "request": req})
    return item, raw, line_id


def _unpack_request(item: tuple) -> tuple[int, dict[str, Any], str]:
    if len(item) >= 3:
        idx, req, line_id = item[0], item[1], item[2]
        return int(idx), req, str(line_id)
    idx, req = item[0], item[1]
    return int(idx), req, f"row_{int(idx):04d}"


def write_vertex_jsonl(path: Path, requests: list[tuple]) -> Path:
    """Each line: {id, request}. `id` is GDS question id when the builder supplied it."""
    return write_jsonl_bytes(path, (serialize_vertex_request(item)[1] for item in requests))


def extract_text_from_prediction(obj: dict[str, Any]) -> str:
    if not isinstance(obj, dict):
        return ""
    if obj.get("error") or (isinstance(obj.get("status"), dict) and obj["status"].get("error")):
        err = obj.get("error") or obj.get("status", {})
        return f"ERROR:{err}"
    resp = obj.get("response") or obj.get("prediction") or obj
    if isinstance(resp, list) and resp:
        resp = resp[0]
    if not isinstance(resp, dict):
        return str(resp or "")
    candidates = resp.get("candidates") or []
    if candidates:
        content = (candidates[0] or {}).get("content") or {}
        parts = content.get("parts") or []
        texts = [p.get("text", "") for p in parts if isinstance(p, dict) and p.get("text")]
        if texts:
            return "\n".join(texts)
    return resp.get("text") or ""


def strip_thought_signatures(obj: Any) -> Any:
    """Remove Gemini thinking `thoughtSignature` blobs from stored predictions."""
    if isinstance(obj, dict):
        return {k: strip_thought_signatures(v) for k, v in obj.items() if k != "thoughtSignature"}
    if isinstance(obj, list):
        return [strip_thought_signatures(v) for v in obj]
    return obj


def sanitize_vertex_prediction_jsonl(path: Path) -> int:
    """Rewrite a predictions JSONL file without `thoughtSignature` keys."""
    path = Path(path)
    if not path.is_file():
        return 0
    out_lines: list[str] = []
    for line in path.read_text(encoding="utf-8").splitlines():
        if not line.strip():
            continue
        try:
            obj = json.loads(line)
        except json.JSONDecodeError:
            out_lines.append(line)
            continue
        if isinstance(obj, dict):
            obj = strip_thought_signatures(obj)
        out_lines.append(json.dumps(obj, ensure_ascii=False))
    path.write_text("\n".join(out_lines) + ("\n" if out_lines else ""), encoding="utf-8")
    return len(out_lines)


def sanitize_vertex_prediction_files(paths: list[Path]) -> list[Path]:
    """Strip thoughtSignature from downloaded Vertex batch prediction files."""
    cleaned: list[Path] = []
    for path in paths:
        path = Path(path)
        if not path.is_file():
            continue
        if path.suffix.lower() not in {".jsonl", ".json"} and "prediction" not in path.name.lower():
            continue
        sanitize_vertex_prediction_jsonl(path)
        cleaned.append(path)
    return cleaned


def is_batch_text_error(text: str) -> bool:
    t = (text or "").strip()
    return not t or t.upper().startswith("ERROR:")


@dataclass
class BatchPredictionAudit:
    stage: str
    expected_ids: list[str]
    ok_ids: list[str]
    error_ids: list[str]
    missing_ids: list[str]
    error_details: dict[str, str]

    @property
    def failed_ids(self) -> list[str]:
        return list(dict.fromkeys(self.error_ids + self.missing_ids))


def read_keys_batch_line_ids(keys_path: Path | str) -> list[str]:
    keys_path = Path(keys_path)
    if not keys_path.is_file():
        return []
    raw = json.loads(keys_path.read_text(encoding="utf-8"))
    if not raw:
        return []
    if isinstance(raw[0], dict):
        return [
            str(item.get("batch_line_id") or f"row_{int(item['idx']):04d}")
            for item in raw
        ]
    return [f"row_{int(idx):04d}" for idx in raw]


def read_input_jsonl_by_id(path: Path | str) -> dict[str, dict[str, Any]]:
    path = Path(path)
    out: dict[str, dict[str, Any]] = {}
    if not path.is_file():
        return out
    for line in path.read_text(encoding="utf-8").splitlines():
        if not line.strip():
            continue
        try:
            obj = json.loads(line)
        except json.JSONDecodeError:
            continue
        if not isinstance(obj, dict):
            continue
        key = str(obj.get("id") or obj.get("custom_id") or "").strip()
        if key:
            out[key] = obj
    return out


def _prediction_line_outcome(obj: dict[str, Any]) -> tuple[str, str, str]:
    """Return (text, status, error_detail) where status is ok | error."""
    text = extract_text_from_prediction(obj)
    if obj.get("error"):
        err = obj.get("error")
        detail = err if isinstance(err, str) else json.dumps(err, ensure_ascii=False)
        return text or f"ERROR:{detail}", "error", detail
    status_obj = obj.get("status")
    if isinstance(status_obj, dict) and status_obj.get("error"):
        err = status_obj.get("error")
        detail = err if isinstance(err, str) else json.dumps(err, ensure_ascii=False)
        return text or f"ERROR:{detail}", "error", detail
    resp = obj.get("response") or {}
    if isinstance(resp, dict) and resp.get("status_code", 200) >= 400:
        detail = json.dumps(resp, ensure_ascii=False)[:2000]
        return text or f"ERROR:{detail}", "error", detail
    if is_batch_text_error(text):
        return text, "error", text[:2000]
    return text, "ok", ""


def parse_batch_predictions_detailed(paths: list[Path]) -> dict[str, tuple[str, str, str]]:
    """Map batch line id → (text, status, error_detail). Later files overwrite earlier ids."""
    parsed: dict[str, tuple[str, str, str]] = {}
    order_outcomes: list[tuple[str, str, str]] = []
    for path in paths:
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
            if not isinstance(obj, dict):
                continue
            text, status, detail = _prediction_line_outcome(obj)
            key = str(obj.get("id") or obj.get("key") or obj.get("custom_id") or "").strip()
            outcome = (text, status, detail)
            if key:
                parsed[key] = outcome
            order_outcomes.append(outcome)
    if parsed:
        return parsed
    return {f"row_{i:04d}": outcome for i, outcome in enumerate(order_outcomes)}


def parse_batch_output_jsonl(paths: list[Path]) -> dict[str, str]:
    """Map batch line id → successful response text only."""
    detailed = parse_batch_predictions_detailed(paths)
    return {
        key: text
        for key, (text, status, _) in detailed.items()
        if status == "ok" and not is_batch_text_error(text)
    }


def audit_batch_predictions(
    stage: str,
    expected_ids: list[str],
    prediction_paths: list[Path],
) -> BatchPredictionAudit:
    detailed = parse_batch_predictions_detailed(prediction_paths)
    ok_ids: list[str] = []
    error_ids: list[str] = []
    error_details: dict[str, str] = {}
    for line_id in expected_ids:
        if line_id not in detailed:
            continue
        _, status, detail = detailed[line_id]
        if status == "ok":
            ok_ids.append(line_id)
        else:
            error_ids.append(line_id)
            if detail:
                error_details[line_id] = detail
    missing_ids = [line_id for line_id in expected_ids if line_id not in detailed]
    return BatchPredictionAudit(
        stage=stage,
        expected_ids=list(expected_ids),
        ok_ids=ok_ids,
        error_ids=error_ids,
        missing_ids=missing_ids,
        error_details=error_details,
    )


def write_batch_failure_report(stage_dir: Path | str, audit: BatchPredictionAudit) -> Path:
    import pandas as pd

    stage_dir = Path(stage_dir)
    rows = []
    for line_id in audit.expected_ids:
        if line_id in audit.ok_ids:
            status = "ok"
            err = ""
        elif line_id in audit.error_ids:
            status = "error"
            err = audit.error_details.get(line_id, "")
        else:
            status = "missing"
            err = ""
        rows.append({"batch_line_id": line_id, "status": status, "error": err})
    df = pd.DataFrame(rows)
    out = stage_dir / "failed_ids.csv"
    failed = df[df["status"].isin(["error", "missing"])]
    failed.to_csv(out, index=False)
    df.to_csv(stage_dir / "batch_line_status.csv", index=False)
    return out


def filter_vertex_requests_by_ids(
    requests: list[tuple],
    line_ids: set[str],
) -> list[tuple]:
    wanted = {str(x) for x in line_ids}
    return [item for item in requests if _unpack_request(item)[2] in wanted]


def list_all_stage_prediction_files(work_dir: Path, stage: str) -> list[Path]:
    paths = stage_paths(work_dir, stage)
    files = sorted(p for p in paths["predictions"].glob("*") if p.is_file())
    for extra in sorted(paths["dir"].glob("predictions_*")):
        if extra.is_dir() and extra.resolve() != paths["predictions"].resolve():
            files.extend(sorted(p for p in extra.glob("*") if p.is_file()))
    if files:
        return files
    return list_stage_prediction_files(work_dir, stage)


def submit_vertex_batch(
    *,
    model: str,
    src_uri: str,
    dest_uri: str,
    display_name: str,
    stage: str = "",
):
    # google-genai CreateBatchJobConfig has no labels (and rejects extras).
    # BatchPredictionJob.create / REST create with labels= is what Billing reads.
    labels = vertex_cost_labels(stage=stage, model=model)
    job = create_vertex_batch_prediction_job(
        model=model,
        src_uri=src_uri,
        dest_uri=dest_uri,
        display_name=display_name,
        labels=labels,
    )
    print(f"[batch labels] create {labels} on {getattr(job, 'name', '')}", flush=True)
    return job


def poll_vertex_batch(job_name: str, *, interval_s: float = 30.0, timeout_s: float = 86400.0):
    from batch_live import extract_vertex_line_counts, publish_batch_poll

    client = make_gemini_client()
    deadline = time.time() + timeout_s
    job = client.batches.get(name=job_name)
    while time.time() < deadline:
        state = job_state_token(job)
        counts = extract_vertex_line_counts(job)
        print(
            f"Vertex batch {job_name.split('/')[-1]} state={state or job.state}"
            f" ok={counts.get('succeeded', 0)} fail={counts.get('failed', 0)}"
            f" pending={counts.get('incomplete', 0)} of {counts.get('total', 0)}",
            flush=True,
        )
        publish_batch_poll(
            step=os.getenv("WAVE_CURRENT_STEP") or "vertex",
            state=str(state or job.state),
            counts=counts,
        )
        if job_is_done(job):
            return job
        time.sleep(interval_s)
        job = client.batches.get(name=job_name)
    raise TimeoutError(f"Batch job {job_name} still {job.state} after {timeout_s}s")


def append_timing(log_path: Path, row: StageTiming) -> None:
    log_path = Path(log_path)
    log_path.parent.mkdir(parents=True, exist_ok=True)
    import pandas as pd

    record = asdict(row)
    if log_path.is_file():
        df = pd.read_csv(log_path)
        df = pd.concat([df, pd.DataFrame([record])], ignore_index=True)
    else:
        df = pd.DataFrame([record])
    df.to_csv(log_path, index=False)


def guess_image_mime(path: str) -> str:
    lower = (path or "").lower()
    if lower.endswith(".png"):
        return "image/png"
    if lower.endswith(".webp"):
        return "image/webp"
    if lower.endswith(".gif"):
        return "image/gif"
    return "image/jpeg"


def upload_local_images(
    df,
    *,
    local_col: str,
    gcs_col: str,
    gcs_folder: str,
    index_as_name: bool = True,
    workers: int | None = None,
    only_line_ids: Iterable[str] | None = None,
    line_id_to_idx: dict[str, Any] | None = None,
) -> dict[str, str]:
    """Upload local image paths in df[local_col] → GCS; write URIs to gcs_col.

    When ``only_line_ids`` is set, only those batch line ids are considered (use with
    ``line_id_to_idx`` from the wave frame to avoid scanning the full dataframe each flush).

    Returns map of local absolute path → gs URI.
    """
    import pandas as pd

    mapping: dict[str, str] = {}
    if gcs_col not in df.columns:
        df[gcs_col] = ""
    df[gcs_col] = df[gcs_col].fillna("").astype("object")
    from gds_schema import batch_line_id

    jobs: list[tuple[Any, Path, str, str, str]] = []
    skipped_existing = 0
    shared = _use_storage_client()

    def _iter_rows():
        if only_line_ids is None:
            yield from df.iterrows()
            return
        id_set = set(only_line_ids)
        if line_id_to_idx is not None:
            for lid in id_set:
                idx = line_id_to_idx.get(lid)
                if idx is None or idx not in df.index:
                    continue
                yield idx, df.loc[idx]
            return
        for idx, row in df.iterrows():
            if batch_line_id(row, idx) in id_set:
                yield idx, row

    for idx, row in _iter_rows():
        already = str(row.get(gcs_col) or "").strip()
        if already.startswith("gs://"):
            mapping[already] = already
            skipped_existing += 1
            continue
        raw = row.get(local_col)
        if raw is None or (isinstance(raw, float) and pd.isna(raw)):
            continue
        path = Path(str(raw).strip())
        if not path.is_file():
            continue
        stem = batch_line_id(row, idx)
        name = f"{stem}{path.suffix.lower() or '.png'}" if index_as_name else path.name
        uri = gs_uri(gcs_prefix(), gcs_folder, name)
        # Do not probe blob.exists() here — 10k sequential HEADs block for minutes before
        # any upload log line. _retry_upload() skips upload when the object already exists.
        jobs.append((idx, path, uri, str(path), str(path.resolve())))
    if skipped_existing:
        scope = f" ({len(set(only_line_ids))} id(s))" if only_line_ids is not None else ""
        print(f"[gcs] skip {skipped_existing} {gcs_folder} already gs://{scope}", flush=True)

    n_workers = workers if workers is not None else gcs_upload_workers()
    n_workers = max(1, min(n_workers, max(len(jobs), 1)))
    if jobs:
        print(f"[gcs] upload {len(jobs)} files → gs://…/{gcs_folder}/ workers={n_workers}", flush=True)

    def _one(job: tuple[Any, Path, str, str, str]) -> tuple[Any, str, str, str]:
        idx, path, uri, raw_s, resolved = job
        _retry_upload(path, uri, client=shared)
        return idx, uri, raw_s, resolved

    done = 0
    with ThreadPoolExecutor(max_workers=n_workers) as pool:
        futs = [pool.submit(_one, job) for job in jobs]
        for fut in as_completed(futs):
            idx, uri, raw_s, resolved = fut.result()
            mapping[resolved] = uri
            mapping[raw_s] = uri
            df.at[idx, gcs_col] = uri
            done += 1
            if done == len(jobs) or done % 25 == 0:
                print(f"[gcs] uploaded {done}/{len(jobs)}", flush=True)
                try:
                    from wave_io import write_heartbeat, write_step_progress

                    step_name = "images" if "question" in gcs_folder else "materialize"
                    write_step_progress(step=step_name, phase="gcs_upload", done=done, total=len(jobs))
                    write_heartbeat(step=step_name, phase="gcs_upload", extra=f"{done}/{len(jobs)}")
                except Exception:
                    pass
    return mapping


def upload_pcm_diagram_paths(
    df, *, path_col: str, gcs_folder: str, workers: int | None = None, skip_existing: bool = True
) -> dict[str, str]:
    from solution_png_export import load_pcm_diagram_png_paths
    from gds_schema import batch_line_id

    mapping: dict[str, str] = {}
    jobs: list[tuple[str, Path, str]] = []
    skipped_existing = 0
    for idx, row in df.iterrows():
        paths = load_pcm_diagram_png_paths(row.get(path_col))
        stem = batch_line_id(row, idx)
        for diagram_i, raw in enumerate(paths, start=1):
            text = str(raw).strip()
            if text.startswith("gs://"):
                mapping[text] = text
                skipped_existing += 1
                continue
            path = Path(text)
            if not path.is_file():
                continue
            uri = gs_uri(gcs_prefix(), gcs_folder, f"{stem}_diagram_{diagram_i}.png")
            jobs.append((text, path, uri))
    if skipped_existing:
        print(f"[gcs] skip {skipped_existing} PCM paths already gs://", flush=True)

    n_workers = workers if workers is not None else gcs_upload_workers()
    n_workers = max(1, min(n_workers, max(len(jobs), 1)))
    if jobs:
        print(f"[gcs] upload {len(jobs)} PCM diagrams → gs://…/{gcs_folder}/ workers={n_workers}", flush=True)
    shared = _use_storage_client()

    def _one(job: tuple[str, Path, str]) -> tuple[str, str, str]:
        raw, path, uri = job
        _retry_upload(path, uri, client=shared, skip_existing=skip_existing)
        return raw, str(path), uri

    with ThreadPoolExecutor(max_workers=n_workers) as pool:
        futs = [pool.submit(_one, job) for job in jobs]
        for fut in as_completed(futs):
            raw, path_s, uri = fut.result()
            mapping[str(Path(path_s).resolve())] = uri
            mapping[path_s] = uri
            mapping[raw] = uri
    return mapping


def upload_pcm_named_paths(
    stem: str,
    paths: list[str],
    *,
    gcs_folder: str,
    skip_existing: bool = True,
) -> dict[str, str]:
    """Upload one row's local PCM PNGs. Used to flush disk during materialize."""
    mapping: dict[str, str] = {}
    shared = _use_storage_client()
    for diagram_i, raw in enumerate(paths, start=1):
        text = str(raw).strip()
        if not text:
            continue
        if text.startswith("gs://"):
            mapping[text] = text
            continue
        path = Path(text)
        if not path.is_file():
            continue
        uri = gs_uri(gcs_prefix(), gcs_folder, f"{stem}_diagram_{diagram_i}.png")
        _retry_upload(path, uri, client=shared, skip_existing=skip_existing)
        mapping[text] = uri
        mapping[str(path.resolve())] = uri
    return mapping


def apply_pcm_gcs_uris(df, mapping: dict[str, str], path_col: str) -> int:
    """Replace local PCM path lists with gs:// URIs from mapping (cleanup-safe)."""
    import json

    from solution_png_export import load_pcm_diagram_png_paths

    n = 0
    for idx, row in df.iterrows():
        paths = load_pcm_diagram_png_paths(row.get(path_col))
        uris: list[str] = []
        for raw in paths:
            text = str(raw).strip()
            if text.startswith("gs://"):
                uris.append(text)
                continue
            uri = mapping.get(text) or ""
            if not uri:
                try:
                    uri = mapping.get(str(Path(text).resolve()), "")
                except Exception:
                    uri = ""
            if uri:
                uris.append(str(uri))
            else:
                uris.append(text)
        if uris:
            df.at[idx, path_col] = json.dumps(uris)
            n += 1
    return n


def stage_paths(work_dir: Path, stage: str) -> dict[str, Path]:
    """Per-step folder under batch_jobs/: input.jsonl, keys.json, predictions/, output.parquet."""
    root = Path(work_dir) / stage
    pred = root / "predictions"
    root.mkdir(parents=True, exist_ok=True)
    pred.mkdir(parents=True, exist_ok=True)
    return {
        "dir": root,
        "input": root / "input.jsonl",
        "keys": root / "keys.json",
        "predictions": pred,
        "output": root / "output.parquet",
        "failed_ids": root / "failed_ids.csv",
        "batch_line_status": root / "batch_line_status.csv",
    }


def list_stage_prediction_files(work_dir: Path, stage: str) -> list[Path]:
    """New layout first; fall back to the old flat `{stage}_predictions/` folder."""
    paths = stage_paths(work_dir, stage)
    files = sorted(p for p in paths["predictions"].glob("*") if p.is_file())
    if files:
        return files
    legacy = Path(work_dir) / f"{stage}_predictions"
    return sorted(p for p in legacy.glob("*") if p.is_file()) if legacy.is_dir() else []


def run_vertex_stage(
    *,
    stage: str,
    model: str,
    requests: list[tuple[int, dict]],
    work_dir: Path,
    timing_log: Path,
    dry_run: bool = False,
    poll: bool = True,
    poll_interval_s: float = 30.0,
    auto_retry: bool = True,
    max_auto_retries: int = 1,
) -> dict[str, str]:
    """Write JSONL, upload, submit Vertex Batch, poll, download predictions, return id→text."""
    paths = stage_paths(work_dir, stage)
    jsonl_path = paths["input"]
    keys_path = paths["keys"]
    unpacked = [_unpack_request(item) for item in requests]
    keys_path.write_text(
        json.dumps([{"idx": idx, "batch_line_id": line_id} for idx, _, line_id in unpacked]),
        encoding="utf-8",
    )

    t0 = time.time()
    timing = StageTiming(stage=stage, n_rows=len(requests), t_submit=utc_now(), status="jsonl_written")
    max_lines, pack_bytes, hard_bytes = vertex_pack_limits()
    serialized = [serialize_vertex_request(item) for item in requests]
    packed_shards, oversized = pack_serialized_records(
        serialized, max_lines=max_lines, pack_bytes=pack_bytes, hard_bytes=hard_bytes
    )
    oversized_ids = {line_id for _, _, line_id in oversized}
    if oversized:
        write_payload_too_large_file(
            paths["predictions"] / "payload_too_large.jsonl",
            oversized,
            hard_bytes=hard_bytes,
            id_key="id",
        )
    print(
        f"[batch shard] {stage}: {len(requests)} requests → {len(packed_shards)} shard(s) "
        f"(≤{max_lines} lines, ≤{pack_bytes / 1024**2:.0f} MB); "
        f"{len(oversized)} payload_too_large skipped",
        flush=True,
    )

    shard_jsonls: list[tuple[Path, str, Path, str]] = []
    for shard_i, shard_recs in enumerate(packed_shards):
        if len(packed_shards) == 1:
            shard_jsonl = jsonl_path
            gcs_in, gcs_pred = "input.jsonl", "predictions"
            pred_dir = paths["predictions"]
        else:
            shard_jsonl = paths["dir"] / f"input_shard_{shard_i:03d}.jsonl"
            gcs_in = f"input_shard_{shard_i:03d}.jsonl"
            gcs_pred = f"predictions_shard_{shard_i:03d}"
            pred_dir = paths["dir"] / f"predictions_shard_{shard_i:03d}"
            pred_dir.mkdir(parents=True, exist_ok=True)
        write_jsonl_bytes(shard_jsonl, (raw for _, raw, _ in shard_recs))
        audit_batch_jsonl(
            shard_jsonl,
            stage=f"{stage}" if len(packed_shards) == 1 else f"{stage}_shard_{shard_i:03d}",
            backend="vertex",
        )
        shard_jsonls.append((shard_jsonl, gcs_in, pred_dir, gcs_pred))

    if dry_run or not requests:
        timing.status = "dry_run" if requests else "empty"
        timing.elapsed_s = round(time.time() - t0, 2)
        append_timing(timing_log, timing)
        return {}

    expected_ids = [line_id for _, _, line_id in unpacked]
    all_detailed: dict[str, tuple[str, str, str]] = {}
    job_names: list[str] = []

    def _submit_jsonl(local_jsonl: Path, gcs_name: str, local_pred_dir: Path, gcs_pred_folder: str) -> list[Path]:
        src_uri = gs_uri(gcs_prefix(), stage, gcs_name)
        dest_uri = gs_uri(gcs_prefix(), stage, gcs_pred_folder)
        upload_file_to_gcs(local_jsonl, src_uri)
        job = submit_vertex_batch(
            model=model,
            src_uri=src_uri,
            dest_uri=dest_uri,
            display_name=f"{gcs_prefix()}-{stage}-{gcs_pred_folder}",
            stage=stage,
        )
        job_name = getattr(job, "name", "") or str(job)
        job_names.append(job_name)
        timing.job_name = ";".join(job_names)
        if not poll:
            try:
                from batch_live import extract_vertex_line_counts, publish_batch_poll

                snap = make_gemini_client().batches.get(name=job_name)
                publish_batch_poll(
                    step=stage,
                    state=str(job_state_token(snap) or getattr(snap, "state", "") or "submitted"),
                    counts=extract_vertex_line_counts(snap),
                )
            except Exception:
                pass
            return []
        job = poll_vertex_batch(job_name, interval_s=poll_interval_s)
        state = job_state_token(job)
        timing.status = state or str(getattr(job.state, "name", job.state) or "")
        if state in {"JOB_STATE_FAILED", "FAILED", "CANCELLED", "CANCELED", "EXPIRED"}:
            print(f"[batch] {stage} job ended {state} — no predictions downloaded", flush=True)
            return []
        files = download_gcs_prefix(dest_uri, local_pred_dir)
        sanitize_vertex_prediction_files(files)
        return files

    pred_files: list[Path] = []
    ptl = paths["predictions"] / "payload_too_large.jsonl"
    if ptl.is_file():
        pred_files.append(ptl)
    for shard_jsonl, gcs_in, pred_dir, gcs_pred in shard_jsonls:
        shard_files = _submit_jsonl(shard_jsonl, gcs_in, pred_dir, gcs_pred)
        if shard_files:
            pred_files.extend(shard_files)
            all_detailed.update(parse_batch_predictions_detailed(shard_files))

    if poll and auto_retry and max_auto_retries > 0:
        for attempt in range(1, max_auto_retries + 1):
            audit = audit_batch_predictions(stage, expected_ids, pred_files)
            if not audit.failed_ids:
                break
            retry_ids = {i for i in audit.failed_ids if i not in oversized_ids}
            retry_reqs = filter_vertex_requests_by_ids(requests, retry_ids)
            if not retry_reqs:
                break
            retry_serial = [serialize_vertex_request(item) for item in retry_reqs]
            retry_shards, retry_over = pack_serialized_records(
                retry_serial, max_lines=max_lines, pack_bytes=pack_bytes, hard_bytes=hard_bytes
            )
            if retry_over:
                write_payload_too_large_file(
                    paths["predictions"] / f"payload_too_large_retry_{attempt}.jsonl",
                    retry_over,
                    hard_bytes=hard_bytes,
                    id_key="id",
                )
                oversized_ids.update(line_id for _, _, line_id in retry_over)
            print(
                f"[batch retry] {stage}: attempt {attempt} for {len(retry_reqs)} failed/missing ids "
                f"→ {len(retry_shards)} shard(s)",
                flush=True,
            )
            for shard_i, shard_recs in enumerate(retry_shards):
                if len(retry_shards) == 1:
                    retry_jsonl = paths["dir"] / f"input_retry_{attempt}.jsonl"
                    gcs_in = f"input_retry_{attempt}.jsonl"
                    gcs_pred = f"predictions_retry_{attempt}"
                    retry_pred_dir = paths["dir"] / gcs_pred
                else:
                    retry_jsonl = paths["dir"] / f"input_retry_{attempt}_shard_{shard_i:03d}.jsonl"
                    gcs_in = retry_jsonl.name
                    gcs_pred = f"predictions_retry_{attempt}_shard_{shard_i:03d}"
                    retry_pred_dir = paths["dir"] / gcs_pred
                retry_pred_dir.mkdir(parents=True, exist_ok=True)
                write_jsonl_bytes(retry_jsonl, (raw for _, raw, _ in shard_recs))
                audit_batch_jsonl(
                    retry_jsonl,
                    stage=f"{stage}_retry_{attempt}"
                    if len(retry_shards) == 1
                    else f"{stage}_retry_{attempt}_shard_{shard_i:03d}",
                    backend="vertex",
                )
                retry_files = _submit_jsonl(retry_jsonl, gcs_in, retry_pred_dir, gcs_pred)
                if retry_files:
                    pred_files.extend(retry_files)
                    all_detailed.update(parse_batch_predictions_detailed(retry_files))

    if poll:
        timing.t_job_succeeded = utc_now()
        if not pred_files:
            pred_files = list_all_stage_prediction_files(work_dir, stage)
        if pred_files:
            all_detailed = parse_batch_predictions_detailed(pred_files)
        audit = audit_batch_predictions(stage, expected_ids, pred_files)
        write_batch_failure_report(paths["dir"], audit)
        print(
            f"[batch audit] {stage}: expected={len(expected_ids)} ok={len(audit.ok_ids)} "
            f"error={len(audit.error_ids)} missing={len(audit.missing_ids)}",
            flush=True,
        )
        if audit.failed_ids:
            print(f"  failed_ids: {paths['failed_ids']}", flush=True)

    by_id = {
        key: text
        for key, (text, status, _) in all_detailed.items()
        if status == "ok" and not is_batch_text_error(text)
    }
    # Fall back: map by keys order if ids missing
    if by_id and not any(str(k).startswith("row_") or len(str(k)) > 8 for k in by_id):
        keys = json.loads(keys_path.read_text())
        ordered = list(by_id.values())
        if keys and isinstance(keys[0], dict):
            by_id = {
                str(item.get("batch_line_id") or f"row_{int(item['idx']):04d}"): ordered[i]
                for i, item in enumerate(keys)
                if i < len(ordered)
            }
        else:
            by_id = {f"row_{int(idx):04d}": ordered[i] for i, idx in enumerate(keys) if i < len(ordered)}
    timing.t_merged = utc_now()
    timing.elapsed_s = round(time.time() - t0, 2)
    try:
        from usage_log import apply_totals_to_timing, format_usage_line, record_usage, sum_vertex_prediction_usage

        totals = sum_vertex_prediction_usage(pred_files) if pred_files else sum_vertex_prediction_usage(
            list_all_stage_prediction_files(work_dir, stage)
        )
        apply_totals_to_timing(timing, totals)
        print(format_usage_line(stage, totals, elapsed_s=timing.elapsed_s, n_rows=len(requests)), flush=True)
        wdir_raw = (os.getenv("WAVE_USAGE_DIR") or "").strip()
        wdir = Path(wdir_raw) if wdir_raw else None
        if wdir:
            record_usage(
                wdir,
                wave_id=os.getenv("WAVE_ID") or "",
                run_id=os.getenv("WAVE_RUN_ID") or "",
                stage=stage,
                vendor="vertex",
                n_rows=len(requests),
                n_ok=len(by_id),
                elapsed_s=timing.elapsed_s,
                totals=totals,
                extra=timing.job_name,
            )
    except Exception as exc:
        print(f"[usage] {stage}: could not parse tokens ({exc})", flush=True)
    append_timing(timing_log, timing)
    return by_id

