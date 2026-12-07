"""Unified diagram-required classifier (Gemini or OpenAI).

Switch models in the notebook by setting MODEL only, e.g.:
  MODEL = "gemini-2.5-flash"
  MODEL = "gpt-4o-mini"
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
import re
import time

from pipeline_metrics import gemini_usage, openai_chat_usage
import urllib.request
from functools import lru_cache

DIAGRAM_JSON_SCHEMA = {
    "type": "object",
    "properties": {
        "subject": {
            "type": "string",
            "enum": ["Physics", "Chemistry", "Mathematics", "Biology"],
        },
        "diagram_required": {"type": "string", "enum": ["Yes", "No"]},
        "justification": {"type": "string"},
    },
    "required": ["subject", "diagram_required", "justification"],
    "additionalProperties": False,
}

MAX_RETRIES = 4
RETRY_BACKOFF_S = 2


def resolve_provider(model: str, provider: str = "auto") -> str:
    if provider and provider.lower() != "auto":
        return provider.lower()
    name = model.lower()
    if name.startswith(("gpt-", "o1", "o3", "o4", "chatgpt-")):
        return "openai"
    return "gemini"


def parse_diagram_payload(payload):
    if isinstance(payload, list):
        if not payload:
            return "ERROR", "Empty JSON list in model response", ""
        payload = payload[0]
    if not isinstance(payload, dict):
        return "ERROR", f"Unexpected JSON type: {type(payload).__name__}", ""
    return (
        str(payload.get("diagram_required", "")).strip(),
        str(payload.get("justification", "")).strip(),
        str(payload.get("subject", "")).strip(),
    )


_INVALID_JSON_ESCAPE_RE = re.compile(r'\\(?!["\\/bfnrtu]|u[0-9a-fA-F]{4})')


def _repair_json_invalid_escapes(text: str) -> str:
    """Double backslashes that are not valid JSON escapes (e.g. LaTeX \\lambda)."""
    return _INVALID_JSON_ESCAPE_RE.sub(r"\\\\", text)


def _extract_diagram_fields_loose(text: str) -> dict | None:
    """Last-resort extraction when JSON is still malformed after repair."""
    diagram_match = re.search(
        r'"diagram_required"\s*:\s*"(Yes|No)"',
        text,
        flags=re.IGNORECASE,
    )
    if not diagram_match:
        return None

    payload: dict[str, str] = {
        "diagram_required": diagram_match.group(1).capitalize(),
    }

    justification_match = re.search(
        r'"justification"\s*:\s*"(.*)"\s*(?:,\s*"(?:subject|diagram_required)"|\}\s*$)',
        text,
        flags=re.DOTALL | re.IGNORECASE,
    )
    if justification_match:
        payload["justification"] = justification_match.group(1)

    subject_match = re.search(
        r'"subject"\s*:\s*"(.*?)"',
        text,
        flags=re.IGNORECASE,
    )
    if subject_match:
        payload["subject"] = subject_match.group(1)

    return payload


def _load_diagram_json(text: str):
    try:
        return json.loads(text)
    except json.JSONDecodeError:
        repaired = _repair_json_invalid_escapes(text)
        if repaired != text:
            try:
                return json.loads(repaired)
            except json.JSONDecodeError:
                pass
        loose = _extract_diagram_fields_loose(text)
        if loose is not None:
            return loose
        raise


def parse_diagram_response(text: str):
    if not text:
        return "", "", ""
    cleaned = text.strip()
    if cleaned.startswith("```"):
        cleaned = re.sub(r"^```(?:json)?\s*", "", cleaned, flags=re.IGNORECASE)
        cleaned = re.sub(r"\s*```$", "", cleaned)
    try:
        return parse_diagram_payload(_load_diagram_json(cleaned))
    except json.JSONDecodeError:
        return "ERROR", cleaned[:1000], ""


def guess_mime_type(url: str, content_type: str | None) -> str:
    if content_type and content_type.startswith("image/"):
        return content_type.split(";")[0].strip()
    lower = url.lower()
    if lower.endswith(".png"):
        return "image/png"
    if lower.endswith(".webp"):
        return "image/webp"
    if lower.endswith(".gif"):
        return "image/gif"
    return "image/jpeg"


@lru_cache(maxsize=1024)
def fetch_image_bytes(image_url: str, timeout: int = 20):
    try:
        request = urllib.request.Request(image_url, headers={"User-Agent": "Mozilla/5.0"})
        with urllib.request.urlopen(request, timeout=timeout) as response:
            image_bytes = response.read()
            mime_type = guess_mime_type(image_url, response.headers.get("Content-Type"))
        return image_bytes, mime_type
    except Exception:
        return None, None


class DiagramClassifier:
    """Call Gemini or OpenAI with the same prompt + optional question image."""

    def __init__(
        self,
        model: str,
        system_prompt: str,
        *,
        provider: str = "auto",
        temperature: float = 0.2,
        thinking_level: str = "high",
        gemini_api_key: str | None = None,
        openai_api_key: str | None = None,
    ):
        self.model = model
        self.system_prompt = system_prompt
        self.temperature = temperature
        self.thinking_level = thinking_level
        self.provider = resolve_provider(model, provider)

        if self.provider == "gemini":
            from gemini_client import make_gemini_client

            self._gemini_client = make_gemini_client()
            self._openai_client = None
        elif self.provider == "openai":
            if not openai_api_key:
                raise ValueError("Set OPENAI_API_KEY for OpenAI models")
            from openai import OpenAI

            self._openai_client = OpenAI(api_key=openai_api_key)
            self._gemini_client = None
        else:
            raise ValueError(f"Unsupported provider: {self.provider}")

    def classify(self, user_prompt: str, image_url: str | None = None) -> str:
        text, _ = self.classify_with_metrics(user_prompt, image_url=image_url)
        return text

    def classify_with_metrics(
        self, user_prompt: str, image_url: str | None = None
    ) -> tuple[str, dict]:
        last_exc = None
        for attempt in range(MAX_RETRIES):
            try:
                if self.provider == "gemini":
                    return self._classify_gemini(user_prompt, image_url)
                return self._classify_openai(user_prompt, image_url)
            except Exception as exc:
                last_exc = exc
                msg = str(exc)
                retryable = any(
                    token in msg
                    for token in (
                        "503",
                        "UNAVAILABLE",
                        "429",
                        "RESOURCE_EXHAUSTED",
                        "rate_limit",
                        "Rate limit",
                        "overloaded",
                        # transient network / SSL errors
                        "_ssl",
                        "SSL",
                        "Connection",
                        "connection reset",
                        "RemoteDisconnected",
                        "ECONNRESET",
                        "timeout",
                        "Timeout",
                        "timed out",
                        "Network",
                    )
                )
                if attempt < MAX_RETRIES - 1 and retryable:
                    time.sleep(RETRY_BACKOFF_S * (attempt + 1))
                    continue
                raise last_exc
        raise RuntimeError("classify failed without exception")

    def _classify_gemini(self, user_prompt: str, image_url: str | None) -> tuple[str, dict]:
        from google.genai import types

        prompt_text = user_prompt
        parts: list = [types.Part.from_text(text=prompt_text)]
        if image_url:
            image_bytes, mime_type = fetch_image_bytes(image_url)
            if image_bytes:
                parts.append(types.Part.from_bytes(data=image_bytes, mime_type=mime_type))
            else:
                prompt_text = prompt_text.replace(
                    "[image attached below]",
                    "[image unavailable; use OCR/text]",
                )
                parts[0] = types.Part.from_text(text=prompt_text)

        config = types.GenerateContentConfig(
            temperature=self.temperature,
            response_mime_type="application/json",
            system_instruction=[types.Part.from_text(text=self.system_prompt)],
            thinking_config=types.ThinkingConfig(thinking_level=self.thinking_level),
        )
        t0 = time.time()
        response = self._gemini_client.models.generate_content(
            model=self.model,
            contents=[types.Content(role="user", parts=parts)],
            config=config,
        )
        usage = gemini_usage(response, time.time() - t0)
        return response.text or "", usage

    def _classify_openai(self, user_prompt: str, image_url: str | None) -> tuple[str, dict]:
        user_content: list[dict] = [{"type": "text", "text": user_prompt}]
        if image_url:
            image_bytes, mime_type = fetch_image_bytes(image_url)
            if image_bytes:
                encoded = base64.b64encode(image_bytes).decode("ascii")
                user_content.append(
                    {
                        "type": "image_url",
                        "image_url": {"url": f"data:{mime_type};base64,{encoded}"},
                    }
                )
            else:
                user_content[0]["text"] = user_prompt.replace(
                    "[image attached below]",
                    "[image unavailable; use OCR/text]",
                )

        t0 = time.time()
        response = self._openai_client.chat.completions.create(
            model=self.model,
            temperature=self.temperature,
            messages=[
                {"role": "system", "content": self.system_prompt},
                {"role": "user", "content": user_content},
            ],
            response_format={
                "type": "json_schema",
                "json_schema": {
                    "name": "diagram_required",
                    "schema": DIAGRAM_JSON_SCHEMA,
                    "strict": True,
                },
            },
        )
        usage = openai_chat_usage(response, time.time() - t0)
        return response.choices[0].message.content or "", usage
