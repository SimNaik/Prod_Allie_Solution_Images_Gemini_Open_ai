"""Gemini client for this prod runner: Vertex AI + ADC only. No Google AI Studio API keys.

Biology still uses OPENAI_API_KEY (openai_image_batch.py).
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

import os

from google import genai


def use_vertex_ai() -> bool:
    """Always Vertex in svg_pipeline_prod. Google AI Studio keys are not used."""
    return True


def vertex_project() -> str:
    project = os.getenv("VERTEX_AI_PROJECT") or os.getenv("GOOGLE_CLOUD_PROJECT") or ""
    return project.strip()


def vertex_region() -> str:
    return (
        os.getenv("VERTEX_AI_REGION")
        or os.getenv("GOOGLE_CLOUD_LOCATION")
        or "global"
    ).strip()


def gemini_backend_label() -> str:
    return f"vertex ({vertex_project()} @ {vertex_region()})"


def make_gemini_client(*, api_key: str | None = None) -> genai.Client:
    """Vertex client only. `api_key` is ignored if passed (legacy callers)."""
    os.environ["USE_VERTEX_AI"] = "1"
    project = vertex_project()
    if not project:
        raise ValueError(
            "Vertex only: set VERTEX_AI_PROJECT (or GOOGLE_CLOUD_PROJECT). "
            "GOOGLE_GEMINI_API / GEMINI_API_KEY are not used in svg_pipeline_prod."
        )
    return genai.Client(
        vertexai=True,
        project=project,
        location=vertex_region(),
    )
