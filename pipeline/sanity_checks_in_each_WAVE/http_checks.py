"""Optional HTTP HEAD sampling on LMM URLs."""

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

import random
from typing import Any

import pandas as pd
import requests

from gds_schema import normalize_field
from sanity_checks_in_each_WAVE.findings import SanityFinding
from wave_delivery_export import lmm_urls_in_solution_text


def check_http_head_sample(
    eng: pd.DataFrame,
    *,
    sample_size: int = 5,
    timeout_s: float = 15.0,
) -> list[SanityFinding]:
    if sample_size <= 0 or eng.empty:
        return []

    urls: list[str] = []
    for _, row in eng.iterrows():
        urls.extend(lmm_urls_in_solution_text(normalize_field(row.get("llm_solution_text_with_images"))))
    urls = list(dict.fromkeys(urls))
    if not urls:
        return []

    pick = random.sample(urls, min(sample_size, len(urls)))
    failed: list[dict[str, Any]] = []
    for url in pick:
        try:
            resp = requests.head(url, timeout=timeout_s, allow_redirects=True)
            if resp.status_code >= 400:
                failed.append({"url": url[:100], "status": resp.status_code})
            ctype = (resp.headers.get("Content-Type") or "").lower()
            if resp.status_code < 400 and ctype and not ctype.startswith("image/"):
                failed.append({"url": url[:100], "content_type": ctype})
        except Exception as exc:  # noqa: BLE001
            failed.append({"url": url[:100], "error": str(exc)[:80]})

    if not failed:
        return [
            SanityFinding(
                "http_head_sample_ok",
                "info",
                f"HTTP HEAD ok on {len(pick)} sample LMM URL(s)",
                count=len(pick),
            )
        ]
    return [
        SanityFinding(
            "http_head_sample_failed",
            "warn",
            f"HTTP HEAD failed on {len(failed)}/{len(pick)} sampled LMM URLs",
            count=len(failed),
            sample=failed,
        )
    ]
