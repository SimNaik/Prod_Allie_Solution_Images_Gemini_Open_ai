"""ClickHouse client for SVG batch (reads bots/.env). Bypasses HTTP proxy for VPC endpoints."""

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
from pathlib import Path

import clickhouse_connect
from dotenv import load_dotenv

BATCH_ROOT = _repo_root.REPO_ROOT
BOTS_ROOT = BATCH_ROOT.parent.parent


def _strip_proxy_env() -> None:
    for key in list(os.environ):
        if "proxy" in key.lower():
            del os.environ[key]


def _ensure_no_proxy(host: str) -> None:
    extras = (
        host,
        ".clickhouse.cloud",
        ".vpce.aws.clickhouse.cloud",
    )
    current = os.environ.get("NO_PROXY", "") or os.environ.get("no_proxy", "")
    parts = [p.strip() for p in current.split(",") if p.strip()]
    for item in extras:
        if item and item not in parts:
            parts.append(item)
    joined = ",".join(parts)
    os.environ["NO_PROXY"] = joined
    os.environ["no_proxy"] = joined


def get_clickhouse_client():
    load_dotenv(BOTS_ROOT / ".env")
    load_dotenv(BATCH_ROOT / ".env")
    host = os.getenv("CLICKHOUSE_HOST")
    if not host:
        raise SystemExit("Set CLICKHOUSE_HOST in bots/.env")
    _strip_proxy_env()
    _ensure_no_proxy(host)
    return clickhouse_connect.get_client(
        host=host,
        port=int(os.getenv("CLICKHOUSE_PORT", 8443)),
        username=os.getenv("CLICKHOUSE_USER", "default"),
        password=os.getenv("CLICKHOUSE_PASSWORD", ""),
        database=os.getenv("CLICKHOUSE_DATABASE", "quantum_data"),
        secure=True,
        connect_timeout=60,
        send_receive_timeout=600,
    )
