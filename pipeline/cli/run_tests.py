#!/usr/bin/env python3
"""Run pure-function tests and save stdout/stderr under tests/results/."""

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

import sys
import unittest
from datetime import datetime, timezone
from io import StringIO
from pathlib import Path

ROOT = _repo_root.REPO_ROOT
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
RESULTS = ROOT / "tests" / "results"
LAST = ROOT / "tests" / "last_run.txt"


class _Tee:
    def __init__(self, *streams):
        self.streams = streams

    def write(self, data: str) -> int:
        for stream in self.streams:
            stream.write(data)
        return len(data)

    def flush(self) -> None:
        for stream in self.streams:
            stream.flush()


def main() -> int:
    RESULTS.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    dest = RESULTS / f"unittest_{stamp}.txt"
    buf = StringIO()
    err_buf = StringIO()
    old_err = sys.stderr
    tee_out = _Tee(sys.stdout, buf)
    tee_err = _Tee(old_err, err_buf)
    loader = unittest.TestLoader()
    suite = loader.loadTestsFromName("tests.test_pipeline_pure")
    sys.stderr = tee_err
    try:
        runner = unittest.TextTestRunner(stream=tee_out, verbosity=2)
        result = runner.run(suite)
    finally:
        sys.stderr = old_err
    body = buf.getvalue()
    stderr_txt = err_buf.getvalue()
    if stderr_txt.strip():
        body = body + "\n--- stderr ---\n" + stderr_txt
    header = (
        f"utc={datetime.now(timezone.utc).isoformat()}\n"
        f"ok={result.wasSuccessful()} tests={result.testsRun} "
        f"failures={len(result.failures)} errors={len(result.errors)}\n\n"
    )
    dest.write_text(header + body, encoding="utf-8")
    LAST.write_text(header + body, encoding="utf-8")
    print(f"saved {dest}", flush=True)
    print(f"saved {LAST}", flush=True)
    return 0 if result.wasSuccessful() else 1


if __name__ == "__main__":
    sys.exit(main())
