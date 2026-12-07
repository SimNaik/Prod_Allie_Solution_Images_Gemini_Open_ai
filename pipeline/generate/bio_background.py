"""Send held Bio OpenAI shards while PCM runs in the same wave process.

Only talks to OpenAI and the bio_image sidecars. Never reads or writes working.parquet;
Bio collect (the main thread, at the end of `run`) merges PNGs into the parquet.

Same limits as the foreground submit: org submit file lock, ~1M enqueued-token cap,
one wave's Bio at a time (OPENAI_WAIT_OTHER_WAVE), max in-flight batches per wave.

Also re-holds Failed+0/0 enqueued-token-limit shards so they retry during PCM instead of
waiting for post-LMM bio_catchup.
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
import threading
import time
from pathlib import Path
from typing import Any, Callable

from jsonl_pack import note_openai_vendor_fail
from openai_image_batch import (
    batch_is_empty_enqueue_token_limit_fail,
    count_local_inflight_openai_jobs,
    enqueue_block_reason,
    estimate_jsonl_file_enqueue_tokens,
    inflight_enqueue_tokens_from_openai,
    load_openai_jobs_list,
    load_unsubmitted_shards,
    openai_org_enqueue_token_cap,
    openai_org_submit_lock,
    openai_wait_other_wave_inflight,
    refresh_openai_job_sidecars,
    requeue_empty_enqueue_token_limit_shards,
    save_unsubmitted_shards,
    submit_image_batch,
    write_openai_job_sidecar,
)

MAX_CREATE_ERRORS = 3
# Create-then-Failed 0/0 often lands within 1s; brief settle before dropping the held shard.
POST_CREATE_SETTLE_S = 2.0


def bio_background_enabled() -> bool:
    raw = (os.getenv("OPENAI_BIO_BACKGROUND") or "1").strip().lower()
    return raw in {"1", "true", "yes", "on"}


def wave_live_batch_count(stage_dir: Path | str, live_batch_ids: set[str]) -> int:
    ids = {str(j.get("batch_id") or "") for j in load_openai_jobs_list(Path(stage_dir))}
    return len({i for i in ids if i and i in live_batch_ids})


class BioBackgroundSender:
    def __init__(
        self,
        *,
        stage_dir: Path | str,
        wave_id: str,
        client: Any,
        interval_s: float = 30.0,
        max_inflight: int = 6,
        wait_other: bool | None = None,
        log: Callable[[str], None] | None = None,
    ) -> None:
        self.stage_dir = Path(stage_dir)
        self.wave_id = wave_id
        self.waves_root = self.stage_dir.parent.parent.parent
        self.client = client
        self.interval_s = max(5.0, float(interval_s))
        self.max_inflight = max(1, int(max_inflight))
        self.wait_other = openai_wait_other_wave_inflight() if wait_other is None else bool(wait_other)
        self._log = log or (lambda msg: print(msg, flush=True))
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self._last_hold = ""
        self.created: list[str] = []
        self.create_errors = 0

    def log(self, msg: str) -> None:
        self._log(f"[bio background {self.wave_id}] {msg}")

    def start(self) -> None:
        if self._thread is not None:
            return
        self._thread = threading.Thread(target=self._loop, name=f"bio-bg-{self.wave_id}", daemon=True)
        self._thread.start()
        self.log(f"started. Retrying held Bio shards every {int(self.interval_s)}s while PCM runs.")

    def stop(self, timeout: float = 120.0) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=timeout)
            if self._thread.is_alive():
                # Collect must see this batch's sidecar, or it re-packs (and re-pays) its rows.
                self.log("still finishing one OpenAI create after stop; waiting for it before Bio collect")
                self._thread.join()
        self._thread = None

    def is_alive(self) -> bool:
        return self._thread is not None and self._thread.is_alive()

    def _loop(self) -> None:
        while not self._stop.is_set():
            try:
                finished = self.tick()
            except Exception as exc:
                self.log(f"error: {str(exc)[:300]}")
                finished = False
            if finished:
                self.log("nothing left to send and no Bio batch running. Stopping.")
                return
            self._stop.wait(self.interval_s)
        # Final pass after stop: re-hold any late Failed 0/0 before Bio collect.
        try:
            self.tick()
        except Exception as exc:
            self.log(f"final requeue pass: {str(exc)[:300]}")

    def _note_hold(self, hold: str) -> None:
        if hold != self._last_hold:
            self.log(f"waiting: {hold}")
            self._last_hold = hold

    def tick(self) -> bool:
        """One pass. True = idle and stop requested (or permanently done after stop).

        Stays alive through PCM even when the held list is empty so Failed 0/0
        create-then-fail batches can be put back on the send list when org room frees.
        """
        refresh_openai_job_sidecars(self.client, self.stage_dir)
        n_requeued = requeue_empty_enqueue_token_limit_shards(self.stage_dir, client=self.client)
        if n_requeued:
            self.log(
                f"re-queued {n_requeued} shard(s) Failed 0/0 (enqueued token limit) for retry during PCM"
            )
        pending = load_unsubmitted_shards(self.stage_dir)
        inflight, _ = refresh_openai_job_sidecars(self.client, self.stage_dir)
        if not pending:
            # Keep polling until wave_runner stop() at catchup — late Failures still appear.
            return self._stop.is_set() and not inflight
        while pending and not self._stop.is_set():
            endpoint, raw_path = pending[0]
            path = Path(raw_path)
            if not path.is_file():
                self.log(f"shard file missing, dropping from send list: {path.name}")
                pending.pop(0)
                save_unsubmitted_shards(self.stage_dir, pending)
                continue
            shard_tok = estimate_jsonl_file_enqueue_tokens(path)
            with openai_org_submit_lock():
                if self._stop.is_set():
                    return False
                queued, n_jobs, list_err, live_ids = inflight_enqueue_tokens_from_openai(self.client)
                live = set(live_ids)
                other = 0
                if self.wait_other and not list_err:
                    other = count_local_inflight_openai_jobs(
                        self.waves_root, exclude_wave=self.wave_id, live_batch_ids=live
                    )
                hold = enqueue_block_reason(
                    queued=queued,
                    shard_tok=shard_tok,
                    cap=openai_org_enqueue_token_cap(),
                    n_jobs=n_jobs,
                    other_wave_jobs=other,
                    wait_other=self.wait_other,
                    list_error=list_err,
                    shard_name=path.name,
                )
                if not hold:
                    mine = wave_live_batch_count(self.stage_dir, live)
                    if mine >= self.max_inflight:
                        hold = f"wave_inflight_cap: {mine} Bio batch(es) of this wave running (max {self.max_inflight})."
                if hold:
                    self._note_hold(hold)
                    return False
                try:
                    batch = submit_image_batch(self.client, path, endpoint=endpoint or None, step="bio-image")
                except Exception as exc:
                    msg = str(exc)
                    if "token_limit" in msg.lower() or "enqueued token" in msg.lower():
                        self._note_hold(note_openai_vendor_fail("", msg))
                        return False
                    self.create_errors += 1
                    self.log(f"create failed for {path.name} ({self.create_errors}/{MAX_CREATE_ERRORS}): {msg[:300]}")
                    if self.create_errors >= MAX_CREATE_ERRORS:
                        self.log("giving up in background. Bio collect at the end of the run retries these.")
                        self._stop.set()
                    return False
                write_openai_job_sidecar(batch, jsonl_path=path, stage_dir=self.stage_dir, step="bio-image")
                bid = str(getattr(batch, "id", "") or "")
                # Settle: OpenAI often accepts create then Failed 0/0 within ~1s at the 1M cap.
                settle = max(0.0, float(os.getenv("OPENAI_BIO_POST_CREATE_SETTLE_S") or POST_CREATE_SETTLE_S))
                if settle and bid:
                    time.sleep(settle)
                    try:
                        batch = self.client.batches.retrieve(bid)
                        write_openai_job_sidecar(
                            batch, jsonl_path=path, stage_dir=self.stage_dir, step="bio-image"
                        )
                    except Exception:
                        pass
                    if batch_is_empty_enqueue_token_limit_fail(batch):
                        self._note_hold(
                            f"token_limit_held: {path.name} create→Failed 0/0; keeping on held list"
                        )
                        return False
                pending.pop(0)
                save_unsubmitted_shards(self.stage_dir, pending)
            self.created.append(bid)
            self._last_hold = ""
            self.log(f"submitted {path.name} → {bid} ({len(pending)} shard(s) left to send)")
        return False
