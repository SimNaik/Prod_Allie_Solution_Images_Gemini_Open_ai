# Pipeline problems to improve (w001–w003, 23 Sep 2026)

Live notes from the Chinmay run. Org: `org-IC1UfuLUBOaC23lPdMahILXR`. Waves: w001 PRE_MEDICAL 7k, w002 JEE 7k, w003 PRE_NURTURE 6k.

**Do not `--force`.** One `wave_runner.py` per wave. Do not Ctrl-Z.

Related: `POST_RUN_BACKLOG.md` (later refactors). This file is **what actually broke**.

---

## P0 — must fix before next large Bio run

### 1. OpenAI 1M enqueue tokens is org-wide, not per wave

- **What:** All waves share one gpt-image-2 queue (1,000,000 enqueued tokens). Six in-flight jobs is **per process**, not per org.
- **Hit:** w003 submitted 6 shards; shard_000 failed `Enqueued token limit reached`. w001 later lost shard_013 the same way. Retry_1 then `token_limit_held`.
- **Improve:** One global submit lock / “wait until org inflight is empty or room is proven”. Never let three waves create at the same second.

### 2. Our queue math undercounts while jobs are `validating`

- **What:** We skip submit only if `request_counts.total × 2200` looks full.
- **Hit:** OpenAI’s own Batch create example has `request_counts.total: 0` during `validating`. We treat 0 as 1 line (~2200 tok). We think there is room, we create, OpenAI rejects.
- **Fact:** OpenAI does **not** always publish a real line count, and **never** publishes remaining enqueue tokens.
- **Improve:** If any gpt-image-2 job is `validating` / `in_progress` and `total` is 0 or missing, assume a **full shard** (~150k) or wait. Prefer “any other wave has inflight → do not create”.

### 3. Bio auto-retry immediately after token_limit

- **What:** Failed/missing ids go to `retry_1` in the same step.
- **Hit:** w003 71 missing (shard_000). Retry saw ~897k + 150k > 1M and held. Merge said `expected=811 saved=370 missing=71` (double-count noise from retry list).
- **Improve:** Skip retry_1 when fail reason is `token_limit`. Leave ids for a later `--from bio-image`.

### 4. `UnboundLocalError: load_pcm_diagram_png_paths` after GCS upload

- **What:** `cmd_materialize` had `from solution_png_export import load_pcm_diagram_png_paths` inside `if cleanup`. With `--no-cleanup-local` that import never ran, but Python still treated the name as local. Crash **after** `diagram GCS URIs` was printed. Parquet + `diagram_gcs_map.json` were already written.
- **Hit:** w001, w002, w003 — same stack. Old processes kept the bug until restart.
- **Status:** Inner import removed. New processes are safe.
- **Improve:** No inner imports of names used later in the function. After GCS, `_finish` must be exception-safe so a count bug cannot void a finished upload.
- **Resume:** `--from placement` (not materialize).

### 5. Materialize exit 3 used to stop the whole wave

- **What:** `STOP_RUN_ON_PARTIAL` included `materialize`. ~15 bad SVGs → exit 3 → no placement/judge.
- **Status:** `materialize` removed from that set (same idea as bio-image). `placement` still stops on partial.
- **Improve:** Distinguish “a few unrenderable SVGs” vs “almost no PNGs”.

---

## P1 — operator / board confusion

### 6. Streamlit said Bio “worker stopped / generation failed” during upload

- **What:** Heartbeat stale after 120s. w001 uploaded ~1373 question images to OpenAI Files with almost no heartbeat. Board showed red/failed while pid was alive. Latest failed job on w003 painted all Bio red.
- **Status:** Board now: pid-alive; UPLOAD vs GENERATION vs waiting on other waves’ 1M queue; fail only if **all** jobs failed and none inflight.
- **Improve:** Heartbeat every N File uploads (new processes already write `openai_upload`). Old long-running processes do not pick that up.

### 7. Hard to tell File upload vs Batch generation

- **What:** Terminal stayed quiet for a long upload. Streamlit looked idle.
- **Improve:** Print `UPLOAD i/N` and board phase on **all** Bio processes (not only after restart).

### 8. Resume `--from images` re-PUTs all GCS objects

- **What:** Download skip-if-ok (7000 skipped) then `upload_local_images` overwrote the same `gs://` keys. Not duplicates, but paid time/bandwidth.
- **Improve:** Skip GCS PUT if object exists (generation-match or size).

### 9. Materialize `skip_existing=False`

- **What:** `--from materialize` re-renders every PCM SVG (hours). We had to tell operators `--from placement` after a crash that already uploaded.
- **Improve:** Skip rasterize when local PNG or `gs://` already exists **unless** `--force`.

### 10. Vertex poll repeats the last 1 pending for a long time

- **What:** `ok=3919 pending=1` for many cycles, then SUCCEEDED. Looks hung. It is still polling.
- **Improve:** Board/terminal: “last N pending, still RUNNING — normal.”

### 11. Editing `wave_runner.py` while a wave is running

- **What:** Tracebacks pointed at the wrong lines (`n_skipped=len(bio)`, `salvage-judge`). Process kept **old bytecode**. Fix on disk did not save the live job.
- **Improve:** Never rely on a live runner picking up edits. Restart only at a safe `--from`.

### 12. Streamlit / board process vs runner

- Board is file-only. Reload the page after board edits. Do not kill runners to “fix” the board.

---

## P1 — data / render quality

### 13. Gemini SVGs that cannot become PNG

Same pattern on all three waves (dozens of rows, not thousands):

| Symptom | Typical cause |
| :--- | :--- |
| `could not convert string to float: '2\n70'` / `'5\n8'` / `'1\n30'` | Newline inside a width/viewBox number |
| PNG almost entirely blank white (Playwright + fitz) | Empty or off-canvas drawing |
| `syntax error in path data` (`A` or `L` param count) | Broken `d=` path |
| `SVG preflight failed: Failed to open stream` | Missing `href` / file / broken document |
| `cannot open broken document` | Corrupt SVG |

- **Improve:** Sanitize numbers (strip whitespace/newlines) before `float()`. Soft-fail already works. Optional: one Vertex repair pass only for `pcm_materialize_error` rows (not a full pcm-svg redo).

### 14. Question-image HTTP 403 from `#` in S3 keys

- **What:** Five Physics rows (w001 ~3901–3905). URL parser treated `#…` as a fragment; key was wrong → 403.
- **Status:** `encode_image_url` folds fragment back and quotes `#` as `%23`.
- **Improve:** Keep a unit test with a real `#` in the key.

### 15. Bio JSONL audit text still says “PNG bytes live on GCS”

- **What:** Lines are text + `file_id` or https. OpenAI never accepts `gs://` on edits. Easy to misread the audit line.
- **Improve:** Audit copy: “question PNG already on OpenAI Files / https.”

---

## P2 — smaller / cosmetic

### 16. Vertex Batch `labels` rejected

- `google-genai` ValidationError; jobs submit unlabeled. Billing harder to split by wave. Upgrade SDK or drop labels.

### 17. `fitz` deprecation warning

- `import fitz` → use `pymupdf`. Noise only.

### 18. Heartbeat / `run_status` left `running` after crash

- Materialize crash left `status=running` with no `t_end` (w002). Board can look live when the pid is dead.
- **Improve:** atexit / SIGTERM → `interrupted`. Board: pid dead + stale hb → idle, not “in progress.”

### 19. Classifier 1 fail then retry_1 success

- Normal (w002: 6999+1). Not a wave failure.

### 20. Bio Yes counts look “wrong” by stream

- w002 JEE: **1** Bio, 3920 PCM. w001: ~1373 Bio. w003: 441 Bio. Expected.

### 21. Merge `expected` inflated after retry list

- w003 `expected=811` for 441 bios because retry ids were concatenated. Confusing, not a second full wave.

### 22. Quality / cost

- Image quality is hardcoded **medium** (`OPENAI_IMAGE_QUALITY` ignored). Batch ~50% off sync. No invoice $ on the board.

### 23. Instance / SSH

- Prior: SSH/rsync timeout; do not treat as a pipeline fail.

---

## What we already changed (do not re-break)

- Pack ~150k est. tokens/shard, 6 jobs, pre-check 1M, harvest before submit.
- `STOP_RUN_ON_PARTIAL` does **not** include `bio-image` or `materialize`.
- `#` in S3 keys encoded.
- Board Bio: UPLOAD / wait-on-other-waves / GENERATION; pid-alive; fail only if every job failed.
- Inner import of `load_pcm_diagram_png_paths` removed.

---

## Safe resume cheat-sheet (this campaign)

| Wave | After crash at | Resume (no `--force`) |
| :--- | :--- | :--- |
| Any | materialize printed `diagram GCS URIs` then Python error | `--from placement --to judge` |
| Any | materialize exit 3 only (bad SVGs) | `--from placement --to judge` (new code continues by itself) |
| Any | Bio 1M / missing PNGs, rest of wave already past materialize | later `--from bio-image` only; skip-if-ok keeps `gs://` |
| Never | after classifier merge | `--from ingest` |

---

## Suggested fix order

1. Wait-if-validating / wait-if-other-wave-inflight (stop false creates).
2. No Bio retry_1 on `token_limit`.
3. Materialize skip-existing + skip GCS if object exists.
4. Sanitize SVG numeric attrs (`\n` in numbers).
5. `run_status` interrupted on crash; heartbeat during File upload on every process.
6. SDK labels + audit wording + fitz import.
