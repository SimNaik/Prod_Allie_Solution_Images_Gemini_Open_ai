# Post-run backlog (noted while w001–w003 were live)

**What actually broke on the 7k/6k run:** see [`RUN_ISSUES.md`](RUN_ISSUES.md).

Do **not** land disk/upload refactors into a process that is already in `images` / `materialize` / Vertex poll. Ship Streamlit anytime; ship runner changes between waves or after first-pass judge.

Chinmay path: `~/Allie_Inline_Solution_Images/svg/svg_pipeline_prod`. Board is file-only (no ClickHouse / Vertex from Streamlit).

---

## Do after these three waves (highest leverage)

### 1. Materialize: render → GCS → delete (bounded temps)

**Why:** Today: write all PNGs on EC2 → upload all → unlink. Peak disk = whole wave. ~300k diagrams over 778k rows will fill the instance.

**What:** Per identity, worker pool 8–16: rasterize to temp → PUT `gs://…/svg_batch_778k/<wave>/pcm_diagrams/<qid>__<vid>.png` → delete temp. Parquet stores `gs://` only. Wipe leftover temps on next `materialize` start.

**Not:** “PNG born in the bucket.” GCS cannot run Cairo. Cloud Run later if EC2 CPU is the limit.

### 2. Question images: same pipe (optional local)

S3 download → GCS PUT → do not keep `question_images/` as the warehouse. Classifier already uses `question_image_gcs_uri`. Parallel PUT (16 workers) is in `vertex_batch.py` for the **next** images run, not a live serial job.

### 3. Vertex `CreateBatchJobConfig.labels`

This `google-genai` rejects `labels` (`extra_forbidden`). Submit falls back to unlabeled jobs. Either upgrade the SDK until labels work, or document Billing as unlabeled Batch in `llm-sandbox-426711`. OpenAI Batch has no GCP labels.

### 4. Heartbeat on every local step

Poll already touches `heartbeat.json`. `materialize` / `ingest` / `images` must too, or the board looks idle while Cairo/GCS runs. Partial: heartbeat in `materialize_pcm` / GCS upload — **in-memory jobs will not pick this up until restart**.

### 5. `run_status` hygiene

- Stale `status=running` after Ctrl-Z (`Tl`) made Retry look live while PCM SVG was polling.
- On SIGTERM/atexit: mark `running` → `stopped` or `interrupted`.
- Never pick the **last** running stage in `STEP_ORDER`; pick heartbeat / newest `t_start`.

### 6. Operator session

- One `run` per tmux **window**. Nested `tmux attach` + Ctrl-Z stopped all three PIDs (`Tl`).
- Detach: `Ctrl-b d`. Do not Ctrl-Z.
- Do not `kill` Ubuntu `networkd-dispatcher` / `unattended-upgrades`.

---

## Board (Streamlit) — already in tree; keep iterating

| Item | Status |
| :--- | :--- |
| Jenkins timeline, funnel, identity lookup | Done |
| Logs / Pipeline health views; JSONL over 1 GB / 200k (Vertex) and 200 MB / 50k (OpenAI) | Done |
| Campaign table vs 778k; Yes-rate; FPY / retry recovery; judge Fail checks (real JSON fields) | Done |
| 3-panel identity card (local files) | Done |
| Fake 35% on Batch steps | Removed; show vendor state + elapsed |
| Idle vs live: heartbeat + local-step grace + `images/` mtime | In progress; do not alarm during `materialize` |
| Manager copy (no heartbeat.json / CLI in the banner) | Done |
| `HEARTBEAT_STALE_S` NameError | Fixed locally; rsync `wave_board.py` |

Still **not** on the board (would lie without new files): rows/sec ETA on Vertex Batch; invoice $ from tokens; Pareto of invented fail tags; Prometheus RAM; ClickHouse remaining-count.

---

## Nice later

- Persist `last_poll.json` (job id, `JOB_STATE_*`, timestamp) for a console link.
- Cost **estimate** from Yes-rate × unit price; real $ from Billing export.
- Split `run` so a crash after classifier always prints `continuing to pcm-svg` (partially added).
- Skip-if-ok + interrupted `running` row: treat as not ok so `--from pcm-svg` is obvious.

---

## Do not do

- Mutate product `processing_status`.
- Gemini except Vertex Batch; OpenAI key only for Biology.
- Re-ingest w001–w003 (`--from ingest`) after classifier merge.
- Resize Chinmay disk as the 778k plan; use GCS + bounded temps instead.
- Kill a Vertex `RUNNING` pane to “fix” the board.

---

## This campaign (facts)

| Wave | Stream | Ingest | Classifier Yes (approx) | Notes |
| :--- | :--- | :--- | :--- | :--- |
| w001 | `STREAM_JEE_MAINS` | 3000 | 1707 | PCM SVG ~484 (PCM subset). Accidental `--from retry` then Ctrl-Z. |
| w002 | `STREAM_PRE_MEDICAL` | 3000 | 1586 | |
| w003 | `STREAM_PRE_NURTURE` | 2994 + 6 dead letters (`unpack_empty_solution`) | 1043 | PCM SVG 498; bio 0; then materialize |

Resume first-pass: `--from pcm-svg --to judge` if that step did not finish; after judge: `--from retry --to finalize`; then full LMM (no `--pilot`).

Default `run --to` is **judge** (first pass). Retry is a later command.
