# Wave runner contract (production)

This is the spec for `svg_pipeline_prod`. Models and prompts stay frozen (same as the 1200 rehearsal). This document is the contract for **how** we run them at ~778k rows.

The 1200 notebook is **not** the production runner. Production is:

```bash
python wave_runner.py <step> --wave w001 [flags]
```

Rehearsal code lives in `svg/svg_data_batch_1200_gemini_3.7/` and is left alone.

---

## 1. Terms

| Term | Meaning |
|------|---------|
| **Wave** | A bounded slice of question ids (typically 20k–50k) processed end-to-end or step-by-step. |
| **`wave_id`** | Stable label: `w001`, `w002`, … Only `[a-z0-9_-]`. |
| **`run_id`** | One execution of one or more steps on a wave. Format `YYYYMMDDTHHMMSSZ` UTC unless you pass `--run-id`. |
| **`batch_line_id`** | `{question_id}__{version_id}` from ClickHouse. This is the **idempotency key** for every file and Batch line. Columns `question_id` and `version_id` are kept separately on the wave table. |
| **Skip-if-ok** | If a row already has a successful result for this step, do not resubmit it (no double charge). Default **on**. |
| **`--force`** | Ignore skip-if-ok; rebuild/resubmit. |
| **Dry-run** | Write JSONL / local plans; **do not** submit Vertex/OpenAI/LMM. |
| **Served subject** | After ingest, `subject` is only `Physics` / `Chemistry` / `Maths` (Vertex Gemini SVG) or `Biology` (OpenAI PNG). Raw JSON label is `subject_raw`. English, Social Science, Hindi names, `None`, empty are dropped before classifier. |

---

## 2. Layout on disk (Chinmay)

Root = this folder, or `PROD_ROOT` env.

```
svg_pipeline_prod/
  WAVE_RUNNER_SPEC.md          ← this file
  wave_runner.py
  waves/
    w001/
      working.parquet          ← canonical table for the wave
      working.csv              ← optional (--write-csv)
      run_status.csv           ← one row per step attempt
      dead_letter.csv
      non_working_failure.parquet  ← mid-pipeline blockers (ingest→retry); not judge quality Fail
      ingest_rejections.csv      ← question_id, version_id, error_class, reason (every ingest gate drop)
      batch_jobs/<stage>/      ← input.jsonl, keys.json, predictions/, failed_ids.csv (Vertex stages)
      batch_jobs/materialize/  ← batch_line_status.csv, failed_ids.csv (local SVG→PNG; Yes∩PCM)
      images/                  ← scratch; delete after GCS confirm
      output_final.parquet
      lmm_upload_checkpoint.csv
      filter_rejected_identities.{csv,parquet}  ← ingest filter drops (subject, secondary, …)
      completed_identities.{csv,parquet}        ← end-to-end LMM ok (question_id, version_id, vtag_id)
      Eng_final_image_{n}_{wave}_{stream}_{YYYYMMDD_HHMMSS_IST}.{csv,parquet}  ← delivery after LMM (one file per stream; see wave_delivery_export.py)
  logs/
    <run_id>.jsonl             ← structured logs
```

Do **not** store 778k images under one folder. Scratch is **per wave**, then `--cleanup-local` (default **on** after a successful GCS upload).

---

## 3. GCS naming

Bucket: `BATCH_GCS_BUCKET` or `{VERTEX_AI_PROJECT}-svg-batch`.

**Prefix (required):**

```
gs://{bucket}/svg_batch_778k/{wave_id}/
```

Never reuse `svg_batch_1200`. Never put objects at the bucket root.

| Object | Path |
|--------|------|
| Question image | `…/{wave_id}/question_images/{question_id}__{version_id}{ext}` |
| PCM diagram n | `…/{wave_id}/pcm_diagrams/{question_id}__{version_id}_diagram_{n}.png` |
| Biology GPT PNG | `…/{wave_id}/biology/{question_id}__{version_id}.png` |
| Vertex JSONL shard k | `…/{wave_id}/{stage}/input_shard_{k:03d}.jsonl` |
| Vertex predictions | `…/{wave_id}/{stage}/predictions_shard_{k:03d}/` |
| OpenAI JSONL | `…/{wave_id}/bio_image/input.jsonl` (and `_edits` / `_generations` splits) |

`{question_id}__{version_id}` is the filesystem-safe identity (no `/`). ClickHouse numeric `id` is stored as `ch_row_id` and is **not** used for files. **Forbidden:** `row_0004.png` as the durable name.

Local scratch may still use the same `{id}_…` names so GCS upload is 1:1.

---

## 4. CLI

```text
python wave_runner.py STEP [options]
```

### 4.1 Steps (`STEP`)

| Step | What it does |
|------|----------------|
| `status` | Print wave counts / last run_status (no APIs). |
| `plan-ingest` | One CH walk → `waves/ingest_plan.json` (non-overlapping slices per wave). |
| `ingest` | ClickHouse (or CSV) → `working.parquet`. Use `--from-plan` after `plan-ingest` (parallel-safe). |
| `images` | Download question images → GCS → optional delete local. |
| `classifier` | Vertex Batch `gemini-3.1-flash-lite`. |
| `pcm-svg` | Vertex Batch `gemini-3.7-flash` for Yes ∩ PCM. |
| `bio-image` | OpenAI Batch `gpt-image-2` for Yes ∩ Biology. |
| `materialize` | SVG→PNG + upload diagrams to GCS. |
| `placement` | Vertex Batch `gemini-3.1-flash-lite` + sanitize. |
| `judge` | Vertex Batch `gemini-3-flash-preview`. |
| `retry` | PCM retry + bio retry + re-judge (Fail rows only). |
| `finalize` | `pipeline_status`, `output_final.parquet`. |
| `lmm` | Allen LMM PNG upload (verified rows). Writes `completed_identities.{csv,parquet}` for rows with `lmm_upload_status` in `uploaded` / `uploaded_png_only` / `ok`. |
| `run` | Overlap: Bio submit → PCM svg→PNG→place→judge→retry→finalize→LMM → Bio collect (last). Held Bio shards are sent by a background sender while PCM runs. Default `--from ingest --to lmm`. |
| `bio` | Bio only: place → judge → retry → finalize → LMM (`--from bio-placement … --to bio-lmm`). Run after that wave's `run` finished. |

### 4.2 Global flags

| Flag | Default | Meaning |
|------|---------|---------|
| `--wave` | **required** | `w001` |
| `--run-id` | UTC timestamp | Ties logs + run_status |
| `--dry-run` | off | No Vertex/OpenAI/LMM submit |
| `--no-poll` | off | Submit Batch, return; merge later with `--merge-only` |
| `--merge-only` | off | Download/merge an already-finished job; do not submit |
| `--poll-interval` | 30 | Seconds |
| `--skip-ok` | **on** | See §5 |
| `--force` | off | On a **single step**, disables skip-ok. On `run`, rematerializes PCM PNGs only (Vertex/OpenAI stay skip-ok). |
| `--serial-bio` | off | Old `run` order: poll Bio to the end before materialize |
| `--to` | **finalize** | Last step of `run` |
| `--cleanup-local` | **on** | After GCS URI is set, delete local PNG |
| `--no-cleanup-local` | | Keep scratch (debug) |
| `--write-csv` | off | Also write `working.csv` (large) |
| `--max-vertex-lines` | 180000 | Vertex pack cap (hard 200000) |
| `--max-vertex-mb` | 900 | Vertex pack cap MB (hard 1024) |
| `--max-openai-lines` | 50000 | OpenAI pack cap (hard 50000) |
| `--max-openai-mb` | 180 | OpenAI pack cap MB (hard 200) |

### 4.3 `ingest` flags

| Flag | Default | Meaning |
|------|---------|---------|
| `--source` | `clickhouse` | `clickhouse` or `csv` |
| `--csv` | | Input CSV if `--source csv` |
| `--limit` | **required unless `--all`** | Stop after **N rows in `working.parquet`** after subject filter, secondary-mapping skip, and other ingest gates (ClickHouse: may scan multiple CH chunks) |
| `--all` | off | No LIMIT (dangerous; 778k JSON) |
| `--after-id` | | Resume after this identity: `question_id__version_id`. Paging is `ORDER BY question_id, version_id`. |
| `--from-plan` | off | Ingest this wave's `after_id` + `limit` from `waves/ingest_plan.json` (required for parallel multi-wave ingest). |
| `--waves` | | `plan-ingest` only: comma-separated wave ids (`w001,w002,...`). |
| `--stream` | | Filter `stream = …` |
| `--require-vtag` | off | Drop empty `vtag_id` |

**Universe counts** (servable SQL + subject + secondary mapping, no wave limit):  
`python audit_ingest_eligible_counts.py` — see script help for `--stream`, `--csv-out`, and `--rejections-out`.

Ingest **never** does `SELECT *` of 778k in one pandas frame without `--all` (explicit). Default path is `--limit 20000`–`50000`.

### 4.4 `lmm` flags

| Flag | Default |
|------|---------|
| `--lmm-workers` | env `LMM_UPLOAD_WORKERS` or 5 |
| `--pilot` | N | Only first N eligible rows |

`--lmm-staging` is rejected. BFF is always `https://api.allen-live.in`.

JWT from `LMM_BEARER_TOKEN` only (never a flag).

### 4.5 Examples

```bash
# Chinmay, first 1k: images + classifier JSONL (no Vertex submit)
python wave_runner.py ingest --wave w001 --limit 1000
python wave_runner.py images --wave w001
python wave_runner.py classifier --wave w001 --dry-run

# Live classifier (skip rows already ok)
python wave_runner.py classifier --wave w001

# SSH died after SUCCEEDED
python wave_runner.py classifier --wave w001 --merge-only

# Next wave
python wave_runner.py ingest --wave w002 --limit 50000 --after-id LAST_QUESTION_ID__LAST_VERSION_ID

# One-command wave (default): Bio submit → PCM through LMM → Bio collect
python wave_runner.py run --wave w001 --limit 2000
```

PCM never waits on Bio. Bio shards that OpenAI could not take at submit (another wave's Bio in flight, org ~1M enqueued-token cap, or 6 batches in flight for this wave) are created by a background sender (`bio_background.py`) that retries every ~30 s under the same org submit lock. It never writes `working.parquet`. Bio collect (last step, also run if PCM stops early) stops the sender, waits for running Bio batches, downloads PNGs and merges them. `overlap_state.json` has `pending_bio: true` until Bio collect. A submit that only waited for room is recorded as `held`, not `failed`. `--serial-bio` restores poll-Bio-first; `OPENAI_BIO_BACKGROUND=0` disables the sender.

---

## 5. Skip-if-ok rules

Evaluated **per row**. `--force` bypasses all of these.

A value is **empty** if blank / `nan` / `none`. A value is **error-like** if it starts with `ERROR`.

| Step | Treat as OK (skip) | Still run | Notes |
|------|--------------------|-----------|--------|
| `ingest` | Wave `working.parquet` exists **and** `--after-id`/`--limit` unchanged | `--force` or missing file | Do not silently append a different slice into the same wave. |
| `images` | `question_image_gcs_uri` starts with `gs://` | Missing URI | No URL → dead-letter `no_image_url`, not a GCS upload. |
| `classifier` | `classifier_batch_status=ok` **and** `diagram_required` in `{Yes,No}` | empty, `ERROR`, `error`, `missing` | |
| `pcm-svg` | Not (Yes ∩ PCM) **or** (`pcm_svg_batch_status=ok` and `svg_code` nonempty not error-like) | Yes ∩ PCM without good svg | No/Bio are skipped, not failed. |
| `bio-image` | Not (Yes ∩ Bio) **or** (`bio_image_batch_status=ok` and local/GCS PNG exists) | Yes ∩ Bio without PNG | |
| `materialize` | PCM: `pcm_diagram_paths` nonempty and files or GCS exist. Bio: `gpt_image_gcs_uri` set | Missing PNG | Local CPU only. |
| `placement` | Not Yes **or** (`placement_batch_status=ok` and `solution_with_image` contains `<diagram_`) | Yes with diagrams but no placement | |
| `judge` | Not Yes **or** (`judge_batch_status=ok` and verdict in `{Pass,Fail,pass,fail}`) | Missing/ERROR verdict | |
| `retry` | Verdict already Pass **or** retry columns already filled + re-judge ok | `Fail` without retry | Quality Fail ≠ HTTP retry. |
| `finalize` | `pipeline_status` already set and `output_final.parquet` exists | `--force` | Cheap; usually always run. |
| `lmm` | Checkpoint `lmm_upload_status` in `{uploaded,ok}` for that `gds_id` | pending / failed | Matches existing LMM checkpoint. |

**Batch submit set** = rows that are not skip-ok. If that set is empty, the step exits 0 and writes `run_status` `skipped_all_ok`.

**`--merge-only`:** never submit; only parse predictions and apply skip-ok merge (fill empties, do not overwrite ok unless `--force`).

---

## 6. Vertex / OpenAI sharding

Hard limits (do not exceed):

| Backend | Max lines | Max bytes |
|---------|-----------|-----------|
| Vertex Gemini Batch | 200,000 | 1 GB JSONL |
| OpenAI Batch | 50,000 | 200 MB |

Runner defaults `--max-vertex-lines 180000` and `--max-vertex-mb 900` leave headroom. JSONL is packed as **whole lines** until the next line would exceed line or byte pack caps, then a new `input_shard_NNN.jsonl` is opened. OpenAI uses `--max-openai-lines 50000` and `--max-openai-mb 180` the same way (after edits vs generations split). A single line over the **hard** cap (1 GB / 200 MB) is skipped as `payload_too_large`; payloads are never truncated.

OpenAI: split **edits vs generations** into separate batches (API requires one endpoint per batch). Biology `custom_id` = `{question_id}__{version_id}`.

---

## 7. `run_status.csv` schema

One append-only row per step attempt:

```
run_id, wave_id, step, t_start, t_end, status, n_in, n_ok, n_failed, n_skipped, n_retried,
job_name, dry_run, error, extra
```

`status`: `ok | dry_run | submitted | merge_ok | skipped_all_ok | failed`.

---

## 8. `dead_letter.csv` schema

```
wave_id, id, step, error_class, error, payload_ref, retry_eligible, ts
```

`id` is `{question_id}__{version_id}`. `error_class` examples: `missing_identity`, `no_image_url`, `unpack_empty_solution`, `batch_missing`, `batch_error`, `svg_invalid`, `placement_mismatch`, `lmm_http`.

---

## 9. Structured log line

JSONL to `logs/{run_id}.jsonl`:

```json
{"ts":"…Z","run_id":"…","wave_id":"w001","step":"classifier","id":"…","event":"skip_ok|submit|merge|error","job_name":"","error_class":""}
```

Plus process-level events (`step_start`, `step_end`).

---

## 10. ClickHouse

- **Read** (pipeline ingest):
  ```sql
  SELECT * FROM quantum_data.bot_agent_qb_question_solutions AS baqqs FINAL
  WHERE processing_status = 'solution_generation_completed'
    AND is_servable = 1
    AND solution_tag = 'unified_prompt_mpv_verified_solution'
  ```
  `FINAL` collapses ReplacingMergeTree unmerged copies of the same `(question_id, version_id)`.
- **Identity:** keep both `question_id` and `version_id`. Durable key is `{question_id}__{version_id}` (`batch_line_id` / LMM `gds_id`). Table UInt64 `id` is stored as `ch_row_id` only.
- Ingest drops rows missing either field (`missing_identity`). `--after-id` is that composite; paging is `ORDER BY question_id, version_id`.
- **Do not** `ALTER UPDATE` product `processing_status`.
- Optional later: sidecar inserts to `diagram_pipeline_status`. Out of scope for v1 runner (CSV `run_status` is enough).

Secrets: `CLICKHOUSE_*` from `.env` (chmod 600). Gemini is **Vertex ADC only** (`VERTEX_AI_PROJECT` + `GOOGLE_APPLICATION_CREDENTIALS`) — no Google AI Studio keys. Biology: `OPENAI_API_KEY`. LMM: `LMM_BEARER_TOKEN`.

---

## 11. Exit codes

| Code | Meaning |
|------|---------|
| 0 | Step succeeded or skip-all-ok |
| 2 | Validation / empty submit set unexpectedly / missing wave |
| 3 | Batch job FAILED/EXPIRED or merge had failures (dead letters written) |
| 4 | Auth / config |

Failures on some rows with others ok → exit **3** after writing dead letters (partial success is visible in `run_status`).

---

## 11b. Streamlit board

`streamlit run wave_board.py` — read-only funnel + `run_status` + dead letters for a wave. Not Grafana; same files. Bind `0.0.0.0:8501` on Chinmay and SSH-tunnel to show a manager.

---

## 12. What v1 does not do

- Airflow/Prefect
- Grafana (use `wave_board.py` instead)
- Mutating product `processing_status`
- Auto-starting the next wave
- Secondary SVG upload to LMM (PNG primary only, same as agreed)

---

## 13. Frozen models

| Stage | Model |
|-------|--------|
| Classifier, placement | `gemini-3.1-flash-lite` |
| PCM SVG, PCM retry | `gemini-3.7-flash` |
| Judge, re-judge | `gemini-3-flash-preview` |
| Biology | `gpt-image-2` |
