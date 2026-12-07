# Wave running commands

Instance path: `~/Allie_Inline_Solution_Images/svg/svg_pipeline_prod`  
Env file: `~/Allie_Inline_Solution_Images/.env` (chmod 600)  
Identity: `{question_id}__{version_id}`  
GCS prefix: `svg_batch_778k/{wave_id}/`  
Gemini: Vertex (user ADC on the instance, or a SA JSON). Biology: `OPENAI_API_KEY` in `.env`.

Every new SSH / tmux:

```bash
tmux attach -t svgprod || tmux new -s svgprod
cd ~/Allie_Inline_Solution_Images/svg/svg_pipeline_prod
source .venv/bin/activate
unset GOOGLE_APPLICATION_CREDENTIALS
```

If Vertex should use the service-account JSON instead of your user ADC:

```bash
export GOOGLE_APPLICATION_CREDENTIALS=~/secrets/vertex-sa.json
```

`gcloud` is not required when ADC works. First-time venv (once):

```bash
sudo apt-get update
sudo apt-get install -y fonts-noto-core fonts-dejavu-core
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
playwright install chromium
python run_tests.py
# writes tests/last_run.txt and tests/results/unittest_<utc>.txt
```

PNG labels (`²`, `√`, `≥`) need one of those fonts. Without them Playwright stays on `system-ui` and glyphs look wrong even though the SVG source is correct. Restart Python after installing fonts (the font path is resolved at import).

---

---

## A. First wave (`w001`) — step by step

Use this when you want to inspect after each stage. Skip ingest if `kept 1000 / 1000` already happened.

```bash
python wave_runner.py ingest --wave w001 --limit 1000
```

Expect: `kept 1000 / 1000` and `last identity: qid__vid`. Save that identity for the next wave `--after-id`.

```bash
python wave_runner.py images --wave w001
```

Expect: GCS uploads, prefix `svg_batch_778k/w001`. Needs bucket write (Storage Object Admin on the uploader identity).

```bash
python wave_runner.py classifier --wave w001 --dry-run
python wave_runner.py status --wave w001
```

Expect: audit OK, `gs://` in JSONL, `diagram_required` still blank. **No Vertex charge.**

```bash
python wave_runner.py classifier --wave w001
```

Wait `PENDING` → `QUEUED` → `RUNNING` → `SUCCEEDED`. Do not start a second classifier.

```bash
python wave_runner.py classifier --wave w001
python wave_runner.py status --wave w001
```

Expect: `classifier requests: 0 skipped_ok: 1000` and `skipped_all_ok`. Yes/No filled.

```bash
python wave_runner.py pcm-svg --wave w001
python wave_runner.py bio-image --wave w001
```

PCM = Yes ∩ Physics/Chem/Maths (Vertex). Bio = Yes ∩ Biology (OpenAI). Bio may be **0**.

```bash
python wave_runner.py materialize --wave w001
```

SVG→PNG + upload diagrams. First time: `playwright install chromium` and `fonts-noto-core` / `fonts-dejavu-core` (see setup). **Materialize now exits if no Unicode TTF is found** (no silent system-ui). Restart Python after installing fonts.

```bash
python wave_runner.py placement --wave w001
python wave_runner.py judge --wave w001
```

```bash
python wave_runner.py retry --wave w001
python wave_runner.py finalize --wave w001
python wave_runner.py status --wave w001
```

Retry is Fail rows only. If judge stored `ERROR` / `judge_parse_error` because JSON was sloppy
(spaced keys, `2\pi`, etc.), salvage **without** a new Vertex job, then retry:

```bash
python wave_runner.py salvage-judge --wave w001
python wave_runner.py retry --wave w001
python wave_runner.py finalize --wave w001
```

LMM (publish) is optional and separate:

```bash
python wave_runner.py lmm --wave w001
```

Needs `LMM_BEARER_TOKEN` and `LMM_BFF_BASE=https://api.allen-live.in` in `~/Allie_Inline_Solution_Images/.env`. LMM is **production only** — never `--lmm-staging`. Omit until you intend to publish.

If a wave already has a **stage** `lmm_upload_checkpoint.csv` (from `--lmm-staging`), move it aside before publishing to live so those rows get new prod `material_id`s:

```bash
mv waves/w003/lmm_upload_checkpoint.csv waves/w003/lmm_upload_checkpoint.stage_pilot.csv
```

---

## B. One command — whole wave ingest → finalize

Does **not** auto-start the next wave. After classifier, **Bio is submitted, then PCM runs svg → PNG → place → judge → retry → finalize → LMM without waiting on Bio.** If OpenAI is busy (another wave's Bio, or the ~1M token queue), the held Bio shards are sent by a **background sender** in the same process as soon as there is room (log: `[bio background wNNN]`). **Bio collect** is the last step: it waits for Bio batches still drawing and writes the PNGs into the parquet. If PCM stops early, Bio collect still runs. Skip-if-ok skips stages already done.

```bash
unset GOOGLE_APPLICATION_CREDENTIALS
python wave_runner.py run --wave w001 --limit 2000
```

`--to` defaults to **lmm**. Old wait-for-Bio-first order: `--serial-bio`. Turn the background sender off with `OPENAI_BIO_BACKGROUND=0` (held shards then go at Bio collect). `run --force` only rematerializes PCM; use `python wave_runner.py <step> --force` to resubmit Vertex/OpenAI.

**Bio placement → LMM** (after that wave's `run` has finished, Streamlit Bio row shows HOLD), one line at a time:

```bash
python wave_runner.py bio --wave w002 --from bio-placement --to bio-judge
python wave_runner.py bio --wave w002 --from bio-retry --to bio-finalize
python wave_runner.py bio --wave w002 --from bio-lmm --to bio-lmm
```

Start the next wave after this wave’s Bio **submit** returns (log: continuing to `pcm-svg`), not after finalize. Do not run two `wave_runner`s on the same `--wave`.

`--to` judge only (no retry/finalize):

```bash
python wave_runner.py run --wave w001 --limit 2000 --from ingest --to judge
```

**w001 already past ingest:** do not ingest again (skip-ok keeps the existing parquet). Finish remaining stages:

```bash
python wave_runner.py run --wave w001 --from retry --to finalize
```

Or from wherever you left off, e.g. `--from materialize --to judge`.

Dry-run the chain (JSONL only, no live Batch) — useful on a **new** wave before spend:

```bash
python wave_runner.py run --wave w002 --limit 1000 --after-id QID__VID --from images --to classifier --dry-run
```

(`ingest` is not a Vertex step; images still hits GCS unless you stop before it.)

---

## C. Next waves

Paging is `ORDER BY question_id, version_id`. After `w001` ingest printed:

`last identity: 00613d7f-dd55-11ef-b22c-7e852b347564__1738054262311`

**Step by step:**

```bash
python wave_runner.py ingest --wave w002 --limit 1000 \
  --after-id 00613d7f-dd55-11ef-b22c-7e852b347564__1738054262311
python wave_runner.py images --wave w002
python wave_runner.py classifier --wave w002 --dry-run
python wave_runner.py classifier --wave w002
# … same as section A, but --wave w002
```

**At once:**

```bash
python wave_runner.py run --wave w002 --limit 1000 \
  --after-id 00613d7f-dd55-11ef-b22c-7e852b347564__1738054262311
```

After each ingest, copy the new `last identity` for `w003`.

---

## C2. 9k in **3 waves** (3k per stream)

3k JEE + 3k Pre Medical + 3k Pre Nurture = **9k** = **3 waves**, `--limit 3000` each. No `--after-id` between these three (different streams). If yesterday’s trial wave folder is **deleted**, start at `w001`.

| Wave | `--stream` | `--limit` |
|------|------------|-----------|
| `w001` | `STREAM_JEE_MAINS` | 3000 |
| `w002` | `STREAM_PRE_MEDICAL` | 3000 |
| `w003` | `STREAM_PRE_NURTURE` | 3000 |

**~12 Vertex jobs** to first-pass judge (4 per wave) plus OpenAI bio where Biology Yes. One tmux pane per wave.

### Start → first-pass judge → retry → finalize → LMM → Streamlit

**One pane = one `run` / `lmm` / streamlit.** Never paste three `run` lines in the same pane.

### 1. First-pass ingest → judge (3 panes, all can run at once)

**Pane 1**

```bash
tmux attach -t svgprod || tmux new -s svgprod
cd ~/Allie_Inline_Solution_Images/svg/svg_pipeline_prod
source .venv/bin/activate
unset GOOGLE_APPLICATION_CREDENTIALS
python wave_runner.py run --wave w001 --limit 3000 --stream STREAM_JEE_MAINS
```

**Pane 2** (`Ctrl-b` then `c` for a new window, or `%` to split)

```bash
cd ~/Allie_Inline_Solution_Images/svg/svg_pipeline_prod
source .venv/bin/activate
unset GOOGLE_APPLICATION_CREDENTIALS
python wave_runner.py run --wave w002 --limit 3000 --stream STREAM_PRE_MEDICAL
```

**Pane 3**

```bash
cd ~/Allie_Inline_Solution_Images/svg/svg_pipeline_prod
source .venv/bin/activate
unset GOOGLE_APPLICATION_CREDENTIALS
python wave_runner.py run --wave w003 --limit 3000 --stream STREAM_PRE_NURTURE
```

Wait until **that** pane’s first-pass judge is done before step 2 for that wave.

### 2. Retry + finalize

**Pane 1** (after w001 first judge)

```bash
cd ~/Allie_Inline_Solution_Images/svg/svg_pipeline_prod
source .venv/bin/activate
unset GOOGLE_APPLICATION_CREDENTIALS
python wave_runner.py run --wave w001 --from retry --to finalize
```

**Pane 2** (after w002 first judge)

```bash
cd ~/Allie_Inline_Solution_Images/svg/svg_pipeline_prod
source .venv/bin/activate
unset GOOGLE_APPLICATION_CREDENTIALS
python wave_runner.py run --wave w002 --from retry --to finalize
```

**Pane 3** (after w003 first judge)

```bash
cd ~/Allie_Inline_Solution_Images/svg/svg_pipeline_prod
source .venv/bin/activate
unset GOOGLE_APPLICATION_CREDENTIALS
python wave_runner.py run --wave w003 --from retry --to finalize
```

### 3. LMM (after that wave’s finalize)

Always live (`https://api.allen-live.in`). Do not pass `--lmm-staging`. No `--pilot` — publish all eligible rows. Skip-if-ok keeps rows already in `lmm_upload_checkpoint.csv`.

**Pane 1**

```bash
cd ~/Allie_Inline_Solution_Images/svg/svg_pipeline_prod
source .venv/bin/activate
unset GOOGLE_APPLICATION_CREDENTIALS
python wave_runner.py lmm --wave w001
```

**Pane 2**

```bash
cd ~/Allie_Inline_Solution_Images/svg/svg_pipeline_prod
source .venv/bin/activate
unset GOOGLE_APPLICATION_CREDENTIALS
python wave_runner.py lmm --wave w002
```

**Pane 3**

```bash
cd ~/Allie_Inline_Solution_Images/svg/svg_pipeline_prod
source .venv/bin/activate
unset GOOGLE_APPLICATION_CREDENTIALS
python wave_runner.py lmm --wave w003
```

The `lmm` step writes `waves/<wave>/lmm_publish.csv` (and parquet / `output_final.csv` / `lmm_preview.html`) with `solution_final` containing the PNG URL. No extra command.

### 4. Streamlit

**Instance — extra pane** (do not stop a `run` that is still going)

```bash
cd ~/Allie_Inline_Solution_Images/svg/svg_pipeline_prod
source .venv/bin/activate
unset GOOGLE_APPLICATION_CREDENTIALS
streamlit run wave_board.py --server.address 0.0.0.0 --server.port 8501
```

**Laptop (your Mac)**

```bash
ssh -L 8501:127.0.0.1:8501 Chinmay_ubuntu_high_ram_machine
```

Browser: `http://localhost:8501` — sidebar `w001` / `w002` / `w003`.

SSH drop mid-Batch: `--merge-only` on that step; do not submit twice.

---

## D. Increase records in one wave (`--limit`)

`--limit` on **ingest** / **run** is how many ClickHouse rows that wave pulls. **1000 is not a cap.** Change the number on a **new** wave.

```bash
python wave_runner.py ingest --wave w002 --limit 2000 \
  --after-id 00613d7f-dd55-11ef-b22c-7e852b347564__1738054262311
```

One-shot:

```bash
python wave_runner.py run --wave w002 --limit 2000 \
  --after-id 00613d7f-dd55-11ef-b22c-7e852b347564__1738054262311
```

`--after-id` must be the previous wave’s printed `last identity` so you do not re-pull those rows.

**A wave that already ingested will not grow.** Re-running ingest on `w001` prints `skip-ok: … already has 1000 rows`. A bigger `--limit` on that re-run does nothing.

`--force` replaces the parquet; it does **not** append. Do **not** `--force` a wave that already classified/judged. Put a larger `--limit` only on a **new** `--wave`.

For this 9k stream mix use **section C2**: **3 waves × 3k**, not ten 1k waves. Do not jump to one `--limit 9000` mixed wave.

---

## E. If JSONL exceeds Vertex / OpenAI Batch limits

The **wave** can be 2k, 10k, 50k rows. Each **Batch job** still has a hard cap on **one input JSONL file**. PNGs are **not** inside the JSONL (classifier uses `gs://` URIs). GB pressure is text + URIs (PCM SVG / judge), not image bytes.

| API | Max lines per file | Max size per file | Used by |
|-----|--------------------|-------------------|---------|
| Vertex Gemini Batch | 200,000 | 1 GB | classifier, pcm-svg, placement, judge |
| OpenAI Batch | 50,000 | 200 MB | bio-image only |

**Vertex and OpenAI — auto-split by line count and file size.** Packer writes whole JSONL lines only (never truncates SVG/prompts). Defaults: `--max-vertex-lines 180000` and `--max-vertex-mb 900` (under 200k / 1 GB); `--max-openai-lines 50000` and `--max-openai-mb 180` (under 50k / 200 MB). Extra files are `input_shard_000.jsonl` (Vertex) or `input_edits_shard_000.jsonl` (OpenAI). One `--wave`, several Batch jobs, merge by id. Bio is still split edits vs generations first, then packed.

A **single** request larger than the **hard** cap (1 GB / 200 MB) cannot be sharded. That identity is skipped (`payload_too_large` in predictions / merge errors). Everyone else still submits.

`--dry-run` writes the shard files and `[batch audit] … OK` so Streamlit **JSONL vs Batch limits** is green **before** you pay.

```bash
python wave_runner.py classifier --wave w002 --dry-run
python wave_runner.py pcm-svg --wave w002 --dry-run
python wave_runner.py bio-image --wave w002 --dry-run
```

Look for `[batch shard] … N shard(s)` then `[batch audit] … OK`. You should not need to shrink `--limit` for file caps. Lower `--max-vertex-mb` / `--max-openai-mb` only if you want smaller jobs.

**What you do in practice**

1. Raise `--limit` on a **new** wave.  
2. `--dry-run` classifier then pcm-svg (and bio-image if Biology Yes > 0).  
3. If each shard audit is OK: live `run` is fine; extra shards are automatic.  
4. If `payload_too_large`: that one id is too fat for the API — do not hand-edit the prompt; inspect that SVG/row.

A 2k–10k wave is far under 200k classifier lines. You hit extra shards at very large waves or huge per-row JSONL (PCM/judge/bio).

---

## F. Parallel waves

One tmux session (or process) **per wave**. Never two runners on the same `--wave`.

```bash
# pane / session 1
python wave_runner.py run --wave w002 --limit 1000 --after-id ...

# pane / session 2
python wave_runner.py run --wave w003 --limit 1000 --after-id ...
```

Vertex Console: filter name `svg_batch_778k`. Per-wave: `svg_batch_778k/w002`.

---

## G. SSH / tmux died mid-Batch

Do **not** submit the same step again first. Merge:

```bash
unset GOOGLE_APPLICATION_CREDENTIALS
python wave_runner.py classifier --wave w001 --merge-only
```

Replace `classifier` with `pcm-svg`, `placement`, or `judge` as needed. If the job is still RUNNING, wait or `--merge-only` later.

Then continue:

```bash
python wave_runner.py run --wave w001 --from placement --to judge
```

---

## H. Status and board

```bash
python wave_runner.py status --wave w001
```

Each step appends wall time to `waves/<wave>/wave_usage.csv` and `batch_stage_timings.csv`. Vertex also writes input/output/thinking tokens from prediction `usageMetadata`. Bio writes enqueue-token estimates plus any image-body usage. After the 6k trial (two 3k waves):

```bash
python wave_runner.py estimate --wave w001 --also-waves w002 --target-n 600000
```

That prints a 6-lakh token + wall-time projection and writes `waves/w001/scale_estimate.json` (or `waves/scale_estimate.json` when combining waves).

```bash
streamlit run wave_board.py --server.address 0.0.0.0 --server.port 8501
```

Laptop: `ssh -L 8501:127.0.0.1:8501 Chinmay_ubuntu_high_ram_machine` → `http://localhost:8501`

The board section **JSONL vs Batch limits** lists each `input*.jsonl` size vs 1 GB (Vertex) / 200 MB (OpenAI) and **OK / BLOCKED**. It reads files already on disk (so `w001` shows after you rsync the new `wave_board.py`). After a dry-run or live write, a sidecar `input.jsonl.audit.json` adds the exact line count.

### H1. Send Streamlit only (safe while images/GCS is running)

Do **not** rsync `vertex_batch.py` / `wave_runner.py` until all three waves finish the images step. Board-only:

```bash
# from your laptop
rsync -avz /Users/simrannaik/Desktop/bots/svg/svg_pipeline_prod/wave_board.py \
  Chinmay_ubuntu_high_ram_machine:~/Allie_Inline_Solution_Images/svg/svg_pipeline_prod/wave_board.py
```

Then **restart Streamlit only** (Ctrl-C in the streamlit pane, same command as above). Leave the three `run` panes alone.

The left **Wave board** panel has two buttons: **Logs** (wave chips + run_status/dead letters, same as the main infrastructure strip) and **Pipeline health** (GCS bucket, Vertex/Gemini, OpenAI Batch, JSONL). The main page is unchanged: signals, live progress, funnel, timeline.

---

## I. What “healthy” looks like

| Step | Healthy |
|------|---------|
| ingest | `kept N / N`, identity `qid__vid`, not `row_0004` |
| images | `gs://` under `svg_batch_778k/{wave}/` |
| classifier dry-run | audit OK, no Yes/No yet |
| classifier live | SUCCEEDED, Yes/No counts, re-run submits 0 |
| pcm-svg | requests = Yes ∩ PCM only |
| bio-image | 0 is OK if no Biology Yes |
| materialize | diagram GCS URIs printed |
| judge | merge ok = request count |
| run | overlap: Bio submit → PCM path → Bio PNGs → PCM retry/finalize/LMM; Bio place→LMM later |
| batch audit | `OK` under 200k/1GB (Vertex) or 50k/200MB (OpenAI); `BLOCKED` = do not live-submit that file |

`fitz` / `invalid escape sequence` warnings: ignore.

---

## J. IAM reminders (if 403)

- **Images / JSONL upload:** Storage Object Admin on bucket `llm-sandbox-426711-svg-batch` for the identity that uploads (SA JSON or your user).  
- **Create Batch job:** Vertex AI User on **project** `llm-sandbox-426711` (your Editor user can create jobs; `image-detection-nosql` cannot until an Owner grants it).  
- **Live Batch reading `gs://`:** `service-840958364847@gcp-sa-aiplatform.iam.gserviceaccount.com` Storage Object Admin on that bucket if Google workers 403.
