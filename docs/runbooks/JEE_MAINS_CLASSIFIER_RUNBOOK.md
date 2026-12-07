# JEE MAINS — Classifier production runbook

**Scope:** `STREAM_JEE_MAINS` only · **Stop after classifier** (no PCM / LMM yet)  
**Scale:** N waves × **20,000** kept rows; eligible pool ≈ **280,848** (not 300k — see summary CSV).  
**Runner:** `svg/svg_pipeline_prod` · Spec: `WAVE_RUNNER_SPEC.md`  
**Why overlap happened / prevention:** `waves/JEE_MAINS_WHY_OVERLAP_AND_PREVENTION.md`

### Non-negotiable ingest rules

1. **`plan-ingest` once** for the full `WAVES` list (set `JEE_MAINS_WAVES=w001,...,w015` if needed).  
2. **Only** `ingest --wave … --from-plan --force` (never manual parallel ingest without plan).  
3. **`verify-ingest` must pass** before images/classifier (`./jee_mains_classifier_prod.sh verify-ingest`).  
4. Do **not** re-run `plan-ingest` after waves already have `working.parquet` (use `clean` or new wave ids).

---

## Multi-terminal layout (3 waves per terminal + dashboard)

Use **one shared plan**, then **split waves across terminals**. Do **not** run `plan-ingest` twice at once.

| Session | Waves | Role |
|---------|-------|------|
| **Terminal A** (or tmux pane 1) | **w001, w002, w003** | ingest → images → classifier for these three |
| **Terminal B** (tmux pane 2) | **w004, w005, w006** | same for these three |
| **Terminal C** (tmux pane 3) | — | **Dashboard** (`wave_board.py`) — pick wave in UI |

**Order (whole campaign):**

1. **Any one terminal** (VPN on) — run **plan-ingest once** for all six waves.  
2. **Terminal A and B together** — `ingest --from-plan` (can run both terminals at the same time; different waves).  
3. **One overlap check** (either terminal) — Python block in Phase 2 below.  
4. **A and B** — images + classifier per wave (each terminal runs its 3 waves; waves across terminals can run in parallel).  
5. **Terminal C** — keep dashboard open during steps 4–5 to watch funnel / `run_status`.

```bash
# Shared setup (every terminal)
cd ~/Allie_Inline_Solution_Images/svg/svg_pipeline_prod
source ~/Allie_Inline_Solution_Images/.venv/bin/activate
```

### Step 0 — once (pick Terminal A)

```bash
./jee_mains_classifier_prod.sh plan-ingest
# or: python wave_runner.py plan-ingest --wave w001 \
#   --waves w001,w002,w003,w004,w005,w006 --stream STREAM_JEE_MAINS --limit 20000
```

### Terminal A — w001 → w002 → w003

```bash
for w in w001 w002 w003; do
  python wave_runner.py ingest --wave $w --from-plan --force
  python wave_runner.py images --wave $w
  python wave_runner.py classifier --wave $w --no-poll   # or without --no-poll to wait
done
```

### Terminal B — w004 → w005 → w006

```bash
for w in w004 w005 w006; do
  python wave_runner.py ingest --wave $w --from-plan --force
  python wave_runner.py images --wave $w
  python wave_runner.py classifier --wave $w --no-poll
done
```

**Merge classifier** (after Vertex jobs succeed), per terminal:

```bash
for w in w001 w002 w003; do python wave_runner.py classifier --wave $w --merge-only; done   # Terminal A
for w in w004 w005 w006; do python wave_runner.py classifier --wave $w --merge-only; done   # Terminal B
```

### Terminal C — dashboard

```bash
cd ~/Allie_Inline_Solution_Images/svg/svg_pipeline_prod
source ~/Allie_Inline_Solution_Images/.venv/bin/activate
streamlit run wave_board.py --server.address 0.0.0.0 --server.port 8501
```

From your laptop: SSH tunnel `ssh -L 8501:localhost:8501 ubuntu@<instance>` then open `http://localhost:8501`. Select **w001** … **w006** in the UI to inspect funnel, `diagram_required`, dead letters.

**Tips**

- Use **tmux** per terminal so SSH disconnect does not kill long `classifier` polls.  
- **Do not** run `ingest` without `--from-plan` after `waves/ingest_plan.json` exists (runner will block).  
- Dashboard is **read-only** (no submits). With **Live refresh (30s)** on, it **polls Vertex Batch** for submitted jobs (same line counts as GCP console). Yes/No funnel still needs **`--merge-only`** after jobs finish.

---

## Before you start (sign-off: GO / NO-GO)

| Check | Command / action | **GO** | **NO-GO** |
|-------|------------------|--------|-----------|
| On correct host | You intend AWS batch instance (VPN for ClickHouse) | SSH works | Wrong machine |
| Venv | `source ~/Allie_Inline_Solution_Images/.venv/bin/activate` | No import errors | venv missing |
| ClickHouse | `.env` has `CLICKHOUSE_*` | `python -c "from clickhouse_client import get_clickhouse_client; get_clickhouse_client()"` succeeds | Auth / VPN / host error |
| Vertex | `VERTEX_AI_PROJECT` + `GOOGLE_APPLICATION_CREDENTIALS` | ADC valid (classifier will fail fast if not) | Missing creds |
| GCS | `BATCH_GCS_BUCKET` or project bucket | images step can upload | Missing bucket env |
| Mapping file | `~/Allie_Inline_Solution_Images/primary_duplicate_mapping.json` exists | File present | Ingest secondary logic broken |
| Disk | `df -h` on volume holding `waves/` | **>50 GB** free for 6 waves | Risk of full disk |

```bash
cd ~/Allie_Inline_Solution_Images/svg/svg_pipeline_prod
source ~/Allie_Inline_Solution_Images/.venv/bin/activate
python -c "from clickhouse_client import get_clickhouse_client; get_clickhouse_client(); print('CH OK')"
```

**Director sign-off:** ☐ GO  ☐ NO-GO — notes: _______________

---

## Optional: universe size (not required to run)

```bash
python audit_ingest_eligible_counts.py --stream STREAM_JEE_MAINS
```

| **GO** | **NO-GO** |
|--------|-----------|
| Eligible count is in the ballpark of your plan (~3L servable JEE before gates) | CH error or count wildly different from expectation — investigate before 90k ingest |

---

## Phase 0 — Clean slate (only if you want a fresh run)

**Removes** `waves/w001`–`w006`, `waves/ingest_plan.json`, logs. **Does not** delete code or `.env`.

```bash
cd ~/Allie_Inline_Solution_Images/svg/svg_pipeline_prod
./jee_mains_classifier_prod.sh clean
```

| **GO** | **NO-GO** |
|--------|-----------|
| Script prints `Clean done.` | Permission errors / wrong directory |

**Director sign-off:** ☐ GO  ☐ NO-GO

---

## Phase 1 — Ingest plan (serial, one CH walk)

Assigns **non-overlapping** `(after_id, limit)` per wave in `waves/ingest_plan.json`.

```bash
cd ~/Allie_Inline_Solution_Images/svg/svg_pipeline_prod
source ~/Allie_Inline_Solution_Images/.venv/bin/activate

./jee_mains_classifier_prod.sh plan-ingest
```

**Or manually:**

```bash
python wave_runner.py plan-ingest \
  --wave w001 \
  --waves w001,w002,w003,w004,w005,w006 \
  --stream STREAM_JEE_MAINS \
  --limit 20000
```

**Inspect plan:**

```bash
cat waves/ingest_plan.json | head -80
```

| **GO** | **NO-GO** |
|--------|-----------|
| File exists; each `w00N` has `after_id` + `limit: 20000`; `w002+` has non-empty `after_id` (except w001 start); no unexpected `warning` on early waves | Missing waves; `warning` only ~20k rows on w001; CH errors during plan |

**Director sign-off:** ☐ GO  ☐ NO-GO — plan `created_utc`: _______________

---

## Phase 2 — Ingest (parallel-safe; uses plan)

```bash
./jee_mains_classifier_prod.sh ingest
```

**Or serial:**

```bash
./jee_mains_classifier_prod.sh ingest-serial
```

**Or one wave (debug):**

```bash
python wave_runner.py ingest --wave w001 --from-plan --force
```

**Per-wave check:**

```bash
for w in w001 w002 w003 w004 w005 w006; do
  python wave_runner.py status --wave $w
done
```

| **GO** | **NO-GO** |
|--------|-----------|
| Each wave `working.parquet` exists; **~20,000 rows** (or plan `expected_rows`); ingest log shows secondary skips, not mass `missing_identity` | Any wave **0 rows**; `ingest` exit error; row count << 20k without documented CH shortfall |

**Overlap check (must be GO before classifier spend):**

```bash
python3 <<'PY'
from pathlib import Path
import pandas as pd
root = Path("waves")
seen = set()
bad = []
for w in ["w001","w002","w003","w004","w005","w006"]:
    p = root / w / "working.parquet"
    if not p.is_file():
        print(f"MISSING {p}")
        continue
    df = pd.read_parquet(p, columns=["question_id","version_id"])
    keys = set(zip(df.question_id.astype(str), df.version_id.astype(str)))
    overlap = seen & keys
    if overlap:
        bad.append((w, len(overlap)))
    seen |= keys
    print(f"{w}: {len(df):,} rows")
print(f"TOTAL UNIQUE: {len(seen):,}")
print("OVERLAP:", bad if bad else "none")
PY
```

| **GO** | **NO-GO** |
|--------|-----------|
| `OVERLAP: none`; total unique ≈ sum of rows (≈120k for 6 waves) | Any overlap between waves — **stop**; fix ingest plan/ingest |

**Director sign-off:** ☐ GO  ☐ NO-GO — total unique: _______________

---

## Phase 3 — Question images → GCS

Run **all waves** (parallel inside script):

```bash
./jee_mains_classifier_prod.sh images-classifier
```

**Images only (if you want classifier separate):**

```bash
for w in w001 w002 w003 w004 w005 w006; do
  python wave_runner.py images --wave $w &
done
wait
```

| **GO** | **NO-GO** |
|--------|-----------|
| `run_status` images **ok** or **skipped_all_ok**; most rows have `question_image_gcs_uri` starting with `gs://` | Large `dead_letter` `no_image_url`; images step **failed** |

Spot-check:

```bash
python3 <<'PY'
import pandas as pd
from pathlib import Path
w = "w001"
df = pd.read_parquet(Path("waves")/w/"working.parquet")
g = df["question_image_gcs_uri"].fillna("").astype(str).str.startswith("gs://").sum()
print(w, "rows", len(df), "gcs_uri", g, f"({100*g/len(df):.1f}%)")
PY
```

| **GO** | **NO-GO** |
|--------|-----------|
| **>95%** with `gs://` on spot-check wave | **<90%** — classifier will run blind on many rows |

**Director sign-off:** ☐ GO  ☐ NO-GO

---

## Phase 4 — Classifier (Vertex Gemini Batch)

### 4a — Submit tonight (recommended if you disconnect VPN / close laptop)

Use **tmux** so SSH drop doesn’t kill submit:

```bash
tmux new -s jee_clf
cd ~/Allie_Inline_Solution_Images/svg/svg_pipeline_prod
source ~/Allie_Inline_Solution_Images/.venv/bin/activate

for w in w001 w002 w003 w004 w005 w006; do
  echo "=== submit classifier $w ==="
  python wave_runner.py classifier --wave $w --no-poll
done
```

Detach: `Ctrl-b` then `d`

| **GO** | **NO-GO** |
|--------|-----------|
| Each wave logs JSONL / job submitted; `run_status` **submitted** or **dry_run** (not dry) | Vertex auth error; empty submit set with no explanation |

### 4b — Next session: merge results

When Vertex jobs are **SUCCEEDED**:

```bash
for w in w001 w002 w003 w004 w005 w006; do
  echo "=== merge classifier $w ==="
  python wave_runner.py classifier --wave $w --merge-only
done
```

### 4c — Or poll in one shot (instance stays up + tmux)

```bash
for w in w001 w002 w003 w004 w005 w006; do
  python wave_runner.py classifier --wave $w
done
```

**Status / Yes vs No counts:**

```bash
./jee_mains_classifier_prod.sh status
```

| **GO** | **NO-GO** |
|--------|-----------|
| `diagram_required` mostly **Yes** / **No**; `classifier_batch_status` **ok** on vast majority; **ERROR** small | **>5%** ERROR or blank `diagram_required`; merge failed; job FAILED in console |

**Aggregate classifier summary:**

```bash
python3 <<'PY'
import pandas as pd
from pathlib import Path
tot = yes = no = err = 0
for w in ["w001","w002","w003","w004","w005","w006"]:
    p = Path("waves")/w/"working.parquet"
    if not p.is_file():
        continue
    df = pd.read_parquet(p)
    d = df["diagram_required"].fillna("").astype(str).str.strip()
    tot += len(df)
    yes += d.str.lower().isin({"yes","y"}).sum()
    no += d.str.lower().isin({"no","n"}).sum()
    err += (~d.str.lower().isin({"yes","y","no","n"})).sum()
print(f"TOTAL {tot:,}  Yes {yes:,} ({100*yes/tot:.1f}%)  No {no:,} ({100*no/tot:.1f}%)  ERROR/blank {err:,}")
PY
```

| **GO** | **NO-GO** |
|--------|-----------|
| ERROR/blank **<3%**; Yes+No ≈ 100% of classified rows | ERROR high — fix merge / re-run failed rows with `--force` |

**Director sign-off (classifier complete):** ☐ GO  ☐ NO-GO  

| Metric | Your run |
|--------|----------|
| Total rows | |
| Yes (need diagram) | |
| No | |
| ERROR/blank | |

---

## Phase 5 — Not in this run (PCM / LMM)

Do **not** run until classifier sign-off is **GO**:

- `pcm-svg` → `materialize` → `placement` → `judge` → `retry` → `finalize` → `lmm`
- Delivery: `waves/w00N/Eng_final_image_*`

---

## Overnight / VPN notes

| Fact | Implication |
|------|-------------|
| Vertex Batch runs in **GCP** after submit | `--no-poll` + merge later works if laptop sleeps |
| **Ingest / plan** need ClickHouse | Run Phase 1–2 while **VPN is up** |
| **materialize** needs EC2 CPU | Not needed for classifier-only |
| SSH disconnect kills unpooled process | Use **tmux** or `--no-poll` |

---

## End-to-end pipeline (full prod, after classifier GO)

| Phase | Steps (`wave_runner.py`) | Canonical outputs per wave |
|-------|--------------------------|----------------------------|
| **Classifier campaign (now)** | `plan-ingest` → `ingest` → `images` → `classifier` | `working.parquet`, `run_status.csv`, `classifier_slim.csv`, batch under `batch_jobs/classifier/` |
| **PCM + diagrams** | `run` or `pcm-svg` → `materialize` → `placement` → `judge` → `retry` → `finalize` | `batch_jobs/*`, `images/` scratch, `output_final.parquet` |
| **Bio overlap** | `bio-image` … `bio-lmm` (if Bio in wave) | OpenAI under `batch_jobs/bio_image/` |
| **Delivery** | `lmm` → auto `Eng_final_image_*` | `output_final.csv`, `waves/w00N/Eng_final_image_*.csv` |

**Must keep on disk (not in git):**

- Repo root: `primary_duplicate_mapping.json` (ingest secondary skip).
- Per wave: `waves/<wave>/working.parquet` (+ `ingest_plan.json` once planned).
- `.env` with CH / Vertex / GCS credentials.

**Safe to delete / regenerate:**

- Ad-hoc compares (`w001_classifier_*.csv`), slide tables (`stream_wise_*.csv`), cost CSVs under `svg/`.
- CH audit exports in `svg_pipeline_prod/` (`primary_secondary_servable_audit.csv`, `servable_stream_counts*.csv`) — re-run `servable_*` / `summarize_primary_secondary_audit.py`.
- 1200 rehearsal duplicates: second copy of `GDS_1200_pipeline*.csv`, per-subject `final_image_*` under `output/` (rebuild with `export_delivery_from_output_final.py` from `output/output_final.csv`).
- Entire wave reset: `./jee_mains_classifier_prod.sh clean`.

```bash
# Optional one-shot cleanup (does not remove waves/)
./cleanup_optional_artifacts.sh
```

---

## Quick reference — all commands in order

```bash
cd ~/Allie_Inline_Solution_Images/svg/svg_pipeline_prod
source ~/Allie_Inline_Solution_Images/.venv/bin/activate

# 0 — optional
./jee_mains_classifier_prod.sh clean

# 1 — plan
./jee_mains_classifier_prod.sh plan-ingest

# 2 — ingest
./jee_mains_classifier_prod.sh ingest

# 2b — overlap check (run Python block from Phase 2 above)

# 3 — images
for w in w001 w002 w003 w004 w005 w006; do python wave_runner.py images --wave $w & done; wait

# 4 — classifier submit
for w in w001 w002 w003 w004 w005 w006; do python wave_runner.py classifier --wave $w --no-poll; done

# 4 — classifier merge (later)
for w in w001 w002 w003 w004 w005 w006; do python wave_runner.py classifier --wave $w --merge-only; done

# 5 — sign-off
./jee_mains_classifier_prod.sh status
```

---

## Final director sign-off (classifier campaign)

| Area | Good | Bad | Signed |
|------|------|-----|--------|
| Prerequisites | ☐ | ☐ | |
| Ingest plan | ☐ | ☐ | |
| Ingest + no overlap | ☐ | ☐ | |
| Images / GCS | ☐ | ☐ | |
| Classifier Yes/No | ☐ | ☐ | |
| **Release to PCM phase** | ☐ GO | ☐ HOLD | |

**HOLD reasons / actions:** _______________________________________________

**Approved by / date:** _______________________________________________
