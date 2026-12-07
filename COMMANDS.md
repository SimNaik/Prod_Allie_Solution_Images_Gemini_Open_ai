# Commands to run — Batch SVG inline images

Paths assume this repo folder and parent `.env`:

```text
PIPELINE=~/Allie_Inline_Solution_Images/svg/Batch_Svg_inline_Images_Gemini_Open_ai
ENV=~/Allie_Inline_Solution_Images/.env
```

On the **production EC2 host**, wave data usually lives under `../svg_pipeline_prod/Waves_*`. Set `SVG_PIPELINE_PRODUCT` so `wave_campaign.py` points at those directories (or symlink `Waves_*` into this folder).

For every new shell / tmux session:

```bash
tmux attach -t svgprod || tmux new -s svgprod
cd ~/Allie_Inline_Solution_Images/svg/Batch_Svg_inline_Images_Gemini_Open_ai
source .venv/bin/activate
set -a && source ~/Allie_Inline_Solution_Images/.env && set +a
export SVG_PIPELINE_PRODUCT=pre_medical   # or jee_mains, pre_medical_bio, pncf, …
unset GOOGLE_APPLICATION_CREDENTIALS      # use user ADC; or export SA JSON path instead
```

Vertex with a service account JSON:

```bash
export GOOGLE_APPLICATION_CREDENTIALS=~/secrets/vertex-sa.json
```

---

## One-time setup

```bash
cd ~/Allie_Inline_Solution_Images/svg/Batch_Svg_inline_Images_Gemini_Open_ai
sudo apt-get update
sudo apt-get install -y fonts-noto-core fonts-dejavu-core
python3 -m venv .venv
source .venv/bin/activate
pip install -U pip
pip install -r requirements.txt
playwright install chromium
python pipeline/cli/run_tests.py
```

---

## Check wave / plan ingest

```bash
python pipeline/cli/wave_runner.py status --wave w001
python pipeline/cli/wave_runner.py plan-ingest --wave w001 --waves w001,w002 --stream STREAM_PRE_MEDICAL --limit 20000
python pipeline/cli/wave_runner.py verify-ingest --wave w001
```

---

## Full pipeline — one command (typical prod)

Runs ingest through finalize (and overlap rules per product); does **not** include LMM publish.

```bash
python pipeline/cli/wave_runner.py run --wave w001 --limit 20000
```

After `run` succeeds:

```bash
python pipeline/cli/wave_runner.py lmm --wave w001
python pipeline/cli/wave_runner.py wave-sanity --wave w001
```

Biology-only product (stages on bio track only):

```bash
python pipeline/cli/wave_runner.py bio --wave w001 --from bio-placement --to bio-lmm
```

---

## Step-by-step (first wave or debugging)

| Step | Command |
|------|---------|
| Ingest from ClickHouse | `python pipeline/cli/wave_runner.py ingest --wave w001 --limit 1000` |
| Question images → GCS | `python pipeline/cli/wave_runner.py images --wave w001` |
| Classifier dry-run (no Vertex charge) | `python pipeline/cli/wave_runner.py classifier --wave w001 --dry-run` |
| Classifier batch | `python pipeline/cli/wave_runner.py classifier --wave w001` |
| PCM SVG batch (Gemini) | `python pipeline/cli/wave_runner.py pcm-svg --wave w001` |
| Bio image batch (OpenAI) | `python pipeline/cli/wave_runner.py bio-image --wave w001` |
| SVG → PNG + diagram GCS | `python pipeline/cli/wave_runner.py materialize --wave w001` |
| Placement | `python pipeline/cli/wave_runner.py placement --wave w001` |
| Judge | `python pipeline/cli/wave_runner.py judge --wave w001` |
| Retry failed judge | `python pipeline/cli/wave_runner.py retry --wave w001` |
| Salvage bad judge JSON | `python pipeline/cli/wave_runner.py salvage-judge --wave w001` |
| Finalize working | `python pipeline/cli/wave_runner.py finalize --wave w001` |
| LMM publish (prod CDN) | `python pipeline/cli/wave_runner.py lmm --wave w001` |
| Pre-handoff checks | `python pipeline/cli/wave_runner.py wave-sanity --wave w001` |

Re-run classifier only when status shows pending work (avoid duplicate Vertex jobs).

---

## Eng_final / delivery

```bash
python pipeline/cli/wave_runner.py complete-eng-final --wave w001
python pipeline/cli/wave_runner.py eng-final-secondary-copy --wave w001
python pipeline/cli/wave_runner.py lmm-diagram2 --wave w001          # extra diagram slots when configured
python pipeline/cli/wave_runner.py repair-diagram-delivery --wave w001
```

---

## Cohort parquet ingest (fixed ID list)

```bash
python pipeline/ingest/cohort_ingest.py --wave w001 --cohort-parquet /path/to/cohort.parquet --stream STREAM_PRE_MEDICAL
```

---

## Monitor

```bash
streamlit run pipeline/cli/wave_board.py --server.address 0.0.0.0 --server.port 8501
```

---

## Hygiene (disk)

```bash
bash cleanup_optional_artifacts.sh
SVG_PIPELINE_PRODUCT=jee_mains python pipeline/cli/prune_wave_folder.py --apply --waves w003
```

---

## Tests

```bash
python pipeline/cli/run_tests.py
```

---

## Identity and paging

- Row key: `{question_id}__{version_id}`
- Next wave ingest cursor: `--after-id 'QID__VID'` or `ingest_plan.json` from `plan-ingest`

Detailed narrative and edge cases: [docs/reference/WAVE_COMMANDS.md](docs/reference/WAVE_COMMANDS.md) (some paths still say `svg_pipeline_prod` — use this folder).

Contract (GCS paths, skip-if-ok): [docs/reference/WAVE_RUNNER_SPEC.md](docs/reference/WAVE_RUNNER_SPEC.md).