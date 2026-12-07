<<<<<<< HEAD
# Prod_Allie_Solution_Images_Gemini_Open_ai
Svg image generation  in batch pipeline 
=======
# Batch inline images (Gemini + OpenAI)

Production runner that adds **inline diagrams** to servable bot solutions and publishes them on the Allen CDN.

The solution text already exists in ClickHouse. This pipeline classifies whether a diagram is needed, generates it (Gemini SVG for PCM, OpenAI PNG for Biology), places it, judges it, and uploads it.

**Start here if you are taking this over:** [HANDOVER.md](HANDOVER.md).

## Pipeline

```text
ClickHouse  →  ingest  →  question images
    →  classifier (Gemini batch)
    →  PCM: Gemini SVG    |    Biology: OpenAI PNG
    →  materialize (SVG → PNG)  →  placement  →  judge
    →  LMM upload  →  wave-sanity  →  Eng_final parquet
```

One wave: `python pipeline/cli/wave_runner.py run --wave w001` then `lmm` then `wave-sanity`. Commands: [COMMANDS.md](COMMANDS.md).

Row id: `{question_id}__{version_id}`.

## Repository layout

| Path | What it is |
|------|------------|
| `pipeline/cli/` | `wave_runner.py`, Streamlit board, tests runner, prune |
| `pipeline/ingest/` | ClickHouse, gates, cohort ingest |
| `pipeline/generate/` | Gemini batch, OpenAI images, SVG render, judge |
| `pipeline/publish/` | LMM upload and Eng_final |
| `pipeline/runtime/` | Wave folders, parquet I/O, skip-if-ok |
| `pipeline/sanity_checks_in_each_WAVE/` | Gate before a wave is treated as shipped |
| `tests/` | `python pipeline/cli/run_tests.py` |
| `docs/reference/` | Stage contract and the long command reference. |
| `docs/runbooks/` | Campaign notes from the runs already done. |
| `primary_duplicate_mapping.json` | Required at ingest (secondary ids to skip). About 5 MB. |
| `.env.example` | Names of secrets. Real values stay in the parent `.env`, not in git. |

Wave parquet trees (`Waves_*`) are **not** in this repo. They live on the host under `../svg_pipeline_prod/` and in GCS / S3. See [HANDOVER.md](HANDOVER.md).

## Setup

```bash
cd ~/Allie_Inline_Solution_Images/svg/Batch_Svg_inline_Images_Gemini_Open_ai
sudo apt-get install -y fonts-noto-core fonts-dejavu-core
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
playwright install chromium
python pipeline/cli/run_tests.py
```

Copy `.env.example` as a checklist. On the Allen host the filled file is `~/Allie_Inline_Solution_Images/.env`.

## Docs

| Doc | Use |
|-----|-----|
| [HANDOVER.md](HANDOVER.md) | What a new owner needs: data locations, products, known test gap |
| [COMMANDS.md](COMMANDS.md) | Commands to run |
| [docs/MODULE_MAP.md](docs/MODULE_MAP.md) | File → responsibility |
| [docs/reference/WAVE_RUNNER_SPEC.md](docs/reference/WAVE_RUNNER_SPEC.md) | Stage contract, skip-if-ok, GCS names |
| [docs/reference/WAVE_COMMANDS.md](docs/reference/WAVE_COMMANDS.md) | Longer operator notes |
| [docs/reference/WAVES_PRODUCTS.md](docs/reference/WAVES_PRODUCTS.md) | Product → folder → subjects |
| [docs/PRODUCTION.md](docs/PRODUCTION.md) | Disk hygiene |
>>>>>>> ecf7c8c (Add the production batch inline image runner for Gemini and OpenAI.)
