# Handover — batch inline images (Gemini + OpenAI)

Audience: engineer taking over the **production runner**. This repo is the code that already runs end to end on the Allen EC2 host. It is **not** a rewrite.

## Read this first

| Order | File | Why |
|------:|------|-----|
| 1 | [README.md](README.md) | What the system is |
| 2 | This file | How to operate and where data lives |
| 3 | [docs/MODULE_MAP.md](docs/MODULE_MAP.md) | Which `.py` file owns which stage |
| 4 | [COMMANDS.md](COMMANDS.md) | Commands to type |
| 5 | [docs/reference/WAVE_RUNNER_SPEC.md](docs/reference/WAVE_RUNNER_SPEC.md) | Stage contract, GCS names, skip-if-ok |

Entry point: `python pipeline/cli/wave_runner.py <step> --wave w001`.

## What “done” looks like

A wave directory contains `working.parquet`. After LMM, delivery text is `llm_solution_text_with_images` (markdown images on the Allen CDN) plus an Eng_final parquet. `wave-sanity` is the gate before that parquet is treated as shippable.

The pipeline does **not** author the solution. ClickHouse already has the bot solution. This job decides whether a diagram is required, generates it, places it, judges it, and publishes the image.

## Layout

Code is under `pipeline/`, split by job (`cli`, `ingest`, `generate`, `publish`, `runtime`, `sanity_checks_in_each_WAVE`). Stage modules still import each other by file name. `pipeline/repo_root.py` adds those folders to `sys.path`. `PROD_ROOT` stays this checkout, so `.env` is still `PROD_ROOT.parent.parent / ".env"` and `Waves_*` stay beside `pipeline/`, not inside it. Details: [docs/LAYOUT.md](docs/LAYOUT.md). File list: [docs/MODULE_MAP.md](docs/MODULE_MAP.md).

| Path | Role |
|------|------|
| `pipeline/cli/wave_runner.py` | CLI |
| `pipeline/ingest`, `generate`, `publish`, `runtime` | Libraries (see module map) |
| `pipeline/sanity_checks_in_each_WAVE/` | Post-LMM gate |
| `tests/` | `python pipeline/cli/run_tests.py` |
| `docs/` | Ops layout + historical runbooks |
| `primary_duplicate_mapping.json` | ~5 MB identity map; required at ingest to drop secondary duplicates |
| `.env.example` | Variable names only |

## Not in this git tree

| Thing | Where it actually is |
|-------|----------------------|
| Secrets | `~/Allie_Inline_Solution_Images/.env` on the host (ClickHouse, OpenAI, Vertex project, LMM token). Never commit. |
| Wave state | `../svg_pipeline_prod/Waves_*_20261130/wNNN/` (`working.parquet`, batch JSONL, checkpoints). Tens of GB. |
| Batch blobs | GCS bucket from `VERTEX` / `wave_campaign.CAMPAIGN_GCS_ROOT` |
| Shipped parquets | S3 `ap-south-1-prod-doubts-llm-solutions-cache` (campaign prefixes) |
| One-off audits, RAG scripts, extra repairs | Still under `../svg_pipeline_prod/` and its `scripts/`. Left out so this repo is the runner only. |

`wave_campaign.py` sets `PROD_ROOT` to **this directory**. On the current host, live `Waves_*` folders sit next door under `svg_pipeline_prod`. To run this checkout against existing waves, either:

- symlink each `Waves_*` directory into this folder, or
- run from `svg_pipeline_prod` (same code, data already there).

Do not copy wave parquets into git.

## Products

Set `SVG_PIPELINE_PRODUCT` or `--product`. Disk folder and GCS root are in `wave_campaign.py` (`CAMPAIGN_DIRS`, `CAMPAIGN_GCS_ROOT`). Subject filter is in `subject_map.py`.

| Product | Wave directory | Subjects kept |
|---------|----------------|---------------|
| `jee_mains` | `Waves_Jee_Mains_20261130` | Physics, Chemistry, Maths |
| `pre_medical` | `Waves_Pre_Medical_20261130` | Physics, Chemistry |
| `pncf` | `Waves_Pncf_20261130` | Physics, Chemistry, Maths |
| `pre_medical_bio` | `Waves_Pre_Medical_Bio_20261130` | Biology |
| `pncf_bio_20261130` | `Waves_Pncf_Bio_20261130` | Biology |

ClickHouse stream is per campaign (`STREAM_JEE_MAINS`, `STREAM_PRE_MEDICAL`, `STREAM_PRE_NURTURE`, …), stored in that product’s `ingest_plan.json` on the host — not hardcoded for every product in this repo.

## Bring-up

```bash
cd ~/Allie_Inline_Solution_Images/svg/Batch_Svg_inline_Images_Gemini_Open_ai
sudo apt-get install -y fonts-noto-core fonts-dejavu-core
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
playwright install chromium
# secrets stay in the parent .env; chmod 600
python pipeline/cli/run_tests.py
```

A full wave (needs VPN, ADC, keys, and a wave directory):

```bash
export SVG_PIPELINE_PRODUCT=pre_medical
python pipeline/cli/wave_runner.py run --wave w001 --limit 20000
python pipeline/cli/wave_runner.py lmm --wave w001
python pipeline/cli/wave_runner.py wave-sanity --wave w001
```

## Tests

`python pipeline/cli/run_tests.py` is the suite (~197 tests). As of the last run on this host the suite was **not fully green** (a handful of failures/errors in delivery/sanity cases). Treat a red run as known until those cases are fixed; do not assume CI is clean.

## Publishing

Safe to publish: this tree, `.env.example`, `requirements.txt`, docs.

Do not publish: `.env`, `Waves_*`, `.venv`, `logs/`, parquet, `__pycache__`, `tests/results/`. Those are listed in `.gitignore`. Confirm `.env.example` is **not** ignored (the ignore rule is `.env` and `.env.*` with an exception for the example file).
