# Allie Inline Batch Image Pipeline — production layout

## What lives here

| Area | Purpose |
|------|---------|
| `wave_runner.py` | CLI orchestrator (ingest → LMM) |
| `batch_stages.py`, `vertex_batch.py`, `openai_image_batch.py` | Gemini + OpenAI batch I/O |
| `lmm_uploader.py`, `wave_delivery_export.py` | Allen LMM publish + Eng_final |
| `wave_campaign.py` | Product → `Waves_*` directory + GCS root |
| `sanity_checks_in_each_WAVE/` | Pre-prod gate after LMM |
| `tests/` | `python pipeline/cli/run_tests.py` |
| `Waves_{Product}_*/wNNN/` | Live wave state on prod host (`working.parquet`, `batch_jobs/`, checkpoints) — **not in this lean folder** |
| `../svg_pipeline_prod/scripts/` | Cohort utilities, S3 upload, repairs (omitted here) |

## Configuration

- Secrets: `../../.env` (repo parent); template: `.env.example`
- Product: `--product` or `SVG_PIPELINE_PRODUCT` (`jee_mains`, `pre_medical`, `pncf`, `pre_medical_bio`, `pncf_bio_20261130`, …)
- Contract: `docs/reference/WAVE_RUNNER_SPEC.md`, operations: `docs/reference/WAVE_COMMANDS.md`

## Hygiene

```bash
source .venv/bin/activate
bash cleanup_optional_artifacts.sh          # root audit CSV churn
SVG_PIPELINE_PRODUCT=jee_mains python prune_wave_folder.py --apply   # all waves of product
SVG_PIPELINE_PRODUCT=jee_mains python prune_wave_folder.py --apply --waves w003
python prune_wave_folder.py --apply --aggressive --waves w003   # + drop batch_jobs/images (GCS is truth)
```

Logs: `logs/*.jsonl` (runtime). Campaign data is **not** in git — S3 handoff + GCS.

## Shareable code copies

| Folder | Notes |
|--------|--------|
| `../Batch_Svg_inline_Images_Gemini_Open_ai/` | This lean tree (core runner only) |
| `../Allie_Image_solution_bio_pcm_cohort_1_2_batch_pipeline/` | Git handoff with audits + `scripts/` |

## Runbooks (historical / campaign-specific)

See `docs/runbooks/`.