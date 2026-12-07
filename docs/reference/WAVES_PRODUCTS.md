# Products

Source of truth in code: `wave_campaign.py` (`CAMPAIGN_DIRS`, `CAMPAIGN_GCS_ROOT`) and `subject_map.py` (`PRODUCT_SERVED_SUBJECTS`).

Set the product with `--product` or `SVG_PIPELINE_PRODUCT`. Wave folders are created **next to** `wave_runner.py` (`PROD_ROOT`). On the current host the live copies of those folders are under `../svg_pipeline_prod/`.

| Product | Directory | Subjects kept | Typical ClickHouse `stream` |
|---------|-----------|---------------|------------------------------|
| `jee_mains` | `Waves_Jee_Mains_20261130` | Physics, Chemistry, Maths | `STREAM_JEE_MAINS` |
| `pre_medical` | `Waves_Pre_Medical_20261130` | Physics, Chemistry | `STREAM_PRE_MEDICAL` |
| `pncf` | `Waves_Pncf_20261130` | Physics, Chemistry, Maths | `STREAM_PRE_NURTURE` |
| `pre_medical_bio` | `Waves_Pre_Medical_Bio_20261130` | Biology | `STREAM_PRE_MEDICAL` |
| `pncf_bio_20261130` | `Waves_Pncf_Bio_20261130` | Biology | `STREAM_PRE_NURTURE` |
| `pncf_bio` | `waves_pncf_bio` | Biology | confirm in that campaign’s `ingest_plan.json` |
| `trial_pre_medical_bio` | `waves_trial_pre_medical_bio` | Biology | `STREAM_PRE_MEDICAL` |

GCS prefix for a wave is `CAMPAIGN_GCS_ROOT[product]/{wave_id}/` inside the batch bucket. Override only with `BATCH_GCS_CAMPAIGN_ROOT` when it still matches the same product (the runner rejects a stale export from another campaign).

The stream string is **not** implied by the product name alone. `plan-ingest` / `ingest_plan.json` on the wave root stores it.
