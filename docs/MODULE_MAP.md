# Module map

Python stays at the repository root so `import batch_stages` keeps working. Grouped by job, not by folder.

## Orchestration

| Module | Job |
|--------|-----|
| `pipeline/cli/wave_runner.py` | CLI. `run` walks stages; every other command is one stage. |
| `wave_campaign.py` | `--product` → `Waves_*` directory and GCS prefix. |
| `wave_io.py` | `working.parquet`, heartbeat, dead letter, wave paths. |
| `wave_health.py` | Retry-track status used by `status`. |
| `skip_ok.py` | Skip a row when that stage already succeeded. |
| `wave_board.py` | Streamlit board. |
| `board_batch_poll.py` / `batch_live.py` | Live batch counters for the board. |
| `campaign_status_board.py` | Campaign rollup used by the board. |

## Ingest

| Module | Job |
|--------|-----|
| `bot_agent_clickhouse.py` | Servable SQL against `bot_agent_qb_question_solutions FINAL`. |
| `clickhouse_client.py` | Client from `.env`. |
| `clickhouse_subject.py` | Subject predicate in SQL. |
| `ch_row_unpack.py` | Unpack bot JSON into solution text and subject. |
| `gds_schema.py` | Column names, identity, subject filter after fetch. |
| `subject_map.py` | Canonical subject and which subjects a product keeps. |
| `ingest_gates.py` | Drop empty solution, ignored subject, secondary ids, existing LMM URLs. |
| `ingest_wave_plan.py` | `plan-ingest` cursors (`after_id` per wave). |
| `ingest_chain_verify.py` | `verify-ingest`. |
| `duplicate_mapping.py` | Loads `primary_duplicate_mapping.json`. |
| `download_question_images.py` | Question image → GCS. |
| `cohort_ingest.py` | Ingest a fixed parquet of ids (not the default `run` path). |

## Diagram generation

| Module | Job |
|--------|-----|
| `batch_stages.py` | Build and merge classifier, SVG, placement, judge, materialize. |
| `prompt_store.py` | System prompts. |
| `diagram_classifier.py` | Parse classifier Yes/No. |
| `gemini_client.py` | Vertex / Gemini client. |
| `vertex_batch.py` | Vertex batch submit, poll, GCS JSONL. |
| `openai_image_batch.py` | Biology PNG batch. |
| `bio_background.py` | Optional overlapping bio send during `run`. |
| `svg_autofix.py` | Small SVG repairs before render. |
| `solution_png_export.py` | Playwright (then PyMuPDF fallback) SVG → PNG. |
| `solution_placement.py` | Insert `<diagram_N>` into solution prose. |
| `judge_parse.py` | Parse judge JSON; salvage. |
| `jsonl_pack.py` | Batch JSONL packing and vendor-fail notes. |
| `usage_log.py` | Token / cost notes per wave. |

## Publish

| Module | Job |
|--------|-----|
| `lmm_uploader.py` | Upload PNG to Allen LMM; write CDN URLs. |
| `lmm_diagram2.py` | Second diagram slot when the solution asks for two. |
| `wave_delivery_export.py` | Eng_final parquet and markdown images. |
| `complete_eng_final_export.py` | `complete-eng-final`. |
| `secondary_duplicate_delivery.py` | Copy a primary’s published solution onto secondary ids. |
| `identity_exports.py` | Completed / rejected identity lists. |
| `pipeline_failure_export.py` | Rows that never became working. |
| `repair_diagram_placeholder_delivery.py` | `repair-diagram-delivery`. |
| `placement_placeholder_audit.py` / `placement_prose_audit.py` | Audits run after placement. |

## Gate

`sanity_checks_in_each_WAVE/` — `wave-sanity`. Catalog: `sanity_checks_in_each_WAVE/CHECK_CATALOG.md`.

## Housekeeping

| Module | Job |
|--------|-----|
| `prune_wave_folder.py` | Drop regenerable files inside a wave directory. |
| `pipeline_metrics.py` | Optional metric frame for the board. |
| `run_tests.py` | Unittest runner. |
