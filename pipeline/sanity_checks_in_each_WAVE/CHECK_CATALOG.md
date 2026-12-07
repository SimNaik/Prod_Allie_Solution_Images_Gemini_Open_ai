# Sanity check catalog

Severity in reports: **error** (fail gate) · **warn** · **info**

## Eng_final file (`wave_sanity.py`)

| Code | Severity | Description |
|------|----------|-------------|
| `eng_final_empty` | error | Zero rows |
| `eng_final_schema` | error | Missing delivery columns |
| `duplicate_identity` | error | Duplicate question_id + version_id |
| `diagram_placeholder_in_delivery` | error | Placeholder token in llm_solution_text_with_images |
| `no_lmm_url_in_solution` | error | No lmm-bucket URL in solution |
| `inline_image_content_ids_invalid_json` | error | Bad JSON map |
| `inline_map_url_mismatch` | error | Map keys/URLs ≠ solution URLs |
| `inline_lmm_url_malformed_suffix` | error | Glued prose after `original.png` in inline map (e.g. `pngBecause`) |
| `inline_map_markdown_url_mismatch` | error | Inline map URLs ≠ `![](...)` URLs in `llm_solution_text_with_images` |
| `missing_working_parquet` | error | No working.parquet |
| `missing_eng_final` | error | No Eng_final_image_*.csv |
| `eng_final_filename_row_count` | error | Filename count ≠ rows |
| `eng_final_csv_parquet_mismatch` | error | CSV vs parquet length |
| `eng_final_parquet_missing` | warn | No sibling parquet |
| `lmm_checkpoint_failures` | warn | Checkpoint upload failures |
| `lmm_run_partial` | warn | run_status LMM partial |

## Working reconciliation (`wave_sanity.py`)

| Code | Severity | Description |
|------|----------|-------------|
| `lmm_ok_missing_from_eng_final` | error | Eligible row missing from Eng_final |
| `eng_final_extra_rows` | warn | Eng_final row not in verified+LMM-ok set |
| `multi_diagram_incomplete_lmm` | warn | 2+ diagrams but URLs/placeholders incomplete |

## Classifier / placement / stream (`classifier_eng_checks.py`)

| Code | Severity | Description |
|------|----------|-------------|
| `missing_classifier_baseline` | error | No classifier slim / working baseline |
| `eng_final_id_not_in_classifier` | warn | No baseline row for identity |
| `solution_text_mismatch_vs_classifier` | error | Prose ≠ classifier baseline column (normalized, URLs stripped) |
| `bot_solution_prose_changed_in_delivery` | error | Eng_final prose ≠ working `bot_response_solution` (URLs/images stripped) |
| `bot_solution_prose_unchanged_ok` | info | Bot vs delivery prose match for checked rows |
| `bot_solution_prose_check_skipped` | warn | No `bot_response_solution` on working |
| `placement_placeholder_missing_url` | error | Placeholder not replaced / too few URLs |
| `placement_url_count_mismatch` | error | # URLs ≠ # placement placeholders |
| `placement_delivery_template_mismatch` | error | Structure ≠ placement template |
| `delivery_url_without_placement_placeholder` | warn | Eng_final URL but placement has neither placeholder nor LMM URL (suspicious only) |
| `stream_mismatch_vs_classifier` | error | stream column ≠ baseline |
| `eng_final_filename_stream_mismatch` | error | Filename stream ≠ column |

## Coverage (`coverage_checks.py`)

| Code | Severity | Description |
|------|----------|-------------|
| `missing_completed_identities` | warn | No completed_identities.csv |
| `completed_identities_missing_from_eng_final` | error | Completed list ⊄ Eng_final |
| `eng_final_missing_from_completed_identities` | warn | Eng_final ⊄ completed list |
| `completed_identities_eng_final_match` | info | Sets match |
| `filter_rejected_in_eng_final` | error | Ingest reject appeared in Eng_final |
| `eng_final_ineligible_row` | error | Not verified + Pass + LMM ok |
| `eligible_row_missing_from_eng_final` | error | Eligible row not exported |
| `ingest_plan_invalid_json` | warn | Bad ingest_plan.json |
| `eng_final_exceeds_ingest_plan` | warn | Rows > expected_rows |
| `eng_final_below_ingest_plan` | warn | Rows << expected_rows |

## LMM delivery (`lmm_delivery_checks.py`)

| Code | Severity | Description |
|------|----------|-------------|
| `lmm_url_not_allowlisted` | error | Non–lmm-bucket http URL |
| `content_id_url_uuid_mismatch` | error | content_id ≠ URL path UUID |
| `duplicate_lmm_url_across_rows` | warn | Same PNG URL on multiple rows **not** explained by duplicate-mapping secondary copy from primary |
| `missing_material_id_on_shipped_row` | warn | No material_id on join |
| `solution_final_drift_from_eng_final` | error | solution_final ≠ delivery template |
| `uploaded_png_only` | warn | SVG secondary failed |
| `bare_lmm_url_not_markdown` | warn | Bare URL not ![](…) |

## Content quality (`content_quality_checks.py`)

| Code | Severity | Description |
|------|----------|-------------|
| `placement_changed_bot_prose` | warn | Placement edited bot prose |
| `duplicate_placeholder_index` | error | Two <diagram_1> etc. |
| `diagram_or_url_order_issue` | warn | URL/placeholder order |
| `diagram_not_required_but_has_lmm_url` | error | diagram_required No but URL present |
| `solution_length_outlier` | warn | Length vs median |
| `latex_markup_heuristic` | warn | Unbalanced $ or \\begin |

## Security (`security_checks.py`)

| Code | Severity | Description |
|------|----------|-------------|
| `suspicious_non_lmm_url_in_delivery` | error | Presigned / QC S3 in solution |
| `possible_secret_in_delivery` | error | Token-like pattern in text |

## Metadata (`metadata_checks.py`)

| Code | Severity | Description |
|------|----------|-------------|
| `eng_final_filename_wave_mismatch` | error | Filename missing wave id |
| `eng_final_multiple_streams` | error | Mixed streams in one file |
| `eng_final_filename_stream_mismatch` | error | Filename vs column stream |

## Artifacts (`artifact_checks.py`)

| Code | Severity | Description |
|------|----------|-------------|
| `shipped_row_missing_diagram_artifact` | warn | No PCM/bio path on join |
| `pcm_gs_uri_unexpected_path` | info | gs:// path pattern |

## Stats (`stats_summary.py`)

| Code | Severity | Description |
|------|----------|-------------|
| `wave_stats_summary` | info | Numeric summary in report.stats |
| `eng_final_row_count_drop` | warn | vs previous Eng_final in folder |

## HTTP (`http_checks.py`)

| Code | Severity | Description |
|------|----------|-------------|
| `http_head_sample_ok` | info | Sample HEAD ok |
| `http_head_sample_failed` | warn | Sample HEAD failed |

## Extended / hygiene (`extended_checks.py`)

| Code | Severity | Description |
|------|----------|-------------|
| `multiple_eng_final_stamps_in_wave` | warn | More than one Eng_final CSV stamp in wave folder |
| `duplicate_lmm_url_within_row` | error | Same LMM URL twice in one solution |
| `duplicate_content_id_within_row` | error | Duplicate content_id in inline map |
| `pcm_paths_placeholder_count_mismatch` | error | pcm_diagram_paths count ≠ placeholders or LMM URLs in delivery text (post-LMM) |
| `missing_placement_placeholder_for_diagram_count` | error | Fewer diagram slots than PNG path count (counts LMM URLs after upload) |
| `eng_final_not_in_lmm_publish` | warn | Eng_final row missing from lmm_publish LMM-ok set |
| `lmm_publish_row_count_differs_from_eng_final` | info | Key count drift publish vs Eng_final |
| `shipped_row_missing_vtag_in_working` | warn | Empty vtag_id on working join |
| `shipped_subject_track_mix` | info | PCM vs biology counts on shipped rows |
| `placement_fallback_rate` | info | Fallback rate below threshold |
| `placement_fallback_rate_high` | warn | High placement fallback rate |
| `csv_parquet_identity_column_mismatch` | error | CSV vs parquet row count on id columns |
| `csv_parquet_content_digest_mismatch` | error | CSV vs parquet digest mismatch |
| `csv_parquet_content_digest_ok` | info | CSV/parquet id columns match |
| `retry_png_without_svg_retry` | warn | Retry PNG paths without svg_code_retry |
| `nul_byte_in_delivery_text` | error | NUL in solution text |
| `markdown_image_anomaly` | warn | Unusual markdown image marker count |
| `working_parquet_newer_than_eng_final` | warn | Re-export suggested (lmm-report) |

## Cross-wave (`campaign_cross_wave.py`)

## Secondary duplicate mapping (`secondary_duplicate_checks.py`)

| Code | Severity | Description |
|------|----------|-------------|
| `secondary_duplicate_delivery_ok` | info | Secondary Eng_final matches primary delivery |
| `secondary_duplicate_primary_not_shipped` | warn | Primary not in Eng_final (expected skip) |
| `secondary_duplicate_missing_from_eng_final` | error* | Primary shipped but secondary missing from Eng_final |
| `secondary_duplicate_solution_mismatch` | error | Secondary solution ≠ primary |
| `secondary_working_backfill_ok` | info | Secondary row in working matches primary |
| `secondary_missing_from_working` | error* | Primary shipped but secondary missing from working |
| `secondary_working_metadata_or_solution_mismatch` | error | Bad `duplicate_mapping_role` / solution on secondary |

\*After `secondary_duplicate_copy_report.json` exists, severity is **error** for missing Eng_final rows.

Not run by default per wave. See README.

| Output field | Meaning |
|--------------|---------|
| `identities.duplicate_identity_groups` | Same Q+V in multiple waves’ latest Eng_final |
| `lmm_urls.duplicate_url_groups` | Same LMM URL on different Q+V across waves |

## Not automated (by design)

- Re-run judge / materialize / Playwright
- Byte-identical classifier_slim vs working (use prose + placement checks instead)
- Full campaign row sum vs ingest (use per-wave + cross-wave script)
