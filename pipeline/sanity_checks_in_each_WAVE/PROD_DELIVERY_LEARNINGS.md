# Production delivery learnings (JEE Mains w001–w015)

Use this as the **pre-handoff checklist** for the next stream. Per-step pipeline sanity is necessary but **not sufficient** — several failure modes only appear after LMM export, partial repairs, or cross-file merges.

## What went wrong (and why step sanity missed it)

| Issue | Symptom | Root cause | Prevention |
|--------|---------|------------|------------|
| **Lead-in glue** | `original.pngBecause` in `inline_image_content_ids`; prose sometimes `![](url) Because` | Placement `<diagram_1>Because` → bare URL regex swallowed the next word; **partial repair** fixed prose/working but not inline JSON | Export: `sanitize_lmm_cdn_url` + inline map built from **markdown** delivery text. Gate: `inline_lmm_url_malformed_suffix`, `inline_map_markdown_url_mismatch` |
| **Diagram placeholder / missing LMM URL** | `<diagram_n>` or zero URLs in Eng_final | URL injection not run or failed on subset | Campaign repair + `eng_rows_with_diagram_placeholder` / `no_lmm_url_in_solution` (re-run **after** repairs) |
| **Triple diagram (PCM)** | 3 PNGs, 2 LMM slots | Product code assumed max 2 diagrams | `lmm_diagram3_*` path for 3-slot rows; audit before ship |
| **Secondary duplicate mismatch** | Eng_final prose ≠ primary for same identity | Secondary copy never applied or slow full-wave copy | Prefer **delete** bad secondaries (`delete_secondary_mismatch_rows.py`) or scoped copy; re-run `secondary_duplicate_delivery` check |
| **Stale sanity CSVs** | Old errors in `w*_wave_sanity.csv` after fixes | Sanity not re-run post-repair | **Always** `wave-sanity` after any Eng_final/working patch |
| **Stale bundle** | `all_waves_parquet` ≠ latest wave Eng_final | Copy once, then more fixes | Re-copy or rebuild `Final_eng_*` from latest parquets; verify with audit script |
| **CSV vs parquet drift** | Line count on CSV misleading; row edits in one format only | Multiline fields; manual patch | Patch **both** `.csv` and `.parquet`; `check_csv_parquet_delivery_sample_hash` |
| **Placement rewrote prose** | `<diagram_1>Because` glue; judge sees different text than bot | Placement model edited wording, not only inserted slots | **After placement, before judge:** `placement_prose_drift.csv` (auto from `wave_runner placement`); wave-sanity `placement_changed_bot_prose` |
| **Secondary ≠ primary** | `secondary_duplicate_solution_mismatch` | `eng-final-secondary-copy` skipped, partial, or stale Eng_final | See **Primary / secondary** section below |

## Mid-pipeline: after placement, before judge

Placement must only add canonical `<diagram_n>` tokens (and spacing). When it **rewrites** bot prose, later steps glue URLs, fail template checks, or pass judge on wrong text.

**Automatic (end of `python wave_runner.py placement --wave wNNN`):**

| Artifact | Meaning |
|----------|---------|
| `placement_placeholder_issues.csv` | Bad/missing `<diagram_n>` on diagram-yes rows |
| `placement_prose_drift.csv` | `solution_with_image` prose ≠ `bot_response_solution` (slots/URLs stripped) |

**Manual:**

```bash
python placement_placeholder_audit.py --wave wNNN
python placement_prose_audit.py --wave wNNN   # exit 1 if any drift rows
```

**Review drift rows before judge** — especially glued lead-in (`<diagram_1>Word` with no space). End-of-wave gate: `placement_changed_bot_prose` (warn) and `placement_delivery_template_mismatch` (error on Eng_final).

Do **not** treat “placement ok” in batch status alone as prose-safe.

## Primary / secondary duplicate mapping

Secondaries share a **primary_key** (`question_id::version_id` of the canonical row). Delivery must be a **byte-identical copy** of the primary’s `llm_solution_text_with_images` + `inline_image_content_ids` (see `solution_fingerprint`).

### Intended workflow

1. **Ingest** — `duplicate_mapping_role` / `secondary_mapping_skipped.csv` lists secondaries that should ship as copies.
2. **Primary path** — primary row runs PCM → placement → judge → LMM → Eng_final export as usual.
3. **After LMM on the wave** (primary exports exist):

   ```bash
   python wave_runner.py eng-final-secondary-copy --wave wNNN --dry-run
   python wave_runner.py eng-final-secondary-copy --wave wNNN
   ```

   Writes `secondary_duplicate_copy_report.json` when applied.

4. **Wave sanity** (must pass for shipped secondaries):

   - `secondary_duplicate_solution_mismatch` — **error**
   - `secondary_duplicate_missing_from_eng_final` — **error** if copy report exists
   - `secondary_working_metadata_or_solution_mismatch` — working backfill vs primary
   - `duplicate_lmm_url_across_rows` — often **expected** when secondaries copy the same PNG URL (warn)

### What went wrong in w001–w015

- Full-wave **eng-final-secondary-copy** was slow (rebuilds primary index per wave); partial runs left mismatches.
- **Resolution used:** `delete_secondary_mismatch_rows.py` removed identities where Eng_final ≠ primary (manifest `waves/deleted_secondary_mismatch_identities.json`), not a full re-copy.
- Mismatch rows can look “fine” in diagram/LMM checks but still be **wrong content** vs primary.

### Before next stream

```bash
python delete_secondary_mismatch_rows.py --list-only   # campaign: should be 0 before prod
python wave_runner.py wave-sanity --wave wNNN
```

If copy is required: run **eng-final-secondary-copy** per wave after primary Eng_final is final, then sanity. Do not merge `Final_eng_*.parquet` until secondary checks are clean.

## Hard gate before prod (every wave)

From `svg_pipeline_prod/`:

```bash
python wave_runner.py wave-sanity --wave wNNN --http-head-sample 0
```

**Must be error-free** for:

- `diagram_placeholder_in_delivery`, `no_lmm_url_in_solution`
- `inline_map_url_mismatch`, `inline_lmm_url_malformed_suffix`, `inline_map_markdown_url_mismatch`
- `placement_delivery_template_mismatch` (after placement/LMM export)
- `secondary_duplicate_solution_mismatch`, `secondary_duplicate_missing_from_eng_final` (if secondaries shipped)
- `secondary_working_metadata_or_solution_mismatch` (after `eng-final-secondary-copy`)

**Usually waivable (review, don’t block alone):**

- `duplicate_lmm_url_across_rows` (shared assets)
- `filter_rejected_in_eng_final` (if ingest policy allows)
- `secondary_duplicate_primary_missing`
- Classifier prose ±1 char / minor normalization

## Hard gate before merged handoff (all waves)

1. Latest Eng_final per wave → `waves/all_waves_parquet/` (or export directly).
2. Merge to `Final_eng_*_sql.parquet` under `waves_<product>/all_waves_parquet/` (JEE: `waves_jee_mains`).
3. Run combined audit (placeholders, zero LMM, `pngBecause` / `pngWhile` / `pngAt` in inline JSON, inline vs markdown).

## After any repair script

1. Touch **working** + **Eng_final csv + parquet** for affected identities.
2. Re-run **wave-sanity** on that wave.
3. If a bundle/final merge exists, **rebuild** it.

## Repair scripts reference (this campaign)

| Script | Use |
|--------|-----|
| `repair_diagram_placeholder_delivery.py` | Inject LMM URLs for `<diagram_n>` |
| `repair_diagram_leadin_word.py` | Four known glued lead-in rows (prose); re-export or fix inline if map stale |
| `repair_diagram3_scoped.py` / `lmm_diagram3.py` | Third diagram slot |
| `delete_secondary_mismatch_rows.py` | Remove bad secondary Eng_final rows |

## Design rule for exports

**Single source of truth for inline map:** URLs in `inline_image_content_ids` must be derived from the same string as `llm_solution_text_with_images` (markdown), not from a separately-patched `solution_final` field.

See `wave_delivery_export.delivery_row_from_merged` and `CHECK_CATALOG.md`.
