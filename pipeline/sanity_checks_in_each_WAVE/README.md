# Per-wave sanity (ingest → LMM → Eng_final)

Run **after** a wave finishes LMM and `Eng_final_image_*` export, **before** production handoff.

**Campaign learnings (w001–w015):** see **[PROD_DELIVERY_LEARNINGS.md](./PROD_DELIVERY_LEARNINGS.md)** — pre-prod gate, partial-repair pitfalls, merge bundle checks.

## Commands

From `svg_pipeline_prod/`:

```bash
# One wave (primary workflow)
python wave_runner.py wave-sanity --wave w002

python -m sanity_checks_in_each_WAVE --wave w002

# Multiple waves
python wave_runner.py wave-sanity --wave w001 --waves w001,w002,w003

# Strict: warnings fail the gate
python wave_runner.py wave-sanity --wave w002 --sanity-fail-on-warn
python wave_runner.py eng-final-secondary-copy --wave w001 --dry-run   # after LMM
python wave_runner.py eng-final-secondary-copy --wave w001             # apply (backs up Eng_final)

# Optional CDN spot-check (random LMM URLs)
python -m sanity_checks_in_each_WAVE --wave w002 --http-head-sample 5
```

**Output:**

| File | When |
|------|------|
| `waves/w00N/w00N_wave_sanity.csv` | **Only** per-wave sanity artifact (`section=meta` + `section=finding`) |
| `waves/campaign_wave_sanity.csv` | After multi-wave run (`--waves w001,w002,...`) — all waves in one sheet with `wave` column |

Console output is a short grouped summary; use `--verbose` for sample lines on the terminal.

**Exit:** `1` on any **error**; `0` if pass (`--fail-on-warn` / `--sanity-fail-on-warn` also fails on warnings).

## Mid-pipeline (after placement, before judge)

`wave_runner.py placement` writes:

- `placement_placeholder_issues.csv` — canonical `<diagram_n>` tokens
- `placement_prose_drift.csv` — placement changed bot prose (not just slots)

Or run `placement_placeholder_audit.py` / `placement_prose_audit.py --wave wNNN`. See **PROD_DELIVERY_LEARNINGS.md**.

## Secondary copies (after LMM, before prod)

```bash
python wave_runner.py eng-final-secondary-copy --wave wNNN --dry-run
python wave_runner.py eng-final-secondary-copy --wave wNNN
python wave_runner.py wave-sanity --wave wNNN
```

Secondary rows must match primary delivery (`secondary_duplicate_*` checks in CHECK_CATALOG).

## Cross-wave (optional, after all waves)

```bash
python -m sanity_checks_in_each_WAVE.campaign_cross_wave --waves w001,w002,...,w015
```

Writes `waves/campaign_cross_wave_sanity.json` — duplicate `(question_id, version_id)` across latest Eng_final files.

## Full check list

See **[CHECK_CATALOG.md](./CHECK_CATALOG.md)** for every code, severity, and module.

### Groups (what runs per wave)

1. **Eng_final integrity** — schema, duplicates, placeholders, URLs, `inline_image_content_ids`, csv/parquet, LMM checkpoint / run_status  
2. **Working reconciliation** — verified + LMM-ok vs Eng_final rows; multi-diagram backlog warn  
3. **Classifier baseline** — QB prose vs delivery (`classifier_slim` / working)  
4. **Placement → URLs** — `solution_with_image` placeholders vs LMM URLs and template  
5. **Stream** — column vs classifier; filename token vs column  
6. **Coverage** — `completed_identities.csv`, `filter_rejected_identities.csv`, eligibility (Pass + verified + diagram-yes + LMM ok), `ingest_plan.json` row count  
7. **LMM delivery** — allowlisted hosts, content_id vs URL UUID, duplicate URLs, `material_id`, `solution_final` drift, markdown wrapping  
8. **Content quality** — placement vs bot prose, placeholder order, diagram-no + URL, length outliers, LaTeX heuristic  
9. **Security** — presigned/QC URLs, secret-like patterns in solution text  
10. **Metadata** — filename wave id, single stream per file  
11. **Artifacts** — PCM/bio paths on shipped rows (warn)  
12. **Stats** — counts in `report.stats` (subjects, placeholders, png_only, row delta vs previous Eng_final)  
13. **HTTP** — optional `--http-head-sample N`

## Package layout

| File | Purpose |
|------|---------|
| `wave_sanity.py` | Orchestrator + CLI |
| `findings.py` | Report types |
| `solution_compare.py` | Text/stream normalization |
| `working_join.py` | Eng ↔ working merge + eligibility mask |
| `classifier_eng_checks.py` | Classifier, placement URLs, stream |
| `coverage_checks.py` | Identities, ingest plan, eligibility |
| `lmm_delivery_checks.py` | LMM URL / material / content_id |
| `content_quality_checks.py` | Prose drift, order, outliers |
| `security_checks.py` | URL / secret patterns |
| `metadata_checks.py` | Filename wave + stream |
| `artifact_checks.py` | PCM/bio paths |
| `stats_summary.py` | Wave stats block |
| `http_checks.py` | Optional HEAD sample |
| `extended_checks.py` | Hygiene, PCM↔placeholder, publish drift, CSV/parquet digest, etc. |
| `campaign_cross_wave.py` | Multi-wave duplicate identities + duplicate LMM URLs |
| `CHECK_CATALOG.md` | All finding codes |
| `README.md` | This file |

## When to run

```text
ingest → … → lmm (+ lmm-retry-failures) → wave-sanity --wave w00N → prod
```

## Eng_final CSV + parquet

Every export writes **both** `Eng_final_image_*.csv` and matching `.parquet`. If a CSV exists without parquet (e.g. parquet write failed earlier), backfill:

```bash
python wave_runner.py eng-final-repair-parquet --wave w001
# or re-export from working + checkpoint:
python wave_runner.py lmm-report --wave w001
```

## Known expectations

- Two-diagram rows may **fail** placeholder / URL checks until dual-material LMM and re-export.  
- `classifier_slim.csv` is large; prefer `classifier_slim.parquet` when available.  
- Placement checks use **`working.parquet`** `solution_with_image` as source of truth.

## Prod gate suggestion

- **Block** on all **errors** in `w00N_wave_sanity.csv` (`section=finding`, `severity=error`).  
- Review **warns** (png_only, multi_diagram, placement prose drift, ingest plan delta).  
- After all waves: run **campaign_cross_wave** once.
