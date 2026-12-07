# NEET Premedical & PNCF — campaign playbook (implement before first ingest)

Recorded from JEE Mains (w001–w015) lessons. Use this when starting **`STREAM_NEET_PREMED`** or **`STREAM_PNCF`** — separate from JEE `ingest_plan.json` and wave folders.

**Campaign order:** finish JEE Mains (secondary copy → wave-sanity) → apply **PCM-only** subject policy below → start NEET Premed / PNCF.

---

## PCM-only (no Biology)

**Policy:** Run the pipeline for **PCM only** — **Physics, Chemistry, Maths**. **Do not ingest or process Biology** (no `bio` / `bio-image` track, no Biology in classifier/LMM path).

### Before NEET / PNCF ingest — code change (`subject_map.py`)

1. Set **`SERVED_SUBJECTS = ("Physics", "Chemistry", "Maths")`** (remove `"Biology"`).
2. Update module docstring: Biology is **not** served; biology/botany/zoology raw labels should **not** enter working.
3. Prefer **`canonicalize_subject()` → `""`** for biology-family labels (treat like ignored), or rely on ingest gate `ignored_subject` when `subject` ∉ `SERVED_SUBJECTS` — both should agree.
4. Remove playbook assumptions about **bio-image capacity**; skip `wave_runner.py bio` for these streams.

### JEE Mains (w001–w015) — already run

- Historical ingest allowed Biology in `SERVED_SUBJECTS`; only **a handful** of Biology rows per wave (e.g. w001 summary: 6 ingest, 2 diagram-yes pending).
- **After JEE secondary copy + wave-sanity:** treat remaining Biology in working as **out of scope** — do not run bio-image / do not block PCM ship on them.
- **Do not retro-ingest Biology** for JEE; optional later: re-run ingest only if product changes (not planned).

Apply the same **`subject_map.py` PCM-only change** before **any new** JEE wave or before NEET/PNCF so new ingests never add Biology.

---

## Before `plan-ingest`

1. **CH size audit** (set wave count × `--limit`):
   ```bash
   cd svg/svg_pipeline_prod && source ../../.venv/bin/activate
   python audit_ingest_eligible_counts.py --stream STREAM_NEET_PREMED
   # or STREAM_PNCF
   ```
   Target: **waves × limit ≥ ingest-eligible primaries** you intend to ship (or accept a short tail wave like JEE w015).  
   Re-run audit **after** PCM-only `subject_map` change — Biology rows drop as `ignored_subject`.

2. **Duplicate mapping preflight** (to implement):
   - Script: scan CH-eligible (or planned slice) vs `primary_duplicate_mapping.json`.
   - Report: secondaries whose `primary_key` will **not** be in campaign working (orphans, PDF-style ids, **version_id** mismatch vs ingested primary).
   - Optional: **primary-first** cursor policy — defer skipping secondaries until primary is ingested in an earlier wave.

3. **Mapping path**: `PRIMARY_DUPLICATE_MAPPING_PATH` → prod `svg/svg_pipeline_prod/primary_duplicate_mapping.json`.

4. **Subject map (PCM):** extend `subject_map.py` `_EXACT` only for **Physics / Chemistry / Maths** raw labels if audit shows `ignored_subject`; do **not** add Biology mappings.

## Ingest

```bash
python wave_runner.py plan-ingest --wave w001 --waves w001,w002,... \
  --stream STREAM_NEET_PREMED --limit 20000
# ingest each wave: --from-plan --force
python wave_runner.py verify-ingest --wave w001 --waves w001,w002,...
```

- Secondaries **intentionally** skipped at ingest → `secondary_mapping_skipped.csv` (not a bug).
- Do **not** reuse JEE `after_id` cursors.
- Biology CH rows → **`ignored_subject`** at ingest (PCM-only).

## Pipeline steps (PCM track only)

- **images → classifier → materialize → placement → judge → LMM** (Vertex PCM diagrams).
- **Do not** run **`bio`** or **`bio-image`** for NEET Premed / PNCF.

## After LMM (+ diagram2 if needed)

### Secondary copy (use batch, not per-wave shell loop)

```bash
python wave_runner.py eng-final-secondary-copy --wave w001 \
  --waves w001,w002,...,wNNN
```

Uses campaign Eng index cache when available (one heavy scan per process).

### LMM secondary SVG URLs

- `lmm_uploader.py`: poll until secondary URL exists; `LMM_RECONCILE_SECONDARY_URLS=1` (default) at end of upload phase.
- JEE had SVG in LMM UI but checkpoint `uploaded_png_only` — fixed for new streams.

### Catch-up (optional)

```bash
python campaign_missing_eligible.py find --stream STREAM_NEET_PREMED
python campaign_missing_eligible.py build-ingest-csv --stream STREAM_NEET_PREMED
# ingest w016+ from campaign_missing_ingest.csv
```

## Prod gates

```bash
python wave_runner.py wave-sanity --wave w001 \
  --waves w001,w002,...,wNNN
python wave_runner.py wave-summary-report --wave w001 --campaign \
  --waves w001,w002,...,wNNN
```

Per wave: `audit_secondary_wave.py --wave w00N` if tuning `primary_missing`.

## JEE reference numbers (not targets for NEET/PNCF)

- ~311k CH ingest-eligible; ~300k primaries in 15×20k waves.
- ~56% of duplicate **secondaries** copied to Eng_final; ~44% `primary_missing` (primary not in Eng_final — mostly `no_diagram` / not shipped).
- Orphan secondaries (primary never in campaign working): small % per wave; preflight reduces this.

## TODO (code)

- [ ] **PCM-only `subject_map.py`** before NEET/PNCF ingest (and before any new JEE ingest).
- [ ] `preflight_duplicate_ingest.py` — stream + optional wave plan → CSV of orphan secondaries / version mismatches.
- [ ] Optional ingest gate: defer `secondary_duplicate_mapping` until primary in campaign (policy flag).
