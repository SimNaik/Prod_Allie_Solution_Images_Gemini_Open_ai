# Folder layout

The runner is grouped by job under `pipeline/`. Import lines inside the stages are still `from batch_stages import …` (no package prefix). `pipeline/repo_root.py` puts those folders on `sys.path` when a module loads.

Wave directories and secrets are **not** inside `pipeline/`. `PROD_ROOT` is this checkout:

```text
Allie_Inline_Solution_Images/.env          ← PROD_ROOT.parent.parent
svg/Batch_Svg_inline_Images_Gemini_Open_ai ← PROD_ROOT (Waves_* go here if you symlink them)
  pipeline/
    cli/          wave_runner.py, wave_board.py, run_tests.py
    ingest/       ClickHouse and ingest gates
    generate/     Gemini, OpenAI, render, judge
    publish/      LMM and Eng_final
    runtime/      wave folders and working.parquet
    sanity_checks_in_each_WAVE/
  tests/
  docs/
  primary_duplicate_mapping.json
```

Run from the checkout root:

```bash
python pipeline/cli/wave_runner.py status --wave w001
```

File-by-file list: [MODULE_MAP.md](MODULE_MAP.md).
