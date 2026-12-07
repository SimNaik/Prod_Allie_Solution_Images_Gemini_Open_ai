#!/usr/bin/env bash
# Remove ad-hoc / duplicate / regenerable files. Does NOT touch waves/*/working.parquet or code.
# Re-run audit scripts to recreate CH summary CSVs under svg_pipeline_prod/.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO="$(cd "$ROOT/../.." && pwd)"
B1200="$REPO/svg/svg_data_batch_1200_gemini_3.7"

echo "=== Repo root: one-off analysis / slides ==="
rm -f "$REPO"/w001_classifier_*.csv \
      "$REPO"/stream_wise_*.csv

echo "=== svg/: cost/latency slides ==="
rm -f "$REPO/svg"/cost_latency_*.csv

echo "=== svg_pipeline_prod: regenerable CH audit exports ==="
rm -f "$ROOT"/primary_secondary_servable_audit.csv \
      "$ROOT"/servable_stream_counts*.csv \
      "$ROOT"/servable_primary_secondary_by_stream_*.csv \
      "$ROOT"/primary_secondary_audit_by_stream*.csv

echo "=== 1200 rehearsal: duplicates (canonical: output/output_final.csv) ==="
rm -f "$B1200/GDS_1200_pipeline.csv" \
      "$B1200/GDS_1200_pipeline_metrics.csv" \
      "$B1200/output_final.csv" \
      "$B1200/solution_writer_not_match.csv" \
      "$B1200/output/GDS_1200_pipeline.csv" \
      "$B1200/output/final_image_"*.csv
# GDS_1200_pipeline_final.csv kept as single intermediate snapshot (identical to removed GDS_1200_pipeline.csv)

if [[ -f "$B1200/images/question_images_manifest.csv" && -f "$B1200/output/images/question_images_manifest.csv" ]]; then
  rm -f "$B1200/images/question_images_manifest.csv"
fi

echo "Done. Kept: primary_duplicate_mapping.json, waves/*, output/output_final.csv, prod .py/.md"
