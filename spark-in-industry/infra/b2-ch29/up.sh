#!/usr/bin/env bash
# Book 2, Chapter 29, platform lab b2-ch29: creates the lab's resources (draft v0.12). Staged, NOT RUN.
set -euo pipefail
LAB=b2-ch29
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
STATE="$HERE/.state"
# shellcheck source=../lib/b2lab.sh
. "$HERE/../lib/b2lab.sh"
b2_need databricks jq python3
INPUTS="${B2_INPUTS:-$HERE/../../fixtures/inputs/ch34}"
FIX="$HERE/../../fixtures/b2-ch29"
IN="/Volumes/b2_ch29_prod/bronze/files"; SILVER="/Volumes/b2_ch29_prod/silver/files"
PROD="/Volumes/b2_ch29_prod/gold/files"; DEV="/Volumes/b2_ch29_dev/gold/files"; DATA="/Volumes/b2_ch29_data/lab/files"
list_lab_resources() {
  b2_dbx_catalogs || return 1
  b2_dbx_jobs || return 1
  b2_dbx_sps || return 1
  b2_dbx_code || return 1
}

b2_up_begin
b2_dbx_catalog b2_ch29_prod bronze silver gold
b2_dbx_catalog b2_ch29_dev gold
b2_dbx_catalog b2_ch29_data lab
# The practice week, and the same week without its last extract: the state before the final delivery.
databricks fs mkdir "dbfs:$IN/2026-03-30"; databricks fs mkdir "dbfs:$IN/2026-03-30-early"
b2_dbx_inputs "$IN/2026-03-30"
for f in "$INPUTS"/*.csv; do
  case "$f" in *extract-2026-04-05.csv) continue;; esac
  databricks fs cp "$f" "dbfs:$IN/2026-03-30-early/$(basename "$f")"
done
# F1 and F2: the delivered files. F4: one file that the dev team owns.
for d in F1/delivered F2; do databricks fs mkdir "dbfs:$DATA/$d"; done
for f in F1/data-contract.json F1/source-resend.csv F1/delivered/part-1.csv F1/delivered/part-2.csv F2/table-before.csv F2/cdc-batch.csv F2/contradiction.csv; do
  databricks fs cp "$FIX/$f" "dbfs:$DATA/$f"
done
databricks fs cp "$INPUTS/extract-2026-03-31.csv" "dbfs:$DATA/F1/reference.csv"
databricks fs mkdir "dbfs:$DEV/f4/packs"; databricks fs cp "$HERE/dev-own-pack.json" "dbfs:$DEV/f4/packs/dev-own-pack.json"
# The job's identity. The last two grants are part of incident F4: a prod identity that may write to dev.
b2_dbx_sp b2-ch29-job-sp
b2_dbx_grant add catalog b2_ch29_prod "$SP_APP" USE_CATALOG
b2_dbx_grant add schema b2_ch29_prod.bronze "$SP_APP" USE_SCHEMA READ_VOLUME
b2_dbx_grant add schema b2_ch29_prod.silver "$SP_APP" USE_SCHEMA READ_VOLUME WRITE_VOLUME
b2_dbx_grant add schema b2_ch29_prod.gold "$SP_APP" USE_SCHEMA READ_VOLUME WRITE_VOLUME
b2_dbx_grant add catalog b2_ch29_dev "$SP_APP" USE_CATALOG
b2_dbx_grant add schema b2_ch29_dev.gold "$SP_APP" USE_SCHEMA READ_VOLUME WRITE_VOLUME
b2_dbx_upload healix_job.py incident_tables.py
b2_dbx_job job.json "s/__SP_APPLICATION_ID__/$SP_APP/g"
b2_dbx_job tables-job.json
b2_up_end
