#!/usr/bin/env bash
# Book 2, Chapter 29, platform lab b2-ch29: checks the evidence and lists the resources, read only (draft v0.12). Staged, NOT RUN.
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

b2_verify_begin
b2_check "F1 baseline: the control accepts the reference extract and 34 rows are loaded" b2_evidence f1-baseline.json
b2_check "F1 incident: the load stopped at part 2 and left 17 rows behind" b2_evidence f1-inject.json
b2_check "F1 incident: the run is recorded as failed" b2_evidence f1-inject-run.json
b2_check "F1 recovery: 17 + 15 rows, 2 in quarantine, 34 after the resend, and the extract's reference SHA-256" b2_evidence f1-recover.json
b2_check "F1 negative test: the control refuses the changed part before a row is loaded" b2_evidence f1-negative.json
b2_check "F1 negative test: the error names the contract" b2_evidence f1-negative-error.json
b2_check "F2 baseline: the table has its six known rows" b2_evidence f2-baseline.json
b2_check "F2 incident: the run is green and the table is wrong" b2_evidence f2-inject.json
b2_check "F2 incident: the run is recorded as successful" b2_evidence f2-inject-run.json
b2_check "F2 recovery: 13 lines, 10 events, the expected table, and a replay that changes nothing" b2_evidence f2-recover.json
b2_check "F2 negative test: a contradiction stops the load and leaves the table unchanged" b2_evidence f2-negative.json
b2_check "F2 negative test: the error names the contradiction" b2_evidence f2-negative-error.json
b2_check "F3 baseline: the access check is ready" b2_evidence f3-access-baseline.json
b2_check "F3 baseline: the early pack is published" b2_evidence f3-packs-baseline.json
b2_check "F3 negative test: the access check finds the missing privilege before a run" b2_evidence f3-access-broken.json
b2_check "F3 incident: the extract succeeded and the publication failed" b2_evidence f3-stages.json
b2_check "F3 incident: the error is about authorization" b2_evidence f3-error.json
b2_check "F3 incident: no new pack was published" b2_evidence f3-packs-broken.json
b2_check "F3 recovery: the approved change names one privilege" b2_evidence f3-change.json
b2_check "F3 recovery: the access is complete again, and nothing forbidden is held" b2_evidence f3-access-restored.json
b2_check "F3 recovery: the repaired run ended with SUCCESS" b2_evidence f3-repaired-run.json
b2_check "F3 recovery: the extract ran once and was not repeated" b2_evidence f3-resume.json
b2_check "F3 recovery: the reference pack is published" b2_evidence f3-pack.json
b2_check "F3 recovery: prod has the early pack and the reference pack" b2_evidence f3-packs-recovered.json
b2_check "F4 baseline: the early pack was published to prod" b2_evidence f4-baseline-run.json
b2_check "F4 incident: the run is green" b2_evidence f4-incident-run.json
b2_check "F4 incident: prod is stale" b2_evidence f4-prod-stale.json
b2_check "F4 incident: dev has a pack of the prod job" b2_evidence f4-dev-contaminated.json
b2_check "F4 containment: the manifest of the misplaced pack was saved before the cleanup" b2_evidence f4-preserved-manifest.json
b2_check "F4 recovery: the replay published the reference pack to prod" b2_evidence f4-pack.json
b2_check "F4 recovery: a second replay added no pack" b2_evidence f4-prod-recovered.json
b2_check "F4 recovery: dev has only the file of its own team" b2_evidence f4-dev-clean.json
b2_check "F4 negative test: the control refuses the wrong pair" b2_evidence f4-negative-error.json
b2_check "F4 negative test: nothing was written to dev" b2_evidence f4-dev-after-negative.json
b2_verify_end
