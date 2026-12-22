#!/usr/bin/env bash
# Book 2, Chapter 15, platform lab b2-ch15: checks the evidence and lists the resources, read only (draft v0.11). Staged, NOT RUN.
set -euo pipefail
LAB=b2-ch15
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
STATE="$HERE/.state"
# shellcheck source=../lib/b2lab.sh
. "$HERE/../lib/b2lab.sh"
b2_need databricks gh git jq python3
INPUTS="${B2_INPUTS:-$HERE/../../fixtures/inputs/ch34}"
B2_WORKSPACE_DIR=/Shared
: "${B2_GITHUB_OWNER:?set B2_GITHUB_OWNER to the GitHub account or organization that will own the lab repository}"
: "${B2_ACCOUNT_PROFILE:?set B2_ACCOUNT_PROFILE to an account-level Databricks CLI profile}"
REPO="$B2_GITHUB_OWNER/b2-ch15-healix"
list_repos() { b2_list github-repo '.[]? | select(.name | startswith("b2-ch15")) | .nameWithOwner' gh repo list "$B2_GITHUB_OWNER" --limit 1000 --json name,nameWithOwner; }
delete_repo() { gh repo delete "$1" --yes; }
list_lab_resources() {
  list_repos || return 1
  b2_dbx_catalogs || return 1
  b2_dbx_jobs || return 1
  b2_dbx_sps || return 1
  b2_dbx_code || return 1
}

b2_verify_begin
b2_check "the pull request ran the tests and skipped both deployments" b2_evidence pr-run.json
b2_check "the merge ran the tests and then deployed to dev and to prod" b2_evidence main-run.json
b2_check "the workspace has the two deployed jobs" b2_evidence deployed.json
b2_verify_end
