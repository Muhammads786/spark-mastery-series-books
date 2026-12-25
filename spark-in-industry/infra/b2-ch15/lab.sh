#!/usr/bin/env bash
# Book 2, Chapter 15, platform lab b2-ch15: carries out the lab steps and saves the evidence (draft v0.11). Staged, NOT RUN.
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

b2_lab_begin
cd "$STATE/repo"
wait_run() { # EVENT FILE: waits for the newest workflow run of EVENT on COMMIT and saves its jobs
  local id="" tries=0
  while [ -z "$id" ]; do
    id="$(gh run list --repo "$REPO" --event "$1" --commit "$COMMIT" --json databaseId --jq '.[0].databaseId // empty')" || b2_die "workflow runs cannot be listed"
    tries=$((tries + 1)); [ "$tries" -lt 30 ] || b2_die "no $1 run appeared for $COMMIT"
    [ -n "$id" ] || sleep 10
  done
  gh run watch "$id" --repo "$REPO" --interval 15 >/dev/null
  gh run view "$id" --repo "$REPO" --json event,conclusion,headBranch,url,jobs --jq '{event, conclusion, headBranch, url, jobs: ([.jobs[] | {key: .name, value: .conclusion}] | from_entries)}' > "$STATE/evidence/$2"
}
git switch --create lab-change
printf '\nLab change: this line was added on the branch lab-change.\n' >> README.md
git commit --quiet --all --message "Lab change through a pull request"
git push --quiet --set-upstream origin lab-change
COMMIT="$(git rev-parse HEAD)"
gh pr create --repo "$REPO" --base main --head lab-change --title "Lab change" --body "Runs the tests; deploys nothing."
wait_run pull_request pr-run.json
# Record jobs that the workflow deployed, also when a later step fails.
b2_record_new job
gh pr merge lab-change --repo "$REPO" --squash
git switch --quiet main; git pull --quiet
COMMIT="$(git rev-parse HEAD)"
wait_run push main-run.json
# Record jobs that the workflow deployed, also when a later step fails.
b2_record_new job
gh pr list --repo "$REPO" --state merged --json number,title,mergedAt > "$STATE/evidence/pull-requests.json"
databricks jobs list --output json | jq '{names: ([.[]?.settings.name | select(contains("b2-ch15-healix-weekly"))] | sort), count: ([.[]?.settings.name | select(contains("b2-ch15-healix-weekly"))] | length)}' > "$STATE/evidence/deployed.json"
# The workflow deployed jobs through the bundle; record them so that down.sh removes them.
b2_record_new job
b2_record_new workspace-folder
b2_lab_end
