#!/usr/bin/env bash
# Book 2, Chapter 15, platform lab b2-ch15: creates the lab's resources (draft v0.11). Staged, NOT RUN.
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

b2_up_begin
: "${B2_DATABRICKS_HOST:?set B2_DATABRICKS_HOST to the workspace URL}"
gh auth status
for env in dev prod; do
  b2_dbx_catalog "b2_ch15_$env" landing
  databricks fs mkdir "dbfs:/Volumes/b2_ch15_$env/landing/files/landing"
  b2_dbx_inputs "/Volumes/b2_ch15_$env/landing/files/landing"
done
databricks workspace mkdirs /Shared/b2-ch15; b2_made "workspace-folder /Shared/b2-ch15"
b2_dbx_sp b2-ch15-deploy-sp
SP_ID="$(awk '$1 == "service-principal" { print $2 }' "$CREATED")"
for env in dev prod; do
  b2_dbx_grant add catalog "b2_ch15_$env" "$SP_APP" USE_CATALOG
  b2_dbx_grant add schema "b2_ch15_$env.landing" "$SP_APP" USE_SCHEMA READ_VOLUME WRITE_VOLUME
done
# The lab repository starts from the files in repo/, committed on main without a workflow run (it has no variables yet).
cp -R "$HERE/repo" "$STATE/repo"
git -C "$STATE/repo" init --quiet --initial-branch=main
git -C "$STATE/repo" add --all
git -C "$STATE/repo" commit --quiet --message "Healix job, tests, bundle and workflow [skip ci]"
gh repo create "$REPO" --private --description "Spark Mastery Book 2 lab b2-ch15"; b2_made "github-repo $REPO"
gh repo view "$REPO" --json sshUrl,url > "$STATE/repo.json"
git -C "$STATE/repo" remote add origin "$(jq -r .url "$STATE/repo.json").git"
git -C "$STATE/repo" push --quiet --set-upstream origin main
for env in dev prod; do gh api --method PUT "repos/$REPO/environments/$env" >/dev/null; done
gh variable set DATABRICKS_HOST --repo "$REPO" --body "$B2_DATABRICKS_HOST"
gh variable set DATABRICKS_CLIENT_ID --repo "$REPO" --body "$SP_APP"
# Workload identity federation: GitHub's short-lived token is accepted for this repository and these environments only.
# Repositories created on or after 15 July 2026 put numeric IDs into the token's subject, so the IDs are read back.
gh api "repos/$REPO" > "$STATE/repo-api.json"
SUBJECT="$(jq -er '"repo:\(.owner.login)@\(.owner.id)/\(.name)@\(.id)"' "$STATE/repo-api.json")"
for env in dev prod; do
  jq -n --arg subject "$SUBJECT:environment:$env" --arg audience "$B2_DATABRICKS_ACCOUNT_ID" \
    '{oidc_policy: {issuer: "https://token.actions.githubusercontent.com", audiences: [$audience], subject: $subject}}' > "$STATE/federation-$env.json"
  databricks account service-principal-federation-policy create "$SP_ID" --profile "$B2_ACCOUNT_PROFILE" --json "@$STATE/federation-$env.json" >/dev/null
  b2_made "federation-policy $SUBJECT:environment:$env"
done
b2_up_end
