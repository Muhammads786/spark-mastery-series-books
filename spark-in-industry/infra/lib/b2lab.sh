# shellcheck shell=bash
# Book 2 platform labs: shared functions for up.sh, lab.sh, verify.sh and down.sh (draft v0.11). NOT RUN.
# Rule 1: a listing that fails is never treated as an empty list. Every listing returns a non-zero status when its
#         command fails or prints something that is not JSON, and the caller stops.
# Rule 2: TEARDOWN PASSED is printed only when every listing command succeeded and every list was empty.
# Rule 3: .state is kept until teardown has passed; it is then moved to .archive, never deleted.
# Callers set LAB, HERE and STATE, and define list_lab_resources.

b2_die() { echo "ERROR: $*" >&2; exit 3; }

b2_need() {
  local tool
  for tool in "$@"; do
    command -v "$tool" >/dev/null || b2_die "required command not found: $tool"
  done
}

b2_now() { date -u +%Y-%m-%dT%H:%M:%SZ; }

# b2_list LABEL FILTER COMMAND...   Prints "LABEL <value>" for each value that FILTER selects from COMMAND's JSON.
b2_list() {
  local label="$1" filter="$2" raw; shift 2
  if ! raw="$("$@" </dev/null)"; then
    echo "LISTING FAILED ($label): $*" >&2; return 1
  fi
  if ! printf '%s' "$raw" | jq -e 'type' >/dev/null; then
    echo "LISTING FAILED ($label): the output is not JSON: $*" >&2; return 1
  fi
  if ! printf '%s' "$raw" | jq -r "($filter) | \"$label \" + tostring"; then
    echo "LISTING FAILED ($label): the expected fields were not found: $*" >&2; return 1
  fi
}

# b2_snapshot   Fills RESOURCES from list_lab_resources; stops if any listing failed.
b2_snapshot() {
  RESOURCES="$(list_lab_resources)" || b2_die "a listing command failed, so the lab's resources are unknown. Nothing was changed by this step."
}

# b2_each KIND COMMAND...   Runs COMMAND with the identifier (second word) of every listed resource of KIND.
b2_each() {
  local kind="$1" id; shift
  while read -r id; do
    [ -n "$id" ] || continue
    echo "removing $kind $id"
    "$@" "$id" </dev/null
  done < <(printf '%s\n' "$RESOURCES" | awk -v kind="$kind" '$1 == kind { print $2 }')
}

b2_up_begin() {
  mkdir -p "$STATE/evidence"
  CREATED="$STATE/created.txt"
  [ ! -s "$CREATED" ] || b2_die "$CREATED exists; run down.sh before running up.sh again."
  b2_snapshot
  if [ -n "$RESOURCES" ]; then
    echo "REFUSED: resources of $LAB already exist:" >&2; echo "$RESOURCES" >&2; exit 2
  fi
  : > "$CREATED"
  b2_now > "$STATE/up-start.txt"
}

b2_made() { echo "$*" | tee -a "$CREATED"; }

b2_up_end() { b2_now > "$STATE/up-end.txt"; echo "UP FINISHED for $LAB. Next: lab.sh"; }

b2_lab_begin() {
  [ -s "$STATE/created.txt" ] || b2_die "run up.sh first: $STATE/created.txt is missing or empty."
  mkdir -p "$STATE/evidence"
  b2_now > "$STATE/lab-start.txt"
}

b2_lab_end() { b2_now > "$STATE/lab-end.txt"; echo "LAB STEPS FINISHED for $LAB. Next: verify.sh"; }

b2_verify_begin() {
  FAILS=0; CHECKS=0
  [ -s "$STATE/created.txt" ] || b2_die "run up.sh and lab.sh first: $STATE/created.txt is missing or empty."
  b2_now > "$STATE/verify-start.txt"
  b2_snapshot
  echo "Resources of $LAB now (read only):"; echo "$RESOURCES"
}

# b2_check "DESCRIPTION" COMMAND...   PASS only when COMMAND succeeds. Its error output stays visible.
b2_check() {
  local what="$1"; shift
  CHECKS=$((CHECKS + 1))
  if "$@" >/dev/null; then echo "PASS  $CHECKS. $what"; else echo "FAIL  $CHECKS. $what"; FAILS=$((FAILS + 1)); fi
}

# b2_evidence FILE   Compares .state/evidence/FILE with the rules for FILE in expected-evidence.json.
b2_evidence() { python3 "$HERE/../lib/check_evidence.py" "$HERE/expected-evidence.json" "$1" "$STATE/evidence/$1" >&2; }

b2_verify_end() {
  b2_now > "$STATE/verify-end.txt"
  if [ "$CHECKS" -gt 0 ] && [ "$FAILS" -eq 0 ]; then
    echo "VERIFY PASSED for $LAB: $CHECKS of $CHECKS checks"
  else
    echo "VERIFY FAILED for $LAB: $FAILS of $CHECKS checks failed"; exit 1
  fi
}

b2_teardown_check() {
  local remaining
  if ! remaining="$(list_lab_resources)"; then
    echo "TEARDOWN NOT PROVEN for $LAB: a listing command failed, so leftovers cannot be ruled out. .state is kept."; exit 1
  fi
  if [ -n "$remaining" ]; then
    echo "$remaining"; echo "TEARDOWN FAILED for $LAB: the resources above remain. .state is kept."; exit 1
  fi
  mkdir -p "$STATE"
  { b2_now; echo "remaining resources of $LAB: 0"; } > "$STATE/teardown.txt"
  mkdir -p "$HERE/.archive"
  mv "$STATE" "$HERE/.archive/$(date -u +%Y%m%dT%H%M%SZ)"
  echo "TEARDOWN PASSED for $LAB: every listing succeeded and none found a resource. Evidence is in .archive."
}

# b2_expect_denied FILE ACTION PATTERN COMMAND...   Records an action that must be refused.
# The action counts as denied only when COMMAND fails and its error text matches PATTERN, so a missing tool, a wrong
# name or a network fault is recorded as denied=false and fails verification.
b2_expect_denied() {
  local file="$1" action="$2" pattern="$3" out rc denied=false; shift 3
  if out="$("$@" 2>&1 </dev/null)"; then rc=0; else rc=$?; fi
  if [ "$rc" -ne 0 ] && printf '%s' "$out" | grep -Eiq "$pattern"; then denied=true; fi
  jq -n --arg action "$action" --arg message "$out" --argjson code "$rc" --argjson denied "$denied" \
    --arg at "$(b2_now)" '{action: $action, denied: $denied, exit_code: $code, message: $message, recorded_at: $at}' \
    > "$STATE/evidence/$file"
}

# b2_join_text DIR FILE   Joins the part files that Spark's text writer leaves in DIR into evidence FILE.
b2_join_text() {
  local parts=("$1"/part-*)
  [ -e "${parts[0]}" ] || b2_die "no evidence part files in $1"
  cat "${parts[@]}" > "$STATE/evidence/$2"
}

# ---------- Databricks ----------
b2_dbx_token() { printf '%s' "$LAB" | tr '-' '_'; }

b2_dbx_catalogs()   { b2_list catalog '.[]?.name | select(startswith("'"$(b2_dbx_token)"'"))' databricks catalogs list --output json; }
# Bundles in development mode put a prefix before the job name, so jobs match on the lab tag or on the name anywhere.
b2_dbx_jobs()       { b2_list job '.[]? | select((.settings.tags.lab? == "'"$LAB"'") or ((.settings.name // "") | contains("'"$LAB"'"))) | "\(.job_id) \(.settings.name)"' databricks jobs list --output json; }
# Service principals are listed and deleted at account level: removing one from the workspace alone leaves it in the account.
b2_dbx_sps() { b2_list service-principal '.[]? | select((.displayName // "") | startswith("'"$LAB"'")) | "\(.id) \(.displayName)"' databricks account service-principals list --profile "${B2_ACCOUNT_PROFILE:?set B2_ACCOUNT_PROFILE}" --output json; }
b2_dbx_delete_sp() { databricks account service-principals delete "$1" --profile "$B2_ACCOUNT_PROFILE"; }
b2_dbx_warehouses() { b2_list warehouse '.[]? | select((.name // "") | startswith("'"$LAB"'")) | "\(.id) \(.name)"' databricks warehouses list --output json; }
b2_dbx_code()       { b2_list workspace-folder '.[]? | select(.path | endswith("/'"$LAB"'")) | .path' databricks workspace list "${B2_WORKSPACE_DIR:-/Shared}" --output json; }

# b2_dbx_catalog CATALOG SCHEMA...   Creates the catalog and, in each schema, the managed volume "files".
b2_dbx_catalog() {
  local cat="$1" sch; shift
  databricks catalogs create "$cat" >/dev/null; b2_made "catalog $cat"
  for sch in "$@"; do
    databricks schemas create "$sch" "$cat" >/dev/null; b2_made "schema $cat.$sch"
    databricks volumes create "$cat" "$sch" files MANAGED >/dev/null; b2_made "volume $cat.$sch.files"
  done
}

# b2_dbx_zones VOLUME_PATH   Creates the four zone directories.
b2_dbx_zones() { local z; for z in landing bronze silver gold; do databricks fs mkdir "dbfs:$1/$z"; done; }

# b2_dbx_inputs VOLUME_PATH   Copies the practice-week files, one by one, into VOLUME_PATH.
b2_dbx_inputs() { local f; for f in "$INPUTS"/*.csv; do databricks fs cp "$f" "dbfs:$1/$(basename "$f")"; done; }

# b2_dbx_upload FILE...   Puts the lab's job files into the lab's workspace folder.
b2_dbx_upload() {
  local dir="${B2_WORKSPACE_DIR:-/Shared}/$LAB" f
  databricks workspace mkdirs "$dir"; b2_made "workspace-folder $dir"
  for f in "$@"; do
    [ -f "$HERE/$f" ] || b2_die "job file missing: $HERE/$f"
    databricks workspace import "$dir/$f" --file "$HERE/$f" --format AUTO --overwrite
  done
}

# b2_dbx_job FILE [SED_EXPRESSION...]   Fills the tokens of FILE, refuses unfilled ones, and creates the job.
b2_dbx_job() {
  local src="$HERE/$1" out="$STATE/$1" id args=(-e "s#__WORKSPACE_DIR__#${B2_WORKSPACE_DIR:-/Shared}#g") e; shift
  for e in "$@"; do args+=(-e "$e"); done
  sed "${args[@]}" "$src" > "$out"
  if grep -Eq '__[A-Z_]+__' "$out"; then b2_die "unfilled values in $out"; fi
  id="$(databricks jobs create --json "@$out" --output json | jq -er .job_id)" || b2_die "job creation failed: $src"
  b2_made "job $id $(jq -r .name "$out")"
}

b2_job_id() { awk -v name="$1" '$1 == "job" && $3 == name { print $2 }' "$STATE/created.txt"; }

# b2_dbx_run JOB_NAME EVIDENCE_FILE [PARAMETER_JSON]   Starts a run, waits for its end, and saves the run record.
# A failed run is recorded, not hidden: the caller or verify.sh decides which result is expected.
b2_dbx_run() {
  local job="$1" file="$2" params='{}' id run state tries=0
  [ "$#" -lt 3 ] || params="$3"
  id="$(b2_job_id "$job")"; [ -n "$id" ] || b2_die "job $job is not in $STATE/created.txt"
  jq -n --argjson id "$id" --argjson p "$params" '{job_id: $id} + (if ($p | length) > 0 then {job_parameters: $p} else {} end)' > "$STATE/run-request.json"
  run="$(databricks jobs run-now --no-wait --json "@$STATE/run-request.json" --output json | jq -er .run_id)" || b2_die "the run did not start: $job"
  echo "run $run of $job started"
  while :; do
    databricks jobs get-run "$run" --output json > "$STATE/evidence/$file" || b2_die "run $run cannot be read"
    state="$(jq -r '.state.life_cycle_state // .status.state' "$STATE/evidence/$file")"
    case "$state" in TERMINATED|SKIPPED|INTERNAL_ERROR) break;; esac
    tries=$((tries + 1)); [ "$tries" -lt "${B2_MAX_POLLS:-180}" ] || b2_die "run $run is still $state after the waiting limit"
    sleep 20
  done
  echo "run $run ended: $(jq -r '.state.result_state // "no result state"' "$STATE/evidence/$file")"
}

# b2_dbx_fetch VOLUME_DIR EVIDENCE_FILE   Downloads evidence that a job wrote with Spark's text writer.
b2_dbx_fetch() {
  local tmp="$STATE/fetch/$2"
  rm -rf "$tmp"; mkdir -p "$tmp"
  databricks fs cp --recursive --overwrite "dbfs:$1" "$tmp"
  b2_join_text "$tmp" "$2"
}

# b2_dbx_sp NAME   Creates a service principal and lets the current user run jobs as it. Sets SP_APP.
# The creator receives the Service Principal Manager role, which does not include the User role that run_as needs.
b2_dbx_sp() {
  local json id me set rules
  : "${B2_ACCOUNT_PROFILE:?set B2_ACCOUNT_PROFILE to an account-level Databricks CLI profile}" "${B2_DATABRICKS_ACCOUNT_ID:?set B2_DATABRICKS_ACCOUNT_ID}"
  json="$(databricks service-principals create --display-name "$1" --output json)" || b2_die "service principal not created: $1"
  id="$(jq -er .id <<<"$json")"; SP_APP="$(jq -er .applicationId <<<"$json")"
  b2_made "service-principal $id $1"; echo "$SP_APP" > "$STATE/$1.application-id"
  me="$(databricks current-user me --output json | jq -er .userName)"
  set="accounts/$B2_DATABRICKS_ACCOUNT_ID/servicePrincipals/$SP_APP/ruleSets/default"
  rules="$(databricks account access-control get-rule-set "$set" "" --profile "$B2_ACCOUNT_PROFILE" --output json)" || b2_die "rule set cannot be read: $set"
  jq --arg name "$set" --arg user "users/$me" '{name: $name, rule_set: {name: $name, etag: .etag, grant_rules: ((.grant_rules // []) + [{role: "roles/servicePrincipal.user", principals: [$user]}])}}' <<<"$rules" > "$STATE/rule-set.json"
  databricks account access-control update-rule-set --json "@$STATE/rule-set.json" --profile "$B2_ACCOUNT_PROFILE" >/dev/null
}

# b2_dbx_grant add|remove TYPE NAME PRINCIPAL PRIVILEGE...
b2_dbx_grant() {
  local how="$1" type="$2" name="$3" who="$4"; shift 4
  jq -n --arg how "$how" --arg who "$who" '{changes: [{principal: $who, ($how): $ARGS.positional}]}' --args "$@" > "$STATE/grant.json"
  databricks grants update "$type" "$name" --json "@$STATE/grant.json" >/dev/null
  echo "grant $how on $type $name: $*"
}

# b2_dbx_sql WAREHOUSE_ID EVIDENCE_FILE STATEMENT   Runs one SQL statement and saves the API's answer.
b2_dbx_sql() {
  local state id tries=0
  jq -n --arg w "$1" --arg s "$3" '{warehouse_id: $w, statement: $s, wait_timeout: "50s"}' > "$STATE/statement.json"
  databricks api post /api/2.0/sql/statements --json "@$STATE/statement.json" > "$STATE/evidence/$2" || b2_die "statement not accepted"
  id="$(jq -er .statement_id "$STATE/evidence/$2")"
  while state="$(jq -er .status.state "$STATE/evidence/$2")"; [ "$state" = PENDING ] || [ "$state" = RUNNING ]; do
    tries=$((tries + 1)); [ "$tries" -lt 60 ] || b2_die "statement $id is still $state"
    sleep 10
    databricks api get "/api/2.0/sql/statements/$id" > "$STATE/evidence/$2" || b2_die "statement $id cannot be read"
  done
  echo "statement $id: $state"
}

# ---------- AWS ----------
# The tag listing can lag behind a deletion by some minutes. It then reports a leftover too many, never one too few: run
# down.sh again. EMR clusters are listed by the EMR API instead, because ended clusters stay in the tag listing.
b2_aws_common() {
  b2_list bucket '.Buckets[]?.Name | select(startswith("'"$LAB"'-"))' aws s3api list-buckets --output json || return 1
  b2_list role '.Roles[]?.RoleName | select(startswith("'"$LAB"'-"))' aws iam list-roles --output json || return 1
  b2_list tagged '.ResourceTagMappingList[]?.ResourceARN | select(contains(":job/") or contains(":database/") or startswith("arn:aws:s3:::"))' \
    aws resourcegroupstaggingapi get-resources --region "$REGION" --tag-filters "Key=lab,Values=$LAB" --output json || return 1
}

b2_aws_bucket() {
  if [ "$REGION" = us-east-1 ]; then
    aws s3api create-bucket --bucket "$BUCKET" --region "$REGION" >/dev/null
  else
    aws s3api create-bucket --bucket "$BUCKET" --region "$REGION" --create-bucket-configuration "LocationConstraint=$REGION" >/dev/null
  fi
  b2_made "bucket $BUCKET"
  aws s3api put-public-access-block --bucket "$BUCKET" --public-access-block-configuration BlockPublicAcls=true,IgnorePublicAcls=true,BlockPublicPolicy=true,RestrictPublicBuckets=true
  aws s3api put-bucket-tagging --bucket "$BUCKET" --tagging "TagSet=[{Key=lab,Value=$LAB},{Key=book,Value=spark-mastery-book2}]"
}

b2_aws_drop_bucket() { aws s3 rm "s3://$1" --recursive >/dev/null; aws s3api delete-bucket --bucket "$1" --region "$REGION"; }

b2_aws_fetch() { local tmp="$STATE/fetch/$2"; rm -rf "$tmp"; mkdir -p "$tmp"; aws s3 cp --recursive "$1" "$tmp" >/dev/null; b2_join_text "$tmp" "$2"; }

# ---------- Azure and Fabric ----------
FABRIC_API="https://api.fabric.microsoft.com"
b2_fabric() { az rest --resource "$FABRIC_API" "$@"; }

b2_az_groups() {
  b2_list resource-group '.[]? | select((.name | startswith("'"$LAB"'")) or (.tags.lab? == "'"$LAB"'")) | .name' az group list --output json || return 1
}

# Reads every page of the caller's Fabric workspaces, so a long list cannot hide a leftover.
b2_fabric_workspaces() {
  local url="$FABRIC_API/v1/workspaces" page
  while [ -n "$url" ]; do
    if ! page="$(b2_fabric --method get --url "$url" --output json)"; then echo "LISTING FAILED (fabric-workspace): $url" >&2; return 1; fi
    if ! printf '%s' "$page" | jq -er '.value | type' >/dev/null; then echo "LISTING FAILED (fabric-workspace): no value list" >&2; return 1; fi
    printf '%s' "$page" | jq -r '.value[] | select(.displayName | startswith("'"$LAB"'")) | "fabric-workspace \(.id) \(.displayName)"' || return 1
    url="$(printf '%s' "$page" | jq -r '.continuationUri // empty')" || return 1
  done
}

b2_az_fetch() {
  local tmp="$STATE/fetch/$3"; rm -rf "$tmp"; mkdir -p "$tmp"
  az storage blob download-batch --auth-mode login --account-name "$1" --source lake --pattern "$2/part-*" --destination "$tmp" --output none
  b2_join_text "$tmp/$2" "$3"
}

# ---------- Google Cloud ----------
b2_gcp_common() {
  b2_list bucket '.[]?.name | select(startswith("'"$LAB"'-"))' gcloud storage buckets list --project "$PROJECT" --format=json || return 1
  b2_list service-account '.[]?.email | select(startswith("'"$LAB"'-"))' gcloud iam service-accounts list --project "$PROJECT" --format=json || return 1
}

b2_gcp_bucket() {
  gcloud storage buckets create "gs://$BUCKET" --project "$PROJECT" --location "$REGION" \
    --uniform-bucket-level-access --public-access-prevention >/dev/null
  b2_made "bucket $BUCKET"
  gcloud storage buckets update "gs://$BUCKET" --update-labels="lab=$LAB,book=spark-mastery-book2" >/dev/null
}

b2_gcp_fetch() { local tmp="$STATE/fetch/$2"; rm -rf "$tmp"; mkdir -p "$tmp"; gcloud storage cp "$1/part-*" "$tmp/" >/dev/null; b2_join_text "$tmp" "$2"; }
