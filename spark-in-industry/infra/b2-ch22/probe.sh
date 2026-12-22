#!/usr/bin/env bash
# Runs inside the container b2-ch22-probe as the prod managed identity (draft v0.11, not run). Prints one RESULT line per action.
set -uo pipefail
az login --identity --client-id "$CLIENT_ID" --output none || exit 1

attempt() { # ACTION COMMAND...
  local action="$1" out allowed; shift
  if out="$("$@" 2>&1)"; then allowed=true; else allowed=false; fi
  python3 -c 'import json, sys; print("RESULT " + json.dumps({"action": sys.argv[1], "allowed": sys.argv[2] == "true", "message": sys.argv[3][:600]}))' "$action" "$allowed" "$out"
}

FS=(--file-system lake --account-name "$ACCOUNT" --auth-mode login --output none)
attempt read_bronze az storage fs file download --path prod/bronze/facilities.csv --destination /tmp/facilities.csv --overwrite "${FS[@]}"
attempt write_silver az storage fs file upload --source /tmp/facilities.csv --path prod/silver/lab-check.csv --overwrite true "${FS[@]}"
attempt delete_landing az storage fs file delete --path prod/landing/facilities.csv --yes "${FS[@]}"
attempt write_bronze az storage fs file upload --source /tmp/facilities.csv --path prod/bronze/not-allowed.csv --overwrite true "${FS[@]}"
