#!/usr/bin/env bash
# Offline mock-CLI tests for the Book 2 teardown safety gate (draft v0.12). No cloud CLI is called:
# a stub "databricks" on PATH keeps catalogs in a local folder and logs every call.
set -u
INFRA="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"' EXIT
PASS=0; FAIL=0
ok()  { echo "PASS  $*"; PASS=$((PASS + 1)); }
bad() { echo "FAIL  $*"; FAIL=$((FAIL + 1)); }

mkdir -p "$WORK/bin" "$WORK/mock"
cat > "$WORK/bin/databricks" <<'STUB'
#!/usr/bin/env bash
# mock databricks CLI
M="${MOCK_DIR:?}"
echo "$*" >> "$M/calls.log"
host="$(cat "$M/host")"
case "$1 $2" in
  "auth describe")
    if [ -e "$M/wsid-object" ]; then
      # Databricks CLI 1.33 returns workspace_id as an object spread over several lines.
      printf '{\n  "details": {\n    "host": "https://%s",\n    "workspace_id": {\n      "value": "%s",\n      "source": {\n        "type": "config file"\n      }\n    }\n  }\n}\n' "$host" "$(cat "$M/wsid")"
    else
      printf '{"details": {"host": "https://%s", "workspace_id": "%s"}}\n' "$host" "$(cat "$M/wsid")"
    fi ;;
  "auth env") printf '{"env": {"DATABRICKS_HOST": "https://%s"}}\n' "$host" ;;
  "catalogs list")
    printf '['; sep=""
    for f in "$M/catalogs"/*; do [ -e "$f" ] || continue; printf '%s{"name": "%s"}' "$sep" "$(basename "$f")"; sep=", "; done
    printf ']\n' ;;
  "catalogs create")
    name="$3"; mkdir -p "$M/catalogs/$name"
    if [ "${MOCK_FAIL_AFTER_CATALOG:-0}" = 1 ]; then touch "$M/fail-schema-next"; fi ;;
  "schemas create")
    if [ -e "$M/fail-schema-next" ]; then rm -f "$M/fail-schema-next"; echo "mock: schema creation failed" >&2; exit 1; fi ;;
  "volumes create"|"fs mkdir"|"fs cp") ;;
  "catalogs delete") rm -rf "$M/catalogs/$4" ;;
  "jobs list") echo '[]' ;;
  "workspace list") echo '[]' ;;
  *) echo "mock databricks: unexpected call: $*" >&2; exit 9 ;;
esac
STUB
chmod +x "$WORK/bin/databricks"
export PATH="$WORK/bin:$PATH"
export MOCK_DIR="$WORK/mock"

fresh() { # fresh mock workspace with the given host
  rm -rf "$WORK/mock" "$WORK/infra"
  mkdir -p "$WORK/mock/catalogs"
  echo "$1" > "$WORK/mock/host"; echo "111" > "$WORK/mock/wsid"
  cp -R "$INFRA" "$WORK/infra"
  rm -rf "$WORK/infra"/b2-ch*/.state "$WORK/infra"/b2-ch*/.archive
  : > "$WORK/mock/calls.log"
}
deletes() { grep -c '^catalogs delete' "$WORK/mock/calls.log" || true; }
catalogs() { ls "$WORK/mock/catalogs" | tr '\n' ' '; }

# Test 1: refusal. An existing catalog matches the lab prefix; up.sh exits 2 and down.sh deletes nothing.
fresh ws-a.cloud.databricks.com
mkdir -p "$WORK/mock/catalogs/b2_ch01_existing"
( cd "$WORK/infra/b2-ch01" && bash up.sh ) > "$WORK/t1-up.log" 2>&1; rc_up=$?
( cd "$WORK/infra/b2-ch01" && bash down.sh ) > "$WORK/t1-down.log" 2>&1; rc_down=$?
if [ "$rc_up" = 2 ] && [ "$rc_down" != 0 ] && [ "$(deletes)" = 0 ] && [ -d "$WORK/mock/catalogs/b2_ch01_existing" ]; then
  ok "Test 1 refusal: up.sh exit $rc_up, down.sh exit $rc_down, catalogs delete calls: $(deletes), b2_ch01_existing still there"
else
  bad "Test 1 refusal: up=$rc_up down=$rc_down deletes=$(deletes)"; cat "$WORK/t1-up.log" "$WORK/t1-down.log"
fi

# Test 2: wrong workspace. up.sh in workspace A, down.sh while the CLI points at workspace B.
fresh ws-a.cloud.databricks.com
( cd "$WORK/infra/b2-ch01" && bash up.sh ) > "$WORK/t2-up.log" 2>&1; rc_up=$?
echo ws-b.cloud.databricks.com > "$WORK/mock/host"; echo 222 > "$WORK/mock/wsid"
( cd "$WORK/infra/b2-ch01" && bash down.sh ) > "$WORK/t2-down.log" 2>&1; rc_down=$?
if [ "$rc_up" = 0 ] && [ "$rc_down" != 0 ] && [ "$(deletes)" = 0 ] && [ -d "$WORK/mock/catalogs/b2_ch01_lab" ]; then
  ok "Test 2 wrong workspace: up.sh exit $rc_up, down.sh exit $rc_down in workspace B, catalogs delete calls: $(deletes)"
else
  bad "Test 2 wrong workspace: up=$rc_up down=$rc_down deletes=$(deletes)"; cat "$WORK/t2-up.log" "$WORK/t2-down.log"
fi
echo ws-a.cloud.databricks.com > "$WORK/mock/host"; echo 111 > "$WORK/mock/wsid"
( cd "$WORK/infra/b2-ch01" && bash down.sh ) > "$WORK/t2-down2.log" 2>&1; rc_down=$?
if [ "$rc_down" = 0 ] && grep -q 'TEARDOWN PASSED' "$WORK/t2-down2.log"; then ok "Test 2b back in workspace A: down.sh exit 0, TEARDOWN PASSED"
else bad "Test 2b: down=$rc_down"; cat "$WORK/t2-down2.log"; fi

# Test 3: partial setup. up.sh makes the catalog and fails on the schema; an unrelated b2_ch01_other appears meanwhile.
fresh ws-a.cloud.databricks.com
export MOCK_FAIL_AFTER_CATALOG=1
( cd "$WORK/infra/b2-ch01" && bash up.sh ) > "$WORK/t3-up.log" 2>&1; rc_up=$?
unset MOCK_FAIL_AFTER_CATALOG
mkdir -p "$WORK/mock/catalogs/b2_ch01_other"
( cd "$WORK/infra/b2-ch01" && bash down.sh ) > "$WORK/t3-down.log" 2>&1; rc_down=$?
if [ "$rc_up" != 0 ] && [ "$rc_up" != 2 ] && [ ! -d "$WORK/mock/catalogs/b2_ch01_lab" ] && [ -d "$WORK/mock/catalogs/b2_ch01_other" ] \
   && [ "$(grep -c '^catalogs delete --force b2_ch01_other' "$WORK/mock/calls.log")" = 0 ]; then
  ok "Test 3 partial setup: up.sh exit $rc_up, down.sh exit $rc_down, deleted b2_ch01_lab only; b2_ch01_other kept (catalogs now: $(catalogs))"
else
  bad "Test 3 partial setup: up=$rc_up down=$rc_down catalogs=$(catalogs)"; cat "$WORK/t3-up.log" "$WORK/t3-down.log"
fi

# Test 4: happy path.
fresh ws-a.cloud.databricks.com
( cd "$WORK/infra/b2-ch01" && bash up.sh ) > "$WORK/t4-up.log" 2>&1; rc_up=$?
( cd "$WORK/infra/b2-ch01" && bash down.sh ) > "$WORK/t4-down.log" 2>&1; rc_down=$?
if [ "$rc_up" = 0 ] && [ "$rc_down" = 0 ] && grep -q 'TEARDOWN PASSED' "$WORK/t4-down.log" && [ -z "$(catalogs)" ]; then
  ok "Test 4 happy path: up.sh exit 0, down.sh exit 0, TEARDOWN PASSED, no catalog left"
else
  bad "Test 4 happy path: up=$rc_up down=$rc_down"; cat "$WORK/t4-up.log" "$WORK/t4-down.log"
fi

# Test 5: a missing target record fails closed.
fresh ws-a.cloud.databricks.com
( cd "$WORK/infra/b2-ch01" && bash up.sh ) > /dev/null 2>&1
rm -f "$WORK/infra/b2-ch01/.state/target.txt"
( cd "$WORK/infra/b2-ch01" && bash down.sh ) > "$WORK/t5.log" 2>&1; rc_down=$?
if [ "$rc_down" != 0 ] && [ "$(deletes)" = 0 ]; then ok "Test 5 missing target.txt: down.sh exit $rc_down, nothing deleted"
else bad "Test 5: down=$rc_down deletes=$(deletes)"; cat "$WORK/t5.log"; fi

# Test 6: CLI 1.33 style. workspace_id is a multi-line object; up.sh must record the plain id, and down.sh must pass.
fresh ws-a.cloud.databricks.com
touch "$WORK/mock/wsid-object"
( cd "$WORK/infra/b2-ch01" && bash up.sh ) > "$WORK/t6-up.log" 2>&1; rc_up=$?
rec="$(cat "$WORK/infra/b2-ch01/.state/target.txt" 2>/dev/null)"
( cd "$WORK/infra/b2-ch01" && bash down.sh ) > "$WORK/t6-down.log" 2>&1; rc_down=$?
if [ "$rc_up" = 0 ] && [ "$rec" = "databricks host=ws-a.cloud.databricks.com workspace=111" ] && [ "$rc_down" = 0 ] \
   && grep -q 'TEARDOWN PASSED' "$WORK/t6-down.log" && [ -z "$(catalogs)" ]; then
  ok "Test 6 object workspace_id: target.txt [$rec], down.sh exit 0, TEARDOWN PASSED"
else
  bad "Test 6 object workspace_id: up=$rc_up down=$rc_down target=[$rec]"; cat "$WORK/t6-up.log" "$WORK/t6-down.log"
fi

# Test 7: a target.txt left by the earlier bug (multi-line object) is still understood, in the same workspace.
fresh ws-a.cloud.databricks.com
touch "$WORK/mock/wsid-object"
( cd "$WORK/infra/b2-ch01" && bash up.sh ) > /dev/null 2>&1
printf 'databricks host=ws-a.cloud.databricks.com workspace={\r\n  "value": "111",\r\n  "source": {\r\n    "type": "config file"\r\n  }\r\n}\r\n' > "$WORK/infra/b2-ch01/.state/target.txt"
( cd "$WORK/infra/b2-ch01" && bash down.sh ) > "$WORK/t7.log" 2>&1; rc_down=$?
if [ "$rc_down" = 0 ] && grep -q 'TEARDOWN PASSED' "$WORK/t7.log" && [ -z "$(catalogs)" ]; then
  ok "Test 7 old multi-line target.txt, same workspace: down.sh exit 0, TEARDOWN PASSED"
else bad "Test 7: down=$rc_down"; cat "$WORK/t7.log"; fi

# Test 8: the same old multi-line target.txt, but the CLI now points at another workspace: refuse, delete nothing.
fresh ws-a.cloud.databricks.com
touch "$WORK/mock/wsid-object"
( cd "$WORK/infra/b2-ch01" && bash up.sh ) > /dev/null 2>&1
printf 'databricks host=ws-a.cloud.databricks.com workspace={\n  "value": "111",\n  "source": {}\n}\n' > "$WORK/infra/b2-ch01/.state/target.txt"
echo 222 > "$WORK/mock/wsid"
( cd "$WORK/infra/b2-ch01" && bash down.sh ) > "$WORK/t8.log" 2>&1; rc_down=$?
if [ "$rc_down" = 2 ] && [ "$(deletes)" = 0 ] && [ -d "$WORK/mock/catalogs/b2_ch01_lab" ]; then
  ok "Test 8 old multi-line target.txt, other workspace: down.sh exit 2, nothing deleted"
else bad "Test 8: down=$rc_down deletes=$(deletes)"; cat "$WORK/t8.log"; fi

echo "RESULT: $PASS passed, $FAIL failed"
[ "$FAIL" = 0 ]
