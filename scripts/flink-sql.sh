#!/usr/bin/env bash
# Submit one Flink SQL file, defaulting to the retail environment, catalog, database and pool.
#   scripts/flink-sql.sh <statement-name> <file.sql> [compute-pool]
#   scripts/flink-sql.sh --delete <statement-name>        stop and delete a statement
set -euo pipefail
D=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
statements="/environments/${FLINK_ENVIRONMENT:-retail-demo}/statements"
if [ "${1:-}" = "--delete" ]; then bash "$D/cmf-api.sh" DELETE "$statements/${2:?name}"; exit 0; fi
N=${1:?statement name}; F=${2:?sql file}; POOL=${3:-retail-sql-pool}
t=$(mktemp); trap 'rm -f "$t"' EXIT
python3 - "$N" "$F" "$POOL" "${FLINK_CATALOG:-retail-catalog}" "${FLINK_DATABASE:-retail}" > "$t" <<'PY'
import json,sys
n,f,pool,catalog,database=sys.argv[1:]
print(json.dumps({"apiVersion":"cmf.confluent.io/v1","kind":"Statement","metadata":{"name":n},
 "spec":{"statement":open(f).read().strip(),"computePoolName":pool,
 "properties":{"sql.current-catalog":catalog,"sql.current-database":database}}}))
PY
if [ "${FLINK_WAIT_ONLY:-0}" != 1 ]; then
  bash "$D/cmf-api.sh" POST "$statements" "$t" | tail -1
fi
for _ in $(seq 1 60); do
  out=$(bash "$D/cmf-api.sh" GET "$statements/$N" | sed '$d')
  ph=$(printf '%s\n' "$out" | python3 -c '
import json, sys
statement = json.load(sys.stdin)
name = statement["metadata"]["name"]
actual_pool = statement["spec"]["computePoolName"]
if actual_pool != sys.argv[1]:
    sys.exit(f"{name} uses {actual_pool}; expected {sys.argv[1]}")
status = statement.get("status", {})
print(status.get("phase", "PENDING"), "-", status.get("detail", ""))
' "$POOL")
  echo "$N: $ph"
  case "$ph" in
    RUNNING*|COMPLETED*) exit 0;;
    FAILED*|STOPPED*|CANCELED*|CANCELLED*) exit 1;;
  esac
  sleep 8
done
echo "STOP: $N did not reach RUNNING or COMPLETED" >&2
exit 1
