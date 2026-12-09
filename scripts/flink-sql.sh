#!/usr/bin/env bash
# Submit one Flink SQL file as a CMF statement in environment retail-demo (catalog retail-catalog, database retail, pool "retail-sql-pool") and print its phase.
#   scripts/flink-sql.sh <statement-name> <file.sql>      statement names: lowercase letters, digits, "-"
#   scripts/flink-sql.sh --delete <statement-name>        stop and delete a statement
set -euo pipefail
D=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
if [ "${1:-}" = "--delete" ]; then bash "$D/cmf-api.sh" DELETE "/environments/retail-demo/statements/${2:?name}"; exit 0; fi
N=${1:?statement name}; F=${2:?sql file}
t=$(mktemp); trap 'rm -f "$t"' EXIT
python3 - "$N" "$F" > "$t" <<'PY'
import json,sys
n,f=sys.argv[1],sys.argv[2]
print(json.dumps({"apiVersion":"cmf.confluent.io/v1","kind":"Statement","metadata":{"name":n},
 "spec":{"statement":open(f).read().strip(),"computePoolName":"retail-sql-pool",
 "properties":{"sql.current-catalog":"retail-catalog","sql.current-database":"retail"}}}))
PY
if [ "${FLINK_WAIT_ONLY:-0}" != 1 ]; then
  bash "$D/cmf-api.sh" POST /environments/retail-demo/statements "$t" | tail -1
fi
for _ in $(seq 1 60); do
  out=$(bash "$D/cmf-api.sh" GET "/environments/retail-demo/statements/$N" | sed '$d')
  ph=$(echo "$out" | python3 -c "import sys,json; d=json.load(sys.stdin); print(d['status']['phase'], '-', d['status'].get('detail'))")
  echo "$N: $ph"
  case "$ph" in
    RUNNING*|COMPLETED*) exit 0;;
    FAILED*|STOPPED*|CANCELED*|CANCELLED*) exit 1;;
  esac
  sleep 8
done
echo "STOP: $N did not reach RUNNING or COMPLETED" >&2
exit 1
