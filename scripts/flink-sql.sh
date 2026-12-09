#!/usr/bin/env bash
# Submit one Flink SQL file as a CMF statement in environment env1 (catalog kafka-cat, database kafka-db, pool "pool") and print its phase.
#   scripts/flink-sql.sh <statement-name> <file.sql>      statement names: lowercase letters, digits, "-"
#   scripts/flink-sql.sh --delete <statement-name>        stop and delete a statement
set -euo pipefail
D=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
if [ "${1:-}" = "--delete" ]; then bash "$D/cmf-api.sh" DELETE "/environments/env1/statements/${2:?name}"; exit 0; fi
N=${1:?statement name}; F=${2:?sql file}
t=$(mktemp); trap 'rm -f "$t"' EXIT
python3 - "$N" "$F" > "$t" <<'PY'
import json,sys
n,f=sys.argv[1],sys.argv[2]
print(json.dumps({"apiVersion":"cmf.confluent.io/v1","kind":"Statement","metadata":{"name":n},
 "spec":{"statement":open(f).read().strip(),"computePoolName":"pool",
 "properties":{"sql.current-catalog":"kafka-cat","sql.current-database":"kafka-db"}}}))
PY
bash "$D/cmf-api.sh" POST /environments/env1/statements "$t" | tail -1
for i in $(seq 1 60); do
  out=$(bash "$D/cmf-api.sh" GET "/environments/env1/statements/$N" | sed '$d')
  ph=$(echo "$out" | python3 -c "import sys,json; d=json.load(sys.stdin); print(d['status']['phase'], '-', d['status'].get('detail'))")
  echo "$N: $ph"
  case "$ph" in RUNNING*|COMPLETED*|FAILED*|STOPPED*) break;; esac
  sleep 8
done
