#!/usr/bin/env bash
# Create the insurance Flink SQL pipeline in CMF: sink tables, then the streaming statements.
#   scripts/flink-setup.sh            apply what does not exist yet
#   scripts/flink-setup.sh --recreate stop and delete the insurance-* statements first (needed after changing the SQL)
#   scripts/flink-setup.sh --kafka    also merge the direct Kafka feed (insurance.bronze.customers_direct) - only when the generator sends to Kafka as Avro
# Reuses the platform scripts: ../../../scripts/cmf-api.sh (route + REST), same environment retail-demo, catalog, database and compute pool.
set -euo pipefail
D=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd); ROOT=$(cd "$D/../.." && pwd)
. "$(dirname "${BASH_SOURCE[0]}")/_login.sh"
SQL="$D/flink-sql"; ENV=retail-demo
api() { bash "$ROOT/scripts/cmf-api.sh" "$@"; }
RECREATE=0; KAFKA=0
for a in "$@"; do case $a in --recreate) RECREATE=1;; --kafka) KAFKA=1;; *) echo "unknown option $a"; exit 2;; esac; done

submit() { # submit <name> <sql-file> : create the statement if missing, then wait for RUNNING/COMPLETED
  local n=$1 f=$2 t out ph
  if [ "$(api GET "/environments/$ENV/statements/$n" | tail -1 | awk '{print $2}')" = 200 ]; then echo "statement $n: exists"; return; fi
  t=$(mktemp)
  python3 - "$n" "$f" > "$t" <<'PY'
import json, sys
n, f = sys.argv[1:3]
print(json.dumps({"apiVersion": "cmf.confluent.io/v1", "kind": "Statement", "metadata": {"name": n},
  "spec": {"statement": open(f).read().strip(), "computePoolName": "retail-sql-pool",
           "properties": {"sql.current-catalog": "retail-catalog", "sql.current-database": "retail",
                          "table.exec.state.ttl": "24 h", "table.exec.sink.not-null-enforcer": "drop"}}}))
PY
  api POST "/environments/$ENV/statements" "$t" | tail -1; rm -f "$t"
  for _ in $(seq 1 60); do
    out=$(api GET "/environments/$ENV/statements/$n" | sed '$d')
    ph=$(echo "$out" | python3 -c "import sys,json; d=json.load(sys.stdin); print(d['status']['phase'], '-', d['status'].get('detail') or '')")
    echo "$n: $ph"
    case "$ph" in RUNNING*|COMPLETED*) return;; FAILED*|STOPPED*) echo "STOP: $n failed"; exit 1;; esac
    sleep 6
  done
  echo "STOP: $n did not reach RUNNING"; exit 1
}

if [ $RECREATE = 1 ]; then
  for n in insurance-aggregate insurance-policies insurance-violations-postgres insurance-violations-kafka insurance-customers-postgres insurance-customers-kafka \
           insurance-create-curated-customers insurance-create-curated-policies insurance-create-violations insurance-create-aggregate; do
    api DELETE "/environments/$ENV/statements/$n" | tail -1 || true
  done
  sleep 10
fi

oc apply -f "$D/openshift/flink-topics.yaml"
work=$(mktemp -d); trap 'rm -rf "$work"' EXIT
render() { # render <template> <source> <out> : replace __SRC__/__BASE__ with sources/customers-<source>.sql
  python3 - "$1" "$2" "$3" "$SQL" <<'PY'
import sys
tpl, src, out, sql = sys.argv[1:5]
base = open(f"{sql}/sources/customers-{'postgres-cdc' if src == 'postgres' else 'kafka-direct'}.sql").read().strip()
open(out, "w").write(open(tpl).read().replace("__SOURCE__", src).replace("__SRC__", base).replace("__BASE__", base))
PY
}
submit insurance-create-curated-customers "$SQL/10-create-curated-customers.sql"
submit insurance-create-curated-policies "$SQL/11-create-curated-policies.sql"
submit insurance-create-violations "$SQL/12-create-governance-violations.sql"
submit insurance-create-aggregate "$SQL/13-create-quality-agg.sql"
render "$SQL/20-customers-merge.sql.tpl" postgres "$work/c-pg.sql"; submit insurance-customers-postgres "$work/c-pg.sql"
render "$SQL/21-violations.sql.tpl" postgres "$work/v-pg.sql";       submit insurance-violations-postgres "$work/v-pg.sql"
if [ $KAFKA = 1 ]; then
  render "$SQL/20-customers-merge.sql.tpl" kafka "$work/c-k.sql";    submit insurance-customers-kafka "$work/c-k.sql"
  render "$SQL/21-violations.sql.tpl" kafka "$work/v-k.sql";         submit insurance-violations-kafka "$work/v-k.sql"
fi
submit insurance-policies "$SQL/22-policies-enriched.sql"
submit insurance-aggregate "$SQL/23-quality-aggregate.sql"
echo "=== INSURANCE-FLINK-SETUP-DONE"
