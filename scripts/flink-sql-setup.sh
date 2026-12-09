#!/usr/bin/env bash
# Set up Flink SQL on the CDC topics through the CMF REST API. Safe to run again: anything that exists is skipped.
#   environment env1 -> Kafka catalog -> Kafka database -> compute pool -> tables -> topic replication 2 -> the two streaming statements
# Needs: CMF and its route (STEP=flink and STEP=routes), Kafka, Schema Registry and the CDC topics pg.public.* (STEP=cdc).
set -euo pipefail
D=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
. "$D/scripts/connect.sh" >/dev/null
NS=confluent
api() { bash "$D/scripts/cmf-api.sh" "$@"; }
code() { api "$@" | tail -1 | awk '{print $2}'; }
ensure() { # ensure <label> <get-path> <post-path> <json-file>
  local c; c=$(code GET "$2")
  if [ "$c" = 200 ]; then echo "$1: exists"; else echo "$1: creating"; api POST "$3" "$4" | tail -1; fi; }
rf() { oc exec -n $NS kafka-0 -c kafka -- kafka-topics --bootstrap-server localhost:9092 --describe --topic "$1" 2>/dev/null | grep -o 'ReplicationFactor: [0-9]*' | awk '{print $2}'; }
stmt() { # stmt <name> <sql file>: submit once, wait for the phase
  if [ "$(code GET "/environments/env1/statements/$1")" = 200 ]; then echo "statement $1: exists"; else bash "$D/scripts/flink-sql.sh" "$1" "$2"; fi; }

# environment env1 (also created by flink-test.sh)
t=$(mktemp); trap 'rm -f "$t"' EXIT
echo '{"name":"env1","kubernetesNamespace":"confluent"}' > "$t"
ensure "environment env1" /environments/env1 /environments "$t"
ensure "catalog kafka-cat" /catalogs/kafka/kafka-cat /catalogs/kafka "$D/flink-sql/catalog.json"
ensure "database kafka-db" /catalogs/kafka/kafka-cat/databases/kafka-db /catalogs/kafka/kafka-cat/databases "$D/flink-sql/database.json"
ensure "compute pool pool" /environments/env1/compute-pools/pool /environments/env1/compute-pools "$D/flink-sql/compute-pool.json"

stmt create-orders-flat "$D/flink-sql/statements/01-create-tables.sql"
stmt create-sales-by-country "$D/flink-sql/statements/03-create-sales-by-country.sql"
# CREATE TABLE makes the topic with replication factor 1 (Flink does not know the cluster default): raise it before the jobs write
for tp in orders_flat sales_by_country; do
  [ "$(rf $tp)" = 1 ] && { echo "raising $tp to replication factor 2"; bash "$D/scripts/fix-topic-replication.sh" $tp | tail -2; } || echo "$tp: replication factor $(rf $tp)"
done
stmt orders-flat-job "$D/flink-sql/statements/02-orders-flat.sql"
stmt sales-by-country-job "$D/flink-sql/statements/04-sales-by-country.sql"
echo "=== FLINK-SQL-SETUP-DONE"
