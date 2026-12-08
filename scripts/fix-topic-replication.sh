#!/usr/bin/env bash
# Raise topics with replication factor 1 to 2 (brokers 0 and 1) using kafka-reassign-partitions inside kafka-0.
# Usage: fix-topic-replication.sh topic [topic...]. 
set -euo pipefail
NS=confluent
. "$(dirname "$0")/connect.sh"
BS=localhost:9092
K="oc exec -i -n $NS kafka-0 -c kafka --"
for t in "$@"; do
  parts=$($K kafka-topics --bootstrap-server $BS --describe --topic "$t" | grep -E '^Topic:' | grep -oE 'PartitionCount: [0-9]+' | grep -oE '[0-9]+')
  python3 - "$t" "$parts" > /tmp/reassign-$t.json <<'PY'
import json,sys
t,n=sys.argv[1],int(sys.argv[2])
# partition p: leader alternates between brokers 0 and 1, the other broker is the second replica
print(json.dumps({"version":1,"partitions":[{"topic":t,"partition":p,"replicas":[p%2,(p+1)%2]} for p in range(n)]}))
PY
  echo "== $t: $parts partitions"; cat /tmp/reassign-$t.json | cut -c1-200
  $K sh -c "cat > /tmp/reassign.json" < /tmp/reassign-$t.json
  $K kafka-reassign-partitions --bootstrap-server $BS --reassignment-json-file /tmp/reassign.json --execute | tail -3
  for i in $(seq 1 30); do
    out=$($K kafka-reassign-partitions --bootstrap-server $BS --reassignment-json-file /tmp/reassign.json --verify)
    echo "$out" | grep -q "still in progress" || break; sleep 5
  done
  echo "$out" | tail -4
done
