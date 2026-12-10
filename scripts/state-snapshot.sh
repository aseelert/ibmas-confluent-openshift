#!/usr/bin/env bash
# Print a stable list of what exists in namespace confluent (names only, no generated hashes), to compare two states:
#   scripts/state-snapshot.sh > before.txt ; ... rebuild ... ; scripts/state-snapshot.sh > after.txt ; diff before.txt after.txt
set -euo pipefail
NS=${NS:-confluent}
. "$(dirname "${BASH_SOURCE[0]}")/connect.sh" >/dev/null
hash_re='[-][0-9a-f]{8,10}(-[a-z0-9]{5})?$|-[0-9]{8,}$|^cmf-stmt-plan-|^sh\.helm\.release|^cmf-env-key-'
for k in deploy sts cronjob svc route secret cm pvc networkpolicy podmonitor prometheusrule pdb sa rolebinding \
         kafka kraftcontroller schemaregistry connect controlcenter connector kafkatopic flinkdeployment; do
  oc get "$k" -n "$NS" --no-headers -o custom-columns=N:.metadata.name 2>/dev/null | grep -Ev -e "$hash_re" | sed "s/^/$k /" || true
done | sort
echo "--- helm"; helm list -n "$NS" -q 2>/dev/null | sort
echo "--- cmf statements"
for e in retail-demo insurance-demo; do
  NS=$NS bash "$(dirname "${BASH_SOURCE[0]}")/cmf-api.sh" GET "/environments/$e/statements" 2>/dev/null | python3 -c '
import sys,json,re
t=sys.stdin.read();t=t[:t.rfind("\nHTTP")]
try:
  d=json.loads(t)
  for s in d.get("items",[]): print(sys.argv[1], s["metadata"]["name"], s.get("status",{}).get("phase"))
except Exception: pass' "$e"
done | sort
echo "--- connectors"
. "$(dirname "${BASH_SOURCE[0]}")/lib/ui.sh"
pod_get "$NS" connect-0 connect "https://connect-0.connect.$NS.svc.cluster.local:8083/connectors?expand=status" 15 | python3 -c '
import sys,json
try:
  for n,v in sorted(json.load(sys.stdin).items()): print(n, v["status"]["connector"]["state"], [t["state"] for t in v["status"]["tasks"]])
except Exception: pass'
echo "--- topics"
bash "$(dirname "${BASH_SOURCE[0]}")/kafka-admin.sh" >/dev/null 2>&1 || true
oc exec -n "$NS" kafka-0 -c kafka -- kafka-topics --bootstrap-server "kafka-0.kafka.$NS.svc.cluster.local:9092" --command-config /tmp/admin.properties --list 2>/dev/null | sort || true
