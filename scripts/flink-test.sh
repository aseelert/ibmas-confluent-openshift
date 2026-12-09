#!/usr/bin/env bash
# Create a CMF environment "retail-demo" in namespace confluent and deploy the Flink example job StateMachineExample (stateless).
# Uses the CMF REST API through the OpenShift route (no Confluent CLI needed). 
set -euo pipefail
NS=confluent
. "$(dirname "$0")/connect.sh"
IMG=confluentinc/cp-flink:2.0.2-cp5-java17      # Flink 2.0.x line, same family as the Confluent guide (2.0.1-cp1)
HOST=$(oc get route cmf -n $NS -o jsonpath='{.spec.host}')
# If the route host does not resolve from here (private DNS), pin it to the router node IP.
RES=()
if ! python3 -c "import socket,sys; socket.gethostbyname(sys.argv[1])" "$HOST" 2>/dev/null; then
  RES=(--resolve "$HOST:443:$(oc get pods -n openshift-ingress -o jsonpath='{.items[0].status.hostIP}')")
fi
api() { local m=$1 p=$2 b=${3:-}
        if [ -n "$b" ]; then curl -sk -m 30 -X "$m" -H 'Content-Type: application/json' -d "$b" -w '\nHTTP %{http_code}\n' "${RES[@]}" "https://$HOST$p"
        else curl -sk -m 30 -X "$m" -w '\nHTTP %{http_code}\n' "${RES[@]}" "https://$HOST$p"; fi; }
echo "== environment"; api POST /cmf/api/v1/environments '{"name":"retail-demo","kubernetesNamespace":"confluent"}'
echo "== application"
api POST /cmf/api/v1/environments/retail-demo/applications "{
 \"apiVersion\":\"cmf.confluent.io/v1\",\"kind\":\"FlinkApplication\",\"metadata\":{\"name\":\"basic-example\"},
 \"spec\":{\"flinkVersion\":\"v2_0\",\"image\":\"$IMG\",\"serviceAccount\":\"flink\",
  \"flinkConfiguration\":{\"taskmanager.numberOfTaskSlots\":\"2\"},
  \"job\":{\"jarURI\":\"local:///opt/flink/examples/streaming/StateMachineExample.jar\",\"parallelism\":1,\"state\":\"running\",\"upgradeMode\":\"stateless\"},
  \"jobManager\":{\"resource\":{\"cpu\":0.5,\"memory\":\"1024m\"}},
  \"taskManager\":{\"resource\":{\"cpu\":1,\"memory\":\"1024m\"}}}}"
