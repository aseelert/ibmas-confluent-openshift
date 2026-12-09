#!/usr/bin/env bash
# Call the CMF REST API through the OpenShift route.
#   scripts/cmf-api.sh GET  /environments
#   scripts/cmf-api.sh POST /catalogs/kafka flink-sql/catalog.json
# Path is relative to /cmf/api/v1. If the route host does not resolve here, it is pinned to the router node IP.
set -euo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/connect.sh" >/dev/null
M=${1:?method}; P=${2:?path}; F=${3:-}
HOST=$(oc get route cmf -n confluent -o jsonpath='{.spec.host}')
RES=()
python3 -c "import socket,sys; socket.gethostbyname(sys.argv[1])" "$HOST" 2>/dev/null || RES=(--resolve "$HOST:443:$(oc get pods -n openshift-ingress -o jsonpath='{.items[0].status.hostIP}')")
A=(-sk -m 60 -X "$M" -w '\nHTTP %{http_code}\n' "${RES[@]}")
[ -n "$F" ] && A+=(-H 'Content-Type: application/json' -d "@$F")
response=$(curl "${A[@]}" "https://$HOST/cmf/api/v1$P") || exit $?
code=${response##*HTTP }
case "$code:$M:${CMF_ALLOW_NOT_FOUND:-0}" in
  2??:*|404:DELETE:*|404:GET:1) printf '%s\n' "$response";;
  *) printf 'CMF %s %s returned HTTP %s\n' "$M" "$P" "$code" >&2; exit 1;;
esac
