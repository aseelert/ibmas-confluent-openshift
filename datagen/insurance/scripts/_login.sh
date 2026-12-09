#!/usr/bin/env bash
# Source this: always logs in with the credentials from env/cluster.env (OCP_API + OCP_USERNAME/OCP_PASSWORD or OCP_TOKEN),
# into a private temporary kubeconfig. Whatever KUBECONFIG or `oc` context the user has is neither used nor changed.
_r=$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)
[ -f "$_r/secrets/credentials.env" ] && . "$_r/secrets/credentials.env"
[ -f "$_r/env/cluster.env" ] && . "$_r/env/cluster.env" || { echo "STOP: env/cluster.env missing"; exit 1; }
: "${OCP_USER:=${OCP_USERNAME:-}}"
export KUBECONFIG=$(mktemp -t datagen-kubeconfig.XXXXXX); trap 'rm -f "$KUBECONFIG"' EXIT
if [ -n "${OCP_API:-}" ] && [ -n "${OCP_TOKEN:-}" ]; then oc login --server="$OCP_API" --token="$OCP_TOKEN" --insecure-skip-tls-verify=true >/dev/null
elif [ -n "${OCP_API:-}" ] && [ -n "${OCP_USER:-}" ] && [ -n "${OCP_PASSWORD:-}" ]; then oc login "$OCP_API" -u "$OCP_USER" -p "$OCP_PASSWORD" --insecure-skip-tls-verify=true >/dev/null
else echo "STOP: set OCP_API with OCP_TOKEN or OCP_USERNAME/OCP_PASSWORD in env/cluster.env"; exit 1; fi
echo "oc: $(oc whoami) @ $(oc whoami --show-server)"
