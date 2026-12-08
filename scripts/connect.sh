#!/usr/bin/env bash
# Source this file: it makes sure `oc` talks to the cluster, using whatever access is configured.
#   source scripts/connect.sh
# Order: existing oc login -> KUBECONFIG -> OCP_API + OCP_TOKEN -> OCP_API + OCP_USER + OCP_PASSWORD.
# Reads env/cluster.env if it exists. Never prints or stores a secret.
_root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
[ -f "$_root/env/cluster.env" ] && . "$_root/env/cluster.env"
command -v oc >/dev/null || { echo "STOP: oc not found in PATH"; return 1 2>/dev/null || exit 1; }
if ! oc whoami >/dev/null 2>&1; then
  if [ -n "${OCP_API:-}" ] && [ -n "${OCP_TOKEN:-}" ]; then
    oc login --server="$OCP_API" --token="$OCP_TOKEN" --insecure-skip-tls-verify=true >/dev/null
  elif [ -n "${OCP_API:-}" ] && [ -n "${OCP_USER:-}" ] && [ -n "${OCP_PASSWORD:-}" ]; then
    oc login "$OCP_API" -u "$OCP_USER" -p "$OCP_PASSWORD" --insecure-skip-tls-verify=true >/dev/null
  fi
fi
oc whoami >/dev/null 2>&1 || { echo "STOP: oc is not logged in. Set KUBECONFIG, or OCP_API with OCP_TOKEN or OCP_USER/OCP_PASSWORD (see env/cluster.env.example)."; return 1 2>/dev/null || exit 1; }
echo "oc: $(oc whoami) @ $(oc whoami --show-server)"
