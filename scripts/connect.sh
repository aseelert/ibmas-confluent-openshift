#!/usr/bin/env bash
# Source this file: it makes sure `oc` talks to the cluster, using whatever access is configured.
#   source scripts/connect.sh
# Order: existing oc login -> KUBECONFIG -> OCP_API + OCP_TOKEN -> OCP_API + OCP_USER + OCP_PASSWORD.
# Reads env/cluster.env if it exists. Never prints or stores a secret.
_root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
_requested_api=${CFCTL_OCP_SERVER:-}
_input_user=${OCP_USER:-${OCP_USERNAME:-}}
_input_password=${OCP_PASSWORD:-}
_input_token=${OCP_TOKEN:-}
# secrets/credentials.env (git-ignored, copied from the ibmas-upgrade-watsonx repo) is the default source of OCP_USERNAME / OCP_PASSWORD.
[ -f "$_root/secrets/credentials.env" ] && . "$_root/secrets/credentials.env"
# env/cluster.env is read last, so values set there win.
[ -f "$_root/env/cluster.env" ] && . "$_root/env/cluster.env"
export STACK_PASSWORD="${STACK_PASSWORD:-confluent}"
# OCP_USERNAME (credentials.env style) is accepted as an alias for OCP_USER.
: "${OCP_USER:=${OCP_USERNAME:-}}"
_file_api=${OCP_API:-}
if [ -n "$_requested_api" ] && [ "${_file_api%/}" != "${_requested_api%/}" ]; then
  # Credentials from a project file are scoped to that project's API.
  OCP_API=$_requested_api OCP_USER=$_input_user OCP_PASSWORD=$_input_password OCP_TOKEN=$_input_token
fi
[ -z "${CFCTL_OCP_USER:-}" ] || OCP_USER=$CFCTL_OCP_USER
if [ -n "${CFCTL_OCP_PASSWORD:-}" ]; then
  OCP_PASSWORD=$CFCTL_OCP_PASSWORD OCP_TOKEN=
fi
command -v oc >/dev/null || { echo "STOP: oc not found in PATH"; return 1 2>/dev/null || exit 1; }
# Log in when not logged in at all, or when oc points at a different server than OCP_API (e.g. a local kube context).
if ! oc whoami >/dev/null 2>&1 || { [ -n "${OCP_API:-}" ] && [ "$(oc whoami --show-server 2>/dev/null)" != "$OCP_API" ]; }; then
  if [ -n "${OCP_API:-}" ] && [ -n "${OCP_TOKEN:-}" ]; then
    oc login --server="$OCP_API" --token="$OCP_TOKEN" --insecure-skip-tls-verify=true >/dev/null || return 1
  elif [ -n "${OCP_API:-}" ] && [ -n "${OCP_USER:-}" ] && [ -n "${OCP_PASSWORD:-}" ]; then
    oc login "$OCP_API" -u "$OCP_USER" -p "$OCP_PASSWORD" --insecure-skip-tls-verify=true >/dev/null || return 1
  fi
fi
oc whoami >/dev/null 2>&1 || { echo "STOP: oc is not logged in. Set KUBECONFIG, or OCP_API with OCP_TOKEN or OCP_USER/OCP_PASSWORD (see env/cluster.env.example)."; return 1 2>/dev/null || exit 1; }
_active_api=$(oc whoami --show-server) || return 1
if [ -n "${OCP_API:-}" ] && [ "${_active_api%/}" != "${OCP_API%/}" ]; then
  echo "STOP: active OpenShift server $_active_api differs from target $OCP_API" >&2
  return 1
fi
echo "oc: $(oc whoami) @ $_active_api"
