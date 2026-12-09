#!/usr/bin/env bash
# Copy this repo to a bastion and run a script there inside tmux (survives a lost SSH connection).
#   scripts/on-bastion.sh scripts/install.sh              # STEP=... can be set in front
#   STEP=platform scripts/on-bastion.sh scripts/install.sh
# Needs BASTION=user@host (env/cluster.env). The bastion needs oc (logged in), helm and tmux.
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/.." && pwd)
[ -f "$ROOT/env/cluster.env" ] && . "$ROOT/env/cluster.env"
: "${BASTION:?set BASTION=user@host in env/cluster.env}"
DIR=${BASTION_DIR:-confluent-openshift}
SCRIPT=${1:?usage: on-bastion.sh scripts/<script>.sh [args]}; shift || true
SSH="ssh -o ServerAliveInterval=30"; SCP="scp -q"
if [ -n "${SSHPASS:-}" ]; then SSH="sshpass -e $SSH -o PubkeyAuthentication=no"; SCP="sshpass -e $SCP -o PubkeyAuthentication=no"; fi
git -C "$ROOT" ls-files -z --cached --others --exclude-standard -- README.md docs versions.env manifests flink-sql scripts datagen \
  | tar -C "$ROOT" -cf - --null -T - \
  | $SSH "$BASTION" "mkdir -p $DIR && tar -C $DIR -xf -"
$SSH -t "$BASTION" "cd $DIR && tmux new-session -A -s confluent \"STEP=${STEP:-all} bash $SCRIPT $* 2>&1 | tee -a install.log; echo; echo '--- finished, press Enter'; read\""
