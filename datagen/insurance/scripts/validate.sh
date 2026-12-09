#!/usr/bin/env bash
# Run the end-to-end validation inside the cluster (same code as the UI tab "Validate pipeline"), exit code 1 when a check fails.
#   scripts/validate.sh            human readable
#   scripts/validate.sh --json     JSON from the web API
set -euo pipefail
ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd); . "$(dirname "${BASH_SOURCE[0]}")/_login.sh"
if [ "${1:-}" = "--json" ]; then
  oc exec -n confluent deploy/insurance-datagen -- python -c "import urllib.request;print(urllib.request.urlopen('http://localhost:8087/api/validate',timeout=120).read().decode())"
else
  oc exec -n confluent deploy/insurance-datagen -- python -m app.cli validate
fi
