#!/usr/bin/env bash
# Run a command against a disposable Spanner Omni deployment.
# Usage: scripts/with-omni.sh cargo test --test integration --test ffi_lifecycle
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/backend.sh"
: "${1:?usage: $0 <command> [args...]}"

# Latest published release: https://docs.cloud.google.com/spanner-omni/download
start_container --pull always --name "${SPANNER_OMNI_CONTAINER:-spanner-adbc-omni}" \
  -p 127.0.0.1:15000:15000 \
  "${SPANNER_OMNI_IMAGE:-us-docker.pkg.dev/spanner-omni/images/spanner-omni:2026.r6.3}" \
  start-single-server --listen-addresses=0.0.0.0
omni=(docker exec "$container" /google/spanner/bin/spanner)
wait_for "${omni[@]}" databases list --timeout=20s
"${omni[@]}" databases create adbc-test --timeout=60s

unset SPANNER_EMULATOR_HOST SPANNER_GCP_DATABASE
export SPANNER_OMNI_ENDPOINT=http://localhost:15000
"$@"
