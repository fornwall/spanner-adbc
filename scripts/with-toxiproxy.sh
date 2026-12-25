#!/usr/bin/env bash
# Run transport-fault tests against an emulator behind Toxiproxy. Schema setup bypasses the proxy.
# Usage: scripts/with-toxiproxy.sh cargo test --test resilience
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/backend.sh"
: "${1:?usage: $0 <command> [args...]}"

listen_port="${TOXIPROXY_LISTEN_PORT:-8666}"
admin_port="${TOXIPROXY_ADMIN_PORT:-8475}"

start_container --pull always --name "${SPANNER_EMULATOR_CONTAINER:-adbc-emu-fault}" "$EMULATOR_IMAGE"
# Schema setup needs the emulator's own ports, 9010 and 9020. By container IP they stay free on the
# host, but only Linux hosts can reach it.
emulator="$(docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$container")"
wait_for request "http://$emulator:9020/v1/projects/emulator/instanceConfigs"

start_container --name "${TOXIPROXY_CONTAINER:-adbc-toxiproxy-fault}" \
  -p "127.0.0.1:$admin_port:8474" -p "127.0.0.1:$listen_port:8666" ghcr.io/shopify/toxiproxy
export TOXIPROXY_URL="http://127.0.0.1:$admin_port" TOXIPROXY_PROXY="${TOXIPROXY_PROXY:-spanner}"
wait_for request "$TOXIPROXY_URL/version"
request "$TOXIPROXY_URL/proxies" \
  -d "{\"name\": \"$TOXIPROXY_PROXY\", \"listen\": \"0.0.0.0:8666\", \"upstream\": \"$emulator:9010\"}"

unset SPANNER_OMNI_ENDPOINT SPANNER_GCP_DATABASE
export SPANNER_EMULATOR_HOST="127.0.0.1:$listen_port" SPANNER_EMULATOR_DIRECT="$emulator:9010"
"$@"
