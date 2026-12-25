#!/usr/bin/env bash
# Sourced by the scripts that need a Spanner backend.

EMULATOR_IMAGE=gcr.io/cloud-spanner-emulator/emulator
containers=()

# Start a container that is removed on exit, and set $container to its ID.
# Usage: start_container <docker create arguments>
start_container() {
  # The images are public, so an empty config keeps a broken credential helper out of the way. It
  # has no contexts either, so name the active one's endpoint.
  local host
  host="$(docker context inspect --format '{{.Endpoints.docker.Host}}')"
  # Creating fails if the name is taken, so only containers of our own are ever removed. That
  # includes one that can't start because its port is in use.
  container="$(docker --host "$host" --config /nonexistent create "$@")"
  containers+=("$container")
  trap 'docker rm -fv "${containers[@]}" >/dev/null || true' EXIT
  docker start "$container" >/dev/null
}

# Retry a command until it succeeds.
wait_for() {
  local deadline=$((SECONDS + 120))
  until "$@" >/dev/null 2>&1; do
    if [ "$SECONDS" -ge "$deadline" ]; then
      docker logs "$container" >&2
      echo "not ready after 120s: $*" >&2
      exit 1
    fi
    sleep 0.5
  done
}

# Call a local HTTP API, whatever proxy the environment names.
request() {
  curl --noproxy '*' --max-time 10 -sSf -o /dev/null "$@"
}

start_emulator() {
  # The tests' admin client expects REST on 9020 when gRPC is on 9010.
  start_container --pull always --name "${SPANNER_EMULATOR_CONTAINER:-spanner-adbc-emulator}" \
    -p 127.0.0.1:9010:9010 -p 127.0.0.1:9020:9020 "$EMULATOR_IMAGE"
  wait_for request http://localhost:9020/v1/projects/emulator/instanceConfigs
  unset SPANNER_OMNI_ENDPOINT SPANNER_GCP_DATABASE
  export SPANNER_EMULATOR_HOST=localhost:9010
}

# Set ADBC_SPANNER_URI for the configured backend, or for a new emulator if there is none.
select_database() {
  if [ -z "${SPANNER_OMNI_ENDPOINT:-}${SPANNER_EMULATOR_HOST:-}${SPANNER_GCP_DATABASE:-}" ]; then
    start_emulator
  fi
  local path
  if [ -n "${SPANNER_OMNI_ENDPOINT:-}" ]; then
    path="projects/default/instances/default/databases/adbc-test"
    path+="?spanner.instance_type=omni&spanner.endpoint=$SPANNER_OMNI_ENDPOINT"
  elif [ -n "${SPANNER_EMULATOR_HOST:-}" ]; then
    path="projects/test-project/instances/test-instance/databases/adbc-test"
    local instances="http://${SPANNER_EMULATOR_HOST%:*}:9020/v1/projects/test-project/instances"
    # Creating either fails if it exists, so only the last request has to succeed.
    request "$instances" -d '{"instanceId": "test-instance", "instance": {"displayName": "adbc",
      "config": "projects/test-project/instanceConfigs/emulator-config", "nodeCount": 1}}' || true
    # shellcheck disable=SC2016  # The backticks quote a SQL identifier.
    request "$instances/test-instance/databases" \
      -d '{"createStatement": "CREATE DATABASE `adbc-test`"}' || true
    request "$instances/test-instance/databases/adbc-test"
  else
    local project instance database
    IFS=. read -r project instance database <<<"$SPANNER_GCP_DATABASE"
    path="projects/$project/instances/$instance/databases/$database"
  fi
  export ADBC_SPANNER_URI="spanner:///$path"
}
