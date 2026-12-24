#!/bin/sh
set -eu
cd "$(dirname "$0")/.."
mode=${1:-threshold}
case "$mode" in
  mappo|all) export COMPOSE_PROFILES=mappo ;;
  fixed|threshold|compare) export COMPOSE_PROFILES="" ;;
  *) echo "fixed | threshold | mappo | compare | all" >&2; exit 2 ;;
esac

mkdir -p results
docker compose --profile simulation build
docker compose up -d --wait --wait-timeout 240
case "$mode" in
  compare|all)
    set --
    if [ "$mode" = all ]; then set -- --mappo; fi
    docker compose run --rm --no-deps --entrypoint python producer scripts/run_experiments.py "$@" ;;
  *)
    docker compose run --rm --no-deps -e CONTROL_MODE="$mode" producer "${2:-normal}" --seed "${3:-42}" ;;
esac
