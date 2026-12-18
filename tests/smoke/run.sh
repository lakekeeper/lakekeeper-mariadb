#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
PROJECT="${LAKEKEEPER_SMOKE_PROJECT:-lakekeeper-smoke-$(date +%Y%m%d%H%M%S)-$$}"
export LAKEKEEPER_SMOKE_IMAGE="${LAKEKEEPER_SMOKE_IMAGE:-lakekeeper-mariadb-smoke:local}"
export LAKEKEEPER_SMOKE_CLIENT_IMAGE="${LAKEKEEPER_SMOKE_CLIENT_IMAGE:-lakekeeper-mariadb-smoke-client:local}"
COMPOSE=(docker compose --env-file /dev/null -p "$PROJECT" -f "$SCRIPT_DIR/compose.yaml")

if ! docker buildx version >/dev/null 2>&1; then
    export DOCKER_BUILDKIT=0
fi

"${COMPOSE[@]}" config --quiet
if [[ -n "$("${COMPOSE[@]}" ps --all --quiet)" ]] || docker volume inspect "${PROJECT}_smoke-state" >/dev/null 2>&1; then
    printf 'Project %s already exists; choose a new LAKEKEEPER_SMOKE_PROJECT.\n' "$PROJECT" >&2
    exit 1
fi

finish() {
    local status=$?
    if (( status != 0 )); then
        "${COMPOSE[@]}" logs --no-color --tail=80 >&2 || true
    fi
    printf '\nProject: %s\nContainers and volumes are preserved.\n' "$PROJECT"
    printf 'Inspect: docker compose -p %q -f %q ps --all\n' "$PROJECT" "$SCRIPT_DIR/compose.yaml"
    printf 'Stop: docker compose -p %q -f %q stop\n' "$PROJECT" "$SCRIPT_DIR/compose.yaml"
    return "$status"
}
trap finish EXIT

printf 'Testing candidate %s with PostgreSQL and MariaDB\n' "$(git -C "$ROOT" describe --always --dirty)"
docker build --target lakekeeper -f "$SCRIPT_DIR/smoke.Dockerfile" -t "$LAKEKEEPER_SMOKE_IMAGE" "$ROOT"
docker build --target smoke -f "$SCRIPT_DIR/smoke.Dockerfile" -t "$LAKEKEEPER_SMOKE_CLIENT_IMAGE" "$ROOT"
"${COMPOSE[@]}" up -d --wait --wait-timeout 240 lakekeeper-pg lakekeeper-mariadb
printf '\nChecking migration idempotency on both backends...\n'
"${COMPOSE[@]}" run --rm --no-deps migrate-pg
"${COMPOSE[@]}" run --rm --no-deps migrate-mariadb
"${COMPOSE[@]}" run --rm --no-deps smoke create

"${COMPOSE[@]}" restart lakekeeper-pg lakekeeper-mariadb
"${COMPOSE[@]}" up -d --no-deps --wait --wait-timeout 120 lakekeeper-pg lakekeeper-mariadb
"${COMPOSE[@]}" run --rm --no-deps smoke verify

"${COMPOSE[@]}" stop lakekeeper-pg lakekeeper-mariadb
"${COMPOSE[@]}" restart postgres mariadb
"${COMPOSE[@]}" up -d --no-deps --wait --wait-timeout 120 postgres mariadb
"${COMPOSE[@]}" up -d --no-deps --wait --wait-timeout 120 lakekeeper-pg lakekeeper-mariadb
"${COMPOSE[@]}" run --rm --no-deps smoke verify
"${COMPOSE[@]}" run --rm --no-deps smoke append
"${COMPOSE[@]}" run --rm --no-deps smoke cleanup
printf '\nPASS: B (PostgreSQL) and C (MariaDB), including restart persistence.\n'
