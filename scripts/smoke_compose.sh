#!/usr/bin/env bash
# Compose smoke: starts the database, runs the one-shot migrate gate and checks what it
# left behind. CI runs it over the repo's compose file, and the release job over the
# release's own, so both gates are this one.
#
#   scripts/smoke_compose.sh -f docker-compose.yml [-f override.yml]
#
# The arguments go to `docker compose`. The credentials are throwaway ones, the project
# is rs-smoke (never a deployment's) and its containers and volume are removed at the end.
# Whatever the files say to build is built first; a release's file says nothing. Building
# the repo's file retags the local rocketstocks-v2 image, whatever the project, so do not
# run that on a host whose stack runs that image.
set -euo pipefail

env_file=$(mktemp)
cat > "$env_file" <<'ENV'
RS_DB_PASSWORD=ci-smoke-superuser-0000
RS_DB_PASSWORD_INGEST=ci-password-ingest-0000
RS_DB_PASSWORD_BOT=ci-password-bot-000000
RS_DB_PASSWORD_SERVE=ci-password-serve-0000
RS_EDGAR_USER_AGENT=RocketStocks ci@example.com
ENV

ARGS=("$@")
compose() {
  docker compose -p rs-smoke --env-file "$env_file" "${ARGS[@]}" "$@"
}

finish() {
  local status=$?
  if (( status != 0 )); then
    compose logs --no-color || true
  fi
  compose down -v || true
  rm -f "$env_file"
  exit "$status"
}

trap finish EXIT

compose config -q
compose build
# Starts timescaledb, waits for its healthcheck, then upgrades and applies the roles.
compose run --rm migrate
# The schema is at head and matches the models.
compose run --rm --no-deps migrate python -m rs_migrate current
compose run --rm --no-deps migrate python -m rs_migrate check
# The roles step is idempotent.
compose run --rm --no-deps migrate python -m rs_migrate roles
