#!/usr/bin/env bash

log() {
  printf '[ci] %s\n' "$*"
}

error() {
  printf '[ci][error] %s\n' "$*" >&2
}

require_cmd() {
  if ! command -v "$1" >/dev/null 2>&1; then
    error "Missing required command: $1"
    exit 1
  fi
}

# Pull and build the images for the given compose services (and their
# dependencies) with retries, then start them. Images come from external
# registries and mirrors (Docker Hub, Maven Central, Ubuntu apt, PyPI), whose
# transient outages would otherwise fail the job. Arguments are passed to
# `docker compose up -d`; those not starting with "-" are treated as services.
compose_up_with_retry() {
  local attempts="${COMPOSE_BUILD_ATTEMPTS:-3}"
  local delay="${COMPOSE_BUILD_RETRY_DELAY:-20}"
  local services=()
  local arg attempt

  for arg in "$@"; do
    case "$arg" in
      -*) ;;
      *) services+=("$arg") ;;
    esac
  done

  for attempt in $(seq 1 "$attempts"); do
    if docker compose pull --quiet --ignore-buildable --include-deps "${services[@]}" \
      && docker compose build --with-dependencies "${services[@]}"; then
      docker compose up -d "$@"
      return
    fi
    if [ "$attempt" -lt "$attempts" ]; then
      log "Image pull or build failed (attempt ${attempt}/${attempts}); retrying in ${delay}s"
      sleep "$delay"
    fi
  done

  error "Image pull or build failed after ${attempts} attempts: ${services[*]}"
  return 1
}

wait_for_http() {
  local url="$1"
  local timeout_seconds="${2:-120}"
  local interval_seconds="${3:-2}"
  local elapsed=0

  while [ "$elapsed" -lt "$timeout_seconds" ]; do
    if curl -fsS "$url" >/dev/null 2>&1; then
      return 0
    fi
    sleep "$interval_seconds"
    elapsed=$((elapsed + interval_seconds))
  done

  error "Timed out waiting for $url after ${timeout_seconds}s"
  return 1
}
