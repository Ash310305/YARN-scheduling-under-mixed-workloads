#!/usr/bin/env bash
set -euo pipefail

SCHEDULER="${1:-}"
MODE="${2:-restart}" # restart | up | none

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
DOCKER_DIR="${PROJECT_ROOT}/docker"
COMPOSE_FILE="${DOCKER_DIR}/docker-compose.yml"
ENV_FILE="${DOCKER_DIR}/env/cluster.env"
BASE_CFG_DIR="${PROJECT_ROOT}/config/base"
SCHED_CFG_DIR="${PROJECT_ROOT}/config/schedulers/${SCHEDULER}"
ACTIVE_CFG_DIR="${PROJECT_ROOT}/config/active"

usage() {
  echo "Usage: $0 <fifo|capacity|fair> [restart|up|none]"
  echo "  restart (default): copies configs to config/active and restarts YARN daemons"
  echo "  up               : copies configs to config/active and runs docker compose up -d"
  echo "  none             : copies configs to config/active without touching containers"
  exit 1
}

if [[ -z "${SCHEDULER}" ]]; then
  usage
fi

case "${SCHEDULER}" in
  fifo|capacity|fair) ;;
  *)
    echo "Error: Unsupported scheduler '${SCHEDULER}'. Choose one of: fifo, capacity, fair."
    usage
    ;;
esac

if [[ ! -d "${SCHED_CFG_DIR}" ]]; then
  echo "Error: Missing scheduler directory: ${SCHED_CFG_DIR}"
  exit 1
fi

# Detect Docker Compose CLI
if docker compose version >/dev/null 2>&1; then
  COMPOSE_CMD=(docker compose)
elif command -v docker-compose >/dev/null 2>&1; then
  COMPOSE_CMD=(docker-compose)
else
  echo "Error: Neither 'docker compose' nor 'docker-compose' was found in PATH."
  exit 1
fi

COMPOSE_ARGS=(-f "${COMPOSE_FILE}")
if [[ -f "${ENV_FILE}" ]]; then
  COMPOSE_ARGS+=(--env-file "${ENV_FILE}")
fi

mkdir -p "${ACTIVE_CFG_DIR}"

# 1. Copy base Hadoop XML configs
for base_file in core-site.xml hdfs-site.xml mapred-site.xml; do
  if [[ ! -f "${BASE_CFG_DIR}/${base_file}" ]]; then
    echo "Error: Missing base config file: ${BASE_CFG_DIR}/${base_file}"
    exit 1
  fi
  cp "${BASE_CFG_DIR}/${base_file}" "${ACTIVE_CFG_DIR}/${base_file}"
done

# 2. Copy scheduler-specific yarn-site.xml
if [[ ! -f "${SCHED_CFG_DIR}/yarn-site.xml" ]]; then
  echo "Error: Missing ${SCHED_CFG_DIR}/yarn-site.xml"
  exit 1
fi
cp "${SCHED_CFG_DIR}/yarn-site.xml" "${ACTIVE_CFG_DIR}/yarn-site.xml"

# 3. Copy scheduler queue/allocation files and ensure unused bind-mount targets exist as valid XML
EMPTY_XML='<?xml version="1.0" encoding="UTF-8"?><configuration/>'
EMPTY_FAIR_XML='<?xml version="1.0" encoding="UTF-8"?><allocations/>'

if [[ -f "${SCHED_CFG_DIR}/capacity-scheduler.xml" ]]; then
  cp "${SCHED_CFG_DIR}/capacity-scheduler.xml" "${ACTIVE_CFG_DIR}/capacity-scheduler.xml"
elif [[ ! -f "${ACTIVE_CFG_DIR}/capacity-scheduler.xml" ]]; then
  printf '%s\n' "${EMPTY_XML}" > "${ACTIVE_CFG_DIR}/capacity-scheduler.xml"
fi

if [[ -f "${SCHED_CFG_DIR}/fair-scheduler.xml" ]]; then
  cp "${SCHED_CFG_DIR}/fair-scheduler.xml" "${ACTIVE_CFG_DIR}/fair-scheduler.xml"
elif [[ ! -f "${ACTIVE_CFG_DIR}/fair-scheduler.xml" ]]; then
  printf '%s\n' "${EMPTY_FAIR_XML}" > "${ACTIVE_CFG_DIR}/fair-scheduler.xml"
fi

echo "Applied '${SCHEDULER}' configuration to ${ACTIVE_CFG_DIR}"

# 4. Apply container state change
case "${MODE}" in
  none)
    echo "Skipping container actions (mode=none)."
    ;;
  up)
    echo "Starting/updating cluster with Docker Compose..."
    "${COMPOSE_CMD[@]}" "${COMPOSE_ARGS[@]}" up -d
    ;;
  restart)
    echo "Restarting YARN ResourceManager and NodeManagers..."
    "${COMPOSE_CMD[@]}" "${COMPOSE_ARGS[@]}" restart resourcemanager nodemanager1 nodemanager2
    ;;
  *)
    echo "Error: Unsupported mode '${MODE}'. Choose one of: restart, up, none."
    usage
    ;;
esac

echo "Done. Check YARN UI at http://localhost:8088"