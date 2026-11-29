#!/usr/bin/env bash
set -euo pipefail

NAMENODE_CONTAINER="${NAMENODE_CONTAINER:-hadoop-namenode}"
HDFS_BASE_DIR="${HDFS_BASE_DIR:-/benchmarks/input}"
LOCAL_TMP_DIR="${LOCAL_TMP_DIR:-/tmp/yarn_bench_inputs}"
SEED="${SEED:-42}"

# Line counts per workload tier (tune to match your cluster size & desired runtime)
SHORT_LINES="${SHORT_LINES:-2000}"
MEDIUM_LINES="${MEDIUM_LINES:-25000}"
LONG_LINES="${LONG_LINES:-150000}"

usage() {
  echo "Usage: $0 [--force]"
  echo "  Generates deterministic short, medium, and long text inputs and uploads them to HDFS."
  echo "  --force : overwrite existing HDFS input files if they already exist."
  exit 1
}

FORCE="false"
while [[ $# -gt 0 ]]; do
  case "$1" in
    --force)
      FORCE="true"
      shift
      ;;
    -h|--help)
      usage
      ;;
    *)
      echo "Unknown option: $1"
      usage
      ;;
  esac
done

if ! docker ps --format '{{.Names}}' | grep -q "^${NAMENODE_CONTAINER}$"; then
  echo "Error: Container '${NAMENODE_CONTAINER}' is not running. Start the cluster first."
  exit 1
fi

if ! command -v python3 >/dev/null 2>&1; then
  echo "Error: python3 is required on the host to generate deterministic datasets."
  exit 1
fi

mkdir -p "${LOCAL_TMP_DIR}"

generate_tier() {
  local tier="$1"
  local lines="$2"
  local out_file="${LOCAL_TMP_DIR}/${tier}.txt"

  python3 - "$out_file" "$lines" "$SEED" "$tier" <<'PY'
import random
import sys

out_path, n_lines, seed, tier = sys.argv[1], int(sys.argv[2]), int(sys.argv[3]), sys.argv[4]
rng = random.Random(f"{seed}:{tier}")

vocab = [
    "yarn", "scheduler", "fifo", "capacity", "fair", "container", "vcore",
    "memory", "queue", "preemption", "throughput", "latency", "turnaround",
    "namenode", "datanode", "resourcemanager", "nodemanager", "mapreduce",
    "streaming", "partition", "shuffle", "reduce", "block", "replication",
    "contention", "starvation", "fairness", "burst", "batch", "interactive"
]

with open(out_path, "w", encoding="utf-8") as fh:
    for idx in range(n_lines):
        words = [rng.choice(vocab) for _ in range(18)]
        fh.write(f"{tier}_{idx} " + " ".join(words) + "\n")
PY
  echo "Generated ${out_file} (${lines} lines)"
}

echo "Preparing local benchmark datasets in ${LOCAL_TMP_DIR}..."
generate_tier "short" "${SHORT_LINES}"
generate_tier "medium" "${MEDIUM_LINES}"
generate_tier "long" "${LONG_LINES}"

echo "Waiting for HDFS NameNode to be ready..."
docker exec "${NAMENODE_CONTAINER}" bash -c '
  for i in $(seq 1 30); do
    if hdfs dfs -ls / >/dev/null 2>&1; then
      exit 0
    fi
    sleep 2
  done
  echo "Error: HDFS did not become ready in time." >&2
  exit 1
'

docker exec "${NAMENODE_CONTAINER}" hdfs dfs -mkdir -p "${HDFS_BASE_DIR}"

for tier in short medium long; do
  local_path="${LOCAL_TMP_DIR}/${tier}.txt"
  container_path="/tmp/${tier}.txt"
  hdfs_target="${HDFS_BASE_DIR}/${tier}/${tier}.txt"

  docker cp "${local_path}" "${NAMENODE_CONTAINER}:${container_path}"
  docker exec "${NAMENODE_CONTAINER}" hdfs dfs -mkdir -p "${HDFS_BASE_DIR}/${tier}"

  if [[ "${FORCE}" == "true" ]]; then
    docker exec "${NAMENODE_CONTAINER}" hdfs dfs -put -f "${container_path}" "${hdfs_target}"
  else
    if docker exec "${NAMENODE_CONTAINER}" hdfs dfs -test -e "${hdfs_target}" 2>/dev/null; then
      echo "Skipping ${hdfs_target} (already exists; use --force to overwrite)"
    else
      docker exec "${NAMENODE_CONTAINER}" hdfs dfs -put "${container_path}" "${hdfs_target}"
    fi
  fi

  docker exec --user 0:0 "${NAMENODE_CONTAINER}" rm -f "${container_path}"
done

echo "HDFS benchmark inputs ready under ${HDFS_BASE_DIR}:"
docker exec "${NAMENODE_CONTAINER}" hdfs dfs -ls -h "${HDFS_BASE_DIR}"/*