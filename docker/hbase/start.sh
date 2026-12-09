#!/usr/bin/env bash
set -euo pipefail
trap 'kill -TERM "${pids[@]}" 2>/dev/null || true; wait || true' EXIT
trap 'exit 0' TERM INT
pids=()
hbase master start &
pids+=("$!")
hbase regionserver start &
pids+=("$!")
hbase rest start &
pids+=("$!")
wait -n "${pids[@]}"
