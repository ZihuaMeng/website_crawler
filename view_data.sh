#!/usr/bin/env bash
# Usage:
#   sh view_data.sh [outputDir]
#
# Examples:
#   sh view_data.sh ../crawler_test/pydoc
#   sh view_data.sh ../crawler_test/simple-wiki
#
# Defaults:
#   outputDir = ./crawler_test_data
#
# Open http://localhost:8000 to browse tables.

set -e

## Parse arguments

OUTPUT_DIR="${1:-./crawler_test_data}"

## Environment variables

KVS_COORD_PORT=8000

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
LIB_DIR="$SCRIPT_DIR/lib"
CP="$LIB_DIR/kvs.jar:$LIB_DIR/webserver.jar"

# Discover how many worker directories exist
NUM_WORKERS=0
for d in "$OUTPUT_DIR"/worker*; do
    [ -d "$d" ] && NUM_WORKERS=$((NUM_WORKERS + 1))
done

if [ "$NUM_WORKERS" -eq 0 ]; then
    echo "Error: no worker directories found in $OUTPUT_DIR. Did you run a crawl first?"
    exit 1
fi

PIDS=()

cleanup() {
    echo ""
    echo "[view_data] Shutting down..."
    for pid in "${PIDS[@]}"; do
        kill "$pid" 2>/dev/null || true
    done
    wait 2>/dev/null || true
    echo "[view_data] Done."
}

trap cleanup EXIT INT TERM

## Start KVS

echo "[view_data] Starting KVS Coordinator on port $KVS_COORD_PORT..."
java -cp "$CP" cis5550.kvs.Coordinator "$KVS_COORD_PORT" &
PIDS+=($!)
sleep 1

for i in $(seq 1 "$NUM_WORKERS"); do
    KVS_WORKER_PORT=$((KVS_COORD_PORT + i))
    WORKER_DIR="$OUTPUT_DIR/worker$i"
    echo "[view_data] Starting KVS Worker $i on port $KVS_WORKER_PORT (data dir: $WORKER_DIR)..."
    java -cp "$CP" cis5550.kvs.Worker "$KVS_WORKER_PORT" "$WORKER_DIR" "localhost:$KVS_COORD_PORT" &
    PIDS+=($!)
    sleep 1
done

echo ""
echo "[view_data] Browse tables at: http://localhost:$KVS_COORD_PORT"
echo "[view_data] Press Ctrl+C to stop."
echo ""

wait
