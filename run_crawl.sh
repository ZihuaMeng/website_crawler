#!/usr/bin/env bash
# Usage:
#   sh run_crawl.sh <seedURL> [pageLimit] [outputDir] [blacklistTable] [numKvsWorkers] [numFlameWorkers]
#
# Examples:
#   sh run_crawl.sh https://simple.wikipedia.org/wiki/Main_Page 1000 ../crawler_test_data/simple-wiki - 4 4
#   sh run_crawl.sh https://cs.stanford.edu/ 1000 ../crawler_test_data/stanford - 4 4
#   sh run_crawl.sh https://docs.python.org/3/ 1000 ../crawler_test_data/pydoc - 4 4 --fresh
#
# Defaults:
#   pageLimit        = 0 (unlimited)
#   outputDir        = ./crawler_test_data
#   blacklistTable   = - (none)
#   numKvsWorkers    = 1
#   numFlameWorkers  = 1
#
# Flags:
#   --fresh          = wipe existing data and start a fresh crawl (default: resume if data exists)
#
# KVS workers use ports 8001, 8002, ... (coordinator on 8000)
# Flame workers use ports 9001, 9002, ... (coordinator on 9000)

set -e

## Parse arguments

SEED_URL="${1:?Usage: sh run_crawl.sh <seedURL> [pageLimit] [outputDir] [blacklistTable] [numKvsWorkers] [numFlameWorkers] [--fresh]}"
PAGE_LIMIT="${2:-0}"
OUTPUT_DIR="${3:-./crawler_test_data}"
BLACKLIST_TABLE="${4:--}"
NUM_KVS_WORKERS="${5:-1}"
NUM_FLAME_WORKERS="${6:-1}"

FRESH_START=0
for arg in "$@"; do
    if [ "$arg" = "--fresh" ]; then
        FRESH_START=1
        break
    fi
done
export FRESH_START

## Environment variables for worker processes

KVS_COORD_PORT=8000
FLAME_COORD_PORT=9000

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
LIB_DIR="$SCRIPT_DIR/lib"
BUILD_DIR="$SCRIPT_DIR/build/classes"
JAR_PATH="$SCRIPT_DIR/crawler.jar"

CP_KVS="$LIB_DIR/kvs.jar:$LIB_DIR/webserver.jar"
CP_FLAME="$LIB_DIR/kvs.jar:$LIB_DIR/webserver.jar:$LIB_DIR/flame.jar"

PIDS=()

cleanup() {
    echo ""
    echo "[run_crawl] Shutting down..."
    for pid in "${PIDS[@]}"; do
        kill "$pid" 2>/dev/null || true
    done
    wait 2>/dev/null || true
    echo "[run_crawl] Done. Crawl data is in: $OUTPUT_DIR"
}

trap cleanup EXIT INT TERM

echo "[run_crawl] Compiling..."

TMPBUILD="$(mktemp -d /tmp/crawl_build.XXXXXX)"
cp -R "$SCRIPT_DIR/src" "$TMPBUILD/src"
cp -R "$LIB_DIR" "$TMPBUILD/lib"
mkdir -p "$TMPBUILD/classes"

TMP_CP="$TMPBUILD/lib/kvs.jar:$TMPBUILD/lib/webserver.jar:$TMPBUILD/lib/flame.jar"
javac -cp "$TMP_CP" -d "$TMPBUILD/classes" $(find "$TMPBUILD/src" -name '*.java')

echo "[run_crawl] Packaging crawler.jar..."
jar cf "$JAR_PATH" -C "$TMPBUILD/classes" .
rm -rf "$TMPBUILD"

mkdir -p "$BUILD_DIR"

## Prepare output directory

mkdir -p "$OUTPUT_DIR"
# Clean up worker data on explicit --fresh flag.
if [ "${FRESH_START:-}" = "1" ]; then
    echo "[run_crawl] Fresh start: clearing worker data..."
    for i in $(seq 1 "$NUM_KVS_WORKERS"); do
        rm -rf "$OUTPUT_DIR/worker$i"
    done
fi

echo "[run_crawl] Output directory:   $OUTPUT_DIR"
echo "[run_crawl] Seed URL:           $SEED_URL"
echo "[run_crawl] Page limit:         ${PAGE_LIMIT} (0 = unlimited)"
echo "[run_crawl] Blacklist table:    $BLACKLIST_TABLE"
echo "[run_crawl] KVS workers:        $NUM_KVS_WORKERS (ports 8001-$((KVS_COORD_PORT + NUM_KVS_WORKERS)))"
echo "[run_crawl] Flame workers:      $NUM_FLAME_WORKERS (ports 9001-$((FLAME_COORD_PORT + NUM_FLAME_WORKERS)))"
echo ""

## Start KVS

echo "[run_crawl] Starting KVS Coordinator on port $KVS_COORD_PORT..."
java -cp "$CP_KVS" cis5550.kvs.Coordinator "$KVS_COORD_PORT" &
PIDS+=($!)
sleep 1

for i in $(seq 1 "$NUM_KVS_WORKERS"); do
    KVS_WORKER_PORT=$((KVS_COORD_PORT + i))
    WORKER_DIR="$OUTPUT_DIR/worker$i"
    echo "[run_crawl] Starting KVS Worker $i on port $KVS_WORKER_PORT (data dir: $WORKER_DIR)..."
    java -cp "$CP_KVS" cis5550.kvs.Worker "$KVS_WORKER_PORT" "$WORKER_DIR" "localhost:$KVS_COORD_PORT" &
    PIDS+=($!)
    sleep 1
done

## Start Flame

echo "[run_crawl] Starting Flame Coordinator on port $FLAME_COORD_PORT..."
java -cp "$CP_FLAME" cis5550.flame.Coordinator "$FLAME_COORD_PORT" "localhost:$KVS_COORD_PORT" &
PIDS+=($!)
sleep 1

for i in $(seq 1 "$NUM_FLAME_WORKERS"); do
    FLAME_WORKER_PORT=$((FLAME_COORD_PORT + i))
    echo "[run_crawl] Starting Flame Worker $i on port $FLAME_WORKER_PORT..."
    java -cp "$CP_FLAME" cis5550.flame.Worker "$FLAME_WORKER_PORT" "localhost:$FLAME_COORD_PORT" &
    PIDS+=($!)
    sleep 1
done
sleep 1

# Submit crawl job

echo "[run_crawl] Submitting crawl job..."
echo "[run_crawl]   Monitor progress at: http://localhost:$KVS_COORD_PORT"
echo ""

java -cp "$LIB_DIR/flame.jar" cis5550.flame.FlameSubmit \
    "localhost:$FLAME_COORD_PORT" \
    "$JAR_PATH" \
    cis5550.jobs.Crawler \
    "$SEED_URL" \
    "$BLACKLIST_TABLE" \
    "$PAGE_LIMIT"

echo ""
echo "[run_crawl] Crawl job finished. Data is in: $OUTPUT_DIR"
