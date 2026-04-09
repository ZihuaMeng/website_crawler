#!/bin/sh
set -eu

ROOT=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
TMPDIR=$(mktemp -d "${TMPDIR:-/tmp}/snapshot-contract.XXXXXX")

cleanup() {
  rm -rf "$TMPDIR"
}
trap cleanup EXIT INT TERM

mkdir -p "$TMPDIR/classes"

javac -cp "$ROOT/lib/flame.jar:$ROOT/lib/kvs.jar:$ROOT/lib/webserver.jar" \
  -d "$TMPDIR/classes" \
  $(find "$ROOT/src" -name '*.java')

java -cp "$TMPDIR/classes:$ROOT/lib/flame.jar:$ROOT/lib/kvs.jar:$ROOT/lib/webserver.jar" \
  cis5550.test.SnapshotContractHarness "$ROOT"
