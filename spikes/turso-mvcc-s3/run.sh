#!/usr/bin/env bash
# Usage: run.sh ROWS LOGFILE  -- runs every arm sequentially on the NVMe-backed data/ dir.
set -u
ROWS=$1; LOG=$2
BIN=./target/release/turso-mvcc-s3-spike
DIR=$(pwd)/data
arm() { echo "=== $* ($(date +%T))" >>"$LOG"; timeout 3600 $BIN --rows "$ROWS" --dir "$DIR" "$@" >>"$LOG" 2>&1 || echo "FAILED rc=$? $*" >>"$LOG"; rm -f "$DIR"/*; }
arm --engine sqlite --b2 staged
arm --engine sqlite --b2 pipelined
arm --engine turso-wal --b2 staged
arm --engine turso-mvcc --b2 staged
arm --engine turso-mvcc --b2 pipelined
arm --engine turso-mvcc-remote --b2 staged --extra-ms 0
arm --engine turso-mvcc-remote --b2 staged --extra-ms 10
arm --engine turso-mvcc-remote --b2 pipelined --extra-ms 10
arm --engine turso-mvcc-remote --b2 pipelined --extra-ms 40
arm --engine turso-mvcc-remote --b2 pipelined --extra-ms 10 --upload sync
echo "=== done $(date +%T)" >>"$LOG"
