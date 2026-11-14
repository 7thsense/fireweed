#!/usr/bin/env bash
# Usage: run2.sh ROWS LOGFILE DIR -- engine speed without fsync cost (DIR on tmpfs).
set -u
ROWS=$1; LOG=$2; DIR=$3
BIN=./target-verify/release/turso-mvcc-s3-spike
mkdir -p "$DIR"
arm() { echo "=== $* ($(date +%T))" >>"$LOG"; timeout 3600 $BIN --rows "$ROWS" --dir "$DIR" "$@" >>"$LOG" 2>&1 || echo "FAILED rc=$? $*" >>"$LOG"; rm -rf "$DIR"/*; }
arm --engine sqlite --b2 staged
arm --engine turso-wal --b2 staged
arm --engine turso-mvcc --b2 staged
arm --engine turso-mvcc --b2 staged --ckpt 268435456
arm --engine turso-mvcc-remote --b2 staged --extra-ms 0
arm --engine turso-mvcc-remote --b2 pipelined --extra-ms 10
arm --engine turso-mvcc-remote --b2 pipelined --extra-ms 40
arm --engine turso-mvcc-remote --b2 pipelined --extra-ms 10 --ckpt 268435456
echo "=== done $(date +%T)" >>"$LOG"
