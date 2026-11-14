#!/usr/bin/env bash
set -u
LOG=$1; DIR=/tmp/claude-1000/spike-tmpfs; BIN=./target-verify/release/turso-mvcc-s3-spike
mkdir -p $DIR
arm() { echo "=== $* ($(date +%T))" >>"$LOG"; timeout 3600 $BIN --rows 1000000 --dir "$DIR" "$@" >>"$LOG" 2>&1 || echo "FAILED rc=$? $*" >>"$LOG"; rm -rf "$DIR"/*; docker restart spike-minio >/dev/null; sleep 3; }
arm --engine turso-mvcc-remote --b2 pipelined --extra-ms 40
arm --engine turso-mvcc-remote --b2 pipelined --extra-ms 10 --ckpt 268435456
echo "=== done $(date +%T)" >>"$LOG"
