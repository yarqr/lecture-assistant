#!/usr/bin/env bash
set -e

N="nats --server=$NATS_DSN"
TTL="1d"

$N stream info lecture-events >/dev/null 2>&1 || \
  $N stream add lecture-events \
    --subjects "lecture.*" \
    --defaults \
    --max-age $TTL

$N kv info lecture-info >/dev/null 2>&1 || \
  $N kv add lecture-info --ttl $TTL

$N object info lecture-files >/dev/null 2>&1 || \
  $N object add lecture-files --ttl $TTL
