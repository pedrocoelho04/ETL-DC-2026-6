#!/bin/sh
echo "=== LOGS DO CONTAINER (scheduler) - linhas relevantes ==="
docker() { :; } # noop
grep -aiE 'dag_01|seed_oltp' /proc/1/fd/1 2>/dev/null | tail -n 5 || true