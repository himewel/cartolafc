#!/usr/bin/env bash
set -euo pipefail

pid_file="${HIVESERVER2_PID_DIR:-/tmp/hive}/hiveserver2.pid"
test -f "${pid_file}"

pid="$(cat "${pid_file}")"
kill -0 "${pid}"
tr '\0' ' ' < "/proc/${pid}/cmdline" | grep -q HiveServer2
nc -z localhost 10000
