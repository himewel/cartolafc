#!/usr/bin/env bash
set -euo pipefail

pid_dir="${HIVESERVER2_PID_DIR:-/tmp/hive}"
pid_file="${pid_dir}/hiveserver2.pid"
mkdir --parents "${pid_dir}"

if [[ -f "${pid_file}" ]]; then
    pid="$(cat "${pid_file}")"
    if ! kill -0 "${pid}" >/dev/null 2>&1; then
        echo "Removing stale HiveServer2 PID file (${pid} is not running)..."
        rm --force "${pid_file}"
    elif ! tr '\0' ' ' < "/proc/${pid}/cmdline" 2>/dev/null | grep -q HiveServer2; then
        echo "Removing stale HiveServer2 PID file (${pid} is not HiveServer2)..."
        rm --force "${pid_file}"
    fi
fi

echo "Waiting for Hive metastore to launch on hive_metastore:9083..."
while ! nc -z hive_metastore 9083; do
    sleep 1
done

echo "Starting HiveServer2..."
exec hive --service hiveserver2
