#!/usr/bin/env bash
set -euo pipefail

if [[ -z "${CLASSPATH:-}" ]]; then
    if [[ -s /opt/hadoop.classpath ]]; then
        CLASSPATH="$(tr -d '\n' < /opt/hadoop.classpath)"
    else
        CLASSPATH="$(hadoop classpath --glob)"
    fi
    export CLASSPATH
fi

exec /bin/bash "$@"
