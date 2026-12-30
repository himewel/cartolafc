#!/usr/bin/env bash
set -euo pipefail

mode=${1:-}

case "$mode" in
    airflow|superset|stop|help)
        exec make "$mode"
        ;;
    "")
        exec make up
        ;;
    *)
        exec make help
        ;;
esac
