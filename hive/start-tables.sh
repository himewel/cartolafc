#!/usr/bin/env bash
set -euo pipefail

echo "Waiting hive server to launch on hive:10000..."
while ! nc -z hive 10000; do
    sleep 1
done

run_statement() {
    local sql="$1"
    local quoted
    quoted="$(printf '%q' "${sql}")"
    # script allocates a PTY for Beeline; keep it from consuming the HQL file on stdin.
    script --quiet --return --command "beeline -u \"jdbc:hive2://hive:10000\" --silent=true -e ${quoted}" /dev/null </dev/null
}

run_hql_file() {
    local file="$1"
    local statement=""
    local line

    echo "Applying ${file}..."
    while IFS= read -r line || [[ -n "${line}" ]]; do
        statement+="${line}"$'\n'
        if [[ "${line}" =~ \;[[:space:]]*$ ]]; then
            run_statement "${statement}"
            statement=""
        fi
    done < "${file}"

    if [[ -n "${statement//[[:space:]]/}" ]]; then
        echo "HQL file ${file} ended with an incomplete statement" >&2
        exit 1
    fi
}

echo "Creating tables..."
for file in ./scripts/*.hql; do
    run_hql_file "${file}"
done
