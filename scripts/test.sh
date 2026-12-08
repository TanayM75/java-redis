#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

is_java_21_plus() {
    local bin="$1"
    [[ -x "${bin}" ]] || return 1
    local out
    out="$("${bin}" -version 2>&1)" || return 1
    local major
    major="$(printf '%s\n' "${out}" | sed -n 's/.*version "\([0-9][0-9]*\).*/\1/p' | head -n 1)"
    [[ -n "${major}" && "${major}" -ge 21 ]]
}

resolve_java() {
    if [[ -n "${JREDIS_JDK_HOME:-}" ]] && is_java_21_plus "${JREDIS_JDK_HOME}/bin/java"; then
        printf '%s\n' "${JREDIS_JDK_HOME}/bin/java"
    elif [[ -n "${JAVA_HOME:-}" ]] && is_java_21_plus "${JAVA_HOME}/bin/java"; then
        printf '%s\n' "${JAVA_HOME}/bin/java"
    elif command -v java >/dev/null 2>&1 && is_java_21_plus "$(command -v java)"; then
        command -v java
    else
        printf '%s\n' "Error: working java (JDK 21+) not found. Set JREDIS_JDK_HOME or JAVA_HOME, or install JDK 21 on PATH." >&2
        exit 1
    fi
}

"${ROOT_DIR}/scripts/build.sh"

JAVA="$(resolve_java)"
printf '%s\n' "[test] Running JRedisTestSuite with ${JAVA}..."
"${JAVA}" -cp "${ROOT_DIR}/build/main:${ROOT_DIR}/build/test" com.tanay.jredis.JRedisTestSuite
