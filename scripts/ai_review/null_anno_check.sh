#!/usr/bin/env bash
#
# Checks that nullability annotations (@NotNull / @NonNull / @Nullable) declared on a parent
# interface/class are repeated by the overriding member in the child class.
#
#   * Java sources  -> scripts/ai_review/NullAnnoCheck.java  (javac AST based)
#   * Groovy sources -> scripts/ai_review/null_anno_check_groovy.py (text/AST hybrid)
#
# Usage:
#   scripts/ai_review/null_anno_check.sh [java-source-root ...] [--groovy-root ...]
#
# Defaults to src/main/java + src/test/java (Java) and src/test/groovy + dyn/src + src/main/groovy (Groovy).
#
# Exit code 0: no violation. Exit code 1: violations found.

set -uo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"

JAVA_ROOTS=()
GROOVY_ROOTS=()
mode=both

for arg in "$@"; do
    case "${arg}" in
        --groovy) mode=groovy; continue ;;
        --java)   mode=java;   continue ;;
        *)        JAVA_ROOTS+=("${arg}"); continue ;;
    esac
done

if [ "${#JAVA_ROOTS[@]}" -eq 0 ]; then
    JAVA_ROOTS=("${REPO_ROOT}/src/main/java" "${REPO_ROOT}/src/test/java")
fi
if [ "${#GROOVY_ROOTS[@]}" -eq 0 ]; then
    GROOVY_ROOTS=("${REPO_ROOT}/src/test/groovy" "${REPO_ROOT}/dyn/src" "${REPO_ROOT}/src/main/groovy")
fi

status=0

if [ "${mode}" != "groovy" ]; then
    echo "== Java sources =="
    java "${SCRIPT_DIR}/NullAnnoCheck.java" "${JAVA_ROOTS[@]}" || status=1
fi

if [ "${mode}" != "java" ]; then
    echo ""
    echo "== Groovy sources =="
    contracts="$(mktemp)"
    trap 'rm -f "${contracts}"' EXIT
    java "${SCRIPT_DIR}/NullAnnoCheck.java" --dump-contracts "${REPO_ROOT}/src/main/java" 2>/dev/null \
        | grep -v '^skip missing root' > "${contracts}"
    python3 "${SCRIPT_DIR}/null_anno_check_groovy.py" "${contracts}" "${GROOVY_ROOTS[@]}" || status=1
fi

exit "${status}"
