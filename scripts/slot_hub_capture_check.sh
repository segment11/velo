#!/usr/bin/env bash
#
# R1 / R2 capture check for cross-shard hand-offs.
#
# R1 rejects a hand-off function that captures a BaseCommand instance (or a RequestHandler).
# R2 counts calls to the four deprecated hand-off helpers.
#
# Usage:
#   scripts/slot_hub_capture_check.sh
#   scripts/slot_hub_capture_check.sh --no-color
#   scripts/slot_hub_capture_check.sh --only io.velo.command.BGroup
#   scripts/slot_hub_capture_check.sh --extra-helper-owner io/velo/SlotHubCaptureFixture
#   scripts/slot_hub_capture_check.sh --compile
#
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"

FORCE_COMPILE=false
FORWARD_ARGS=()

while (($# > 0)); do
    case "$1" in
        --compile)
            FORCE_COMPILE=true
            shift
            ;;
        --dir)
            FORWARD_ARGS+=("$1")
            shift
            if (($# > 0)); then
                PROJECT_DIR="$(cd "$1" && pwd)"
                FORWARD_ARGS+=("$PROJECT_DIR")
                shift
            fi
            ;;
        *)
            FORWARD_ARGS+=("$1")
            shift
            ;;
    esac
done

TOOL_SRC="$PROJECT_DIR/src/main/java/io/velo/tools/SlotHubCaptureCheck.java"
TOOL_CLS="$PROJECT_DIR/build/classes/java/main/io/velo/tools/SlotHubCaptureCheck.class"

if [[ "$FORCE_COMPILE" == "true" ]]; then
    (cd "$PROJECT_DIR" && ./gradlew :compileJava :compileGroovy -q)
elif [[ ! -f "$TOOL_CLS" ]] || { [[ -f "$TOOL_SRC" ]] && [[ "$TOOL_SRC" -nt "$TOOL_CLS" ]]; }; then
    (cd "$PROJECT_DIR" && ./gradlew :compileJava -q)
fi

# A standalone run can see stale classes; a ./gradlew :test run cannot, because :test depends on :classes.
if [[ -d "$PROJECT_DIR/src/main" ]] && [[ -d "$PROJECT_DIR/build/classes/java/main" ]]; then
    NEWEST_SRC="$(find "$PROJECT_DIR/src/main" -type f -newer "$PROJECT_DIR/build/classes/java/main" -print -quit 2>/dev/null || true)"
    if [[ -n "$NEWEST_SRC" ]]; then
        echo "Warning: $NEWEST_SRC is newer than build/classes/java/main; run with --compile if results look stale." >&2
    fi
fi

find_groovy_jar() {
    local jar=""
    if [[ -d "$PROJECT_DIR/build/libs/lib" ]]; then
        jar="$(find "$PROJECT_DIR/build/libs/lib" -maxdepth 1 -type f -name 'groovy-[0-9]*.jar' \
            ! -name '*sources*' ! -name '*javadoc*' ! -name '*dateutil*' \
            2>/dev/null | sort -V | tail -n 1 || true)"
    fi
    if [[ -z "$jar" ]]; then
        local gradle_cache="${GRADLE_USER_HOME:-$HOME/.gradle}/caches"
        if [[ -d "$gradle_cache" ]]; then
            jar="$(find "$gradle_cache" -type f -name 'groovy-[0-9]*.jar' \
                ! -name '*sources*' ! -name '*javadoc*' ! -name '*dateutil*' \
                2>/dev/null | sort -V | tail -n 1 || true)"
        fi
    fi
    printf '%s' "$jar"
}

GROOVY_JAR="$(find_groovy_jar)"
if [[ -z "$GROOVY_JAR" ]]; then
    echo "Error: groovy-*.jar not found in build/libs/lib or Gradle cache. Run './gradlew :compileJava' first." >&2
    exit 2
fi

# D4 option (A): no extra jar on the -cp. Under option (B) the two org.ow2.asm >= 9.5 jars
# would have to be appended here.
exec java -cp "$PROJECT_DIR/build/classes/java/main:$GROOVY_JAR" \
    io.velo.tools.SlotHubCaptureCheck \
    --dir "$PROJECT_DIR" \
    "${FORWARD_ARGS[@]}"
