#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"

NET_WORKERS=2
SLOT_WORKERS=4
SLOT_NUMBER=4
KEYS_PER_SLOT=1000000
KV_LRU_RATIO=10
KV_LRU_MAX_SIZE=""
KV_LRU_ADMIT_EVERY_N=1
ESTIMATE_KEY_NUMBER=10000000
DATA_SIZE=256
PIPELINE=16
RATIO="1:10"
TEST_TIME=15
THREADS=4
CLIENTS=25
PORT=7379
CLEAR_WAL=0
COLLECT_METRICS=1
ENABLE_JFR=0
ENABLE_GC_LOG=0
DO_BUILD=0
KEEP_WORK_DIR=0
DISTINCT_CLIENT_SEED=1
FAKER_TEXT_DATA=1
WORK_DIR="/tmp/velo-perf-bench"
MEMTIER="${MEMTIER:-$HOME/ws/memtier_benchmark/memtier_benchmark}"

usage() {
  cat << 'EOF'
Usage: scripts/perf/bench_e2e.sh [options]

Topology:
  --net-workers N            Number of net workers (default: 2)
  --slot-workers N           Number of slot workers (default: 4)
  --slot-number N            Number of slots (default: 4)
  --port N                   Listen port (default: 7379)

Dataset & cache:
  --keys-per-slot N          Unique keys populated per slot; total = N * slot-number (default: 1000000)
  --kv-lru-ratio PCT         Per-slot kv.lru.maxSize as % of keys-per-slot (default: 10)
  --kv-lru-max-size N        Explicit per-slot kv.lru.maxSize (overrides --kv-lru-ratio)
  --estimate-key-number N    estimateKeyNumber in velo.properties (default: 10000000)
  --clear-wal                Run `manage slot <N> persist-and-clear-wal` after warmup (cold-read mode)

Workload (memtier_benchmark):
  --memtier PATH             Path to memtier_benchmark (default: ~/ws/memtier_benchmark/memtier_benchmark)
  --threads N                Client threads (default: 4)
  --clients N                Connections per thread (default: 25)
  --pipeline N               Pipeline depth (default: 16)
  --ratio SET:GET            SET:GET ratio (default: 1:10)
  --data-size N              Value size in bytes (default: 256)
  --test-time N              Benchmark duration in seconds (default: 15)
  --no-distinct-client-seed  Disable --distinct-client-seed (not recommended for LRU hit-rate tests)
  --no-faker-text-data       Disable --faker-text-data

Observability & output:
  --no-metrics               Skip HTTP metrics collection before shutdown
  --jfr                      Record JFR profile during benchmark and print top frames
  --gc-log                   Enable ZGC log and print pause/stall summary
  --build                    Run `./gradlew jar` before starting Velo
  --work-dir DIR             Working directory for run/data/logs (default: /tmp/velo-perf-bench)
  --keep                     Keep working directory after exit
  -h, --help                 Show this help
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --net-workers) NET_WORKERS="$2"; shift 2 ;;
    --slot-workers) SLOT_WORKERS="$2"; shift 2 ;;
    --slot-number) SLOT_NUMBER="$2"; shift 2 ;;
    --port) PORT="$2"; shift 2 ;;
    --keys-per-slot) KEYS_PER_SLOT="$2"; shift 2 ;;
    --kv-lru-ratio) KV_LRU_RATIO="$2"; shift 2 ;;
    --kv-lru-max-size) KV_LRU_MAX_SIZE="$2"; shift 2 ;;
    --kv-lru-admit-every-n) KV_LRU_ADMIT_EVERY_N="$2"; shift 2 ;;
    --estimate-key-number) ESTIMATE_KEY_NUMBER="$2"; shift 2 ;;
    --clear-wal) CLEAR_WAL=1; shift ;;
    --memtier) MEMTIER="$2"; shift 2 ;;
    --threads) THREADS="$2"; shift 2 ;;
    --clients) CLIENTS="$2"; shift 2 ;;
    --pipeline) PIPELINE="$2"; shift 2 ;;
    --ratio) RATIO="$2"; shift 2 ;;
    --data-size) DATA_SIZE="$2"; shift 2 ;;
    --test-time) TEST_TIME="$2"; shift 2 ;;
    --no-distinct-client-seed) DISTINCT_CLIENT_SEED=0; shift ;;
    --no-faker-text-data) FAKER_TEXT_DATA=0; shift ;;
    --no-metrics) COLLECT_METRICS=0; shift ;;
    --jfr) ENABLE_JFR=1; shift ;;
    --gc-log) ENABLE_GC_LOG=1; shift ;;
    --build) DO_BUILD=1; shift ;;
    --work-dir) WORK_DIR="$2"; shift 2 ;;
    --keep) KEEP_WORK_DIR=1; shift ;;
    -h|--help) usage; exit 0 ;;
    *) echo "Unknown option: $1" >&2; usage >&2; exit 2 ;;
  esac
done

if [[ ! -x "$MEMTIER" ]]; then
  echo "memtier_benchmark not found or not executable: $MEMTIER" >&2
  exit 1
fi

if [[ "$DO_BUILD" -eq 1 ]]; then
  echo "Building Velo JAR..."
  (cd "$REPO_ROOT" && ./gradlew jar)
fi

if [[ ! -f "$REPO_ROOT/build/libs/velo-1.2.0.jar" ]]; then
  echo "build/libs/velo-1.2.0.jar not found. Run with --build or ./gradlew jar first." >&2
  exit 1
fi

TOTAL_KEYS=$((KEYS_PER_SLOT * SLOT_NUMBER))
if [[ -z "$KV_LRU_MAX_SIZE" ]]; then
  KV_LRU_MAX_SIZE=$((KEYS_PER_SLOT * KV_LRU_RATIO / 100))
fi

RUN_DIR="$WORK_DIR/run"
DATA_DIR="$WORK_DIR/data"
LOG_FILE="$WORK_DIR/velo.log"
GC_LOG="$WORK_DIR/gc.log"
JFR_FILE="$WORK_DIR/profile.jfr"
METRICS_FILE="$WORK_DIR/metrics_global.txt"

PID=""
cleanup() {
  if [[ -n "$PID" ]] && kill -0 "$PID" 2>/dev/null; then
    redis-cli -p "$PORT" shutdown >/dev/null 2>&1 || true
    for _ in $(seq 1 20); do
      if ! kill -0 "$PID" 2>/dev/null; then break; fi
      sleep 0.5
    done
    kill -9 "$PID" 2>/dev/null || true
  fi
  if [[ "$KEEP_WORK_DIR" -eq 0 ]]; then
    rm -rf "$WORK_DIR"
  else
    echo "Artifacts kept in $WORK_DIR"
  fi
}
trap cleanup EXIT

rm -rf "$RUN_DIR" "$DATA_DIR" && mkdir -p "$RUN_DIR" "$DATA_DIR"
ln -sfn "$REPO_ROOT/build/libs/lib" "$RUN_DIR/lib"
ln -sfn "$REPO_ROOT/build/libs/dyn" "$RUN_DIR/dyn"
ln -sfn "$REPO_ROOT/build/libs/log4j2.xml" "$RUN_DIR/log4j2.xml"
ln -sfn "$REPO_ROOT/build/libs/velo-1.2.0.jar" "$RUN_DIR/velo-1.2.0.jar"

cat << PROPS > "$RUN_DIR/velo.properties"
slotNumber=$SLOT_NUMBER
slotWorkers=$SLOT_WORKERS
netWorkers=$NET_WORKERS
dir=$DATA_DIR
net.listenAddresses=127.0.0.1:$PORT
ApplicationSettings.SocketSettings.tcpNoDelay=true
ApplicationSettings.SocketSettings.sendBufferSize=131072
ApplicationSettings.SocketSettings.implReadBufferSize=131072
ApplicationSettings.SocketSettings.receiveBufferSize=131072
estimateKeyNumber=$ESTIMATE_KEY_NUMBER
kv.lru.maxSize=$KV_LRU_MAX_SIZE
PROPS
if [[ "$KV_LRU_ADMIT_EVERY_N" -gt 1 ]]; then
  echo "dynConfig.kv_lru_admit_every_n=$KV_LRU_ADMIT_EVERY_N" >> "$RUN_DIR/velo.properties"
fi

JAVA_OPTS=(-Xmx8g -Xms8g -XX:+UseZGC -XX:+ZGenerational -XX:MaxDirectMemorySize=64m)
if [[ "$ENABLE_GC_LOG" -eq 1 ]]; then
  JAVA_OPTS+=("-Xlog:gc*:file=$GC_LOG:time,uptime,level,tags")
fi

echo "============================================================"
echo "Velo E2E Bench: net=$NET_WORKERS slotWorkers=$SLOT_WORKERS slots=$SLOT_NUMBER port=$PORT"
echo "Dataset: keys/slot=$KEYS_PER_SLOT total=$TOTAL_KEYS kv.lru.maxSize/slot=$KV_LRU_MAX_SIZE clear_wal=$CLEAR_WAL"
echo "Workload: t=$THREADS c=$CLIENTS pipeline=$PIPELINE ratio=$RATIO data=${DATA_SIZE}B time=${TEST_TIME}s distinct_seed=$DISTINCT_CLIENT_SEED faker=$FAKER_TEXT_DATA"
echo "============================================================"

(cd "$RUN_DIR" && setsid nohup java "${JAVA_OPTS[@]}" -jar velo-1.2.0.jar > "$LOG_FILE" 2>&1 < /dev/null &)

for _ in $(seq 1 40); do
  if redis-cli -p "$PORT" ping 2>/dev/null | grep -q PONG; then break; fi
  sleep 0.5
done
PID="$(ps -eo pid,comm,args | awk '$2=="java" && /velo-1.2.0.jar/ {print $1; exit}')"
if [[ -z "$PID" ]]; then
  echo "Failed to start Velo. Log:" >&2
  cat "$LOG_FILE" >&2
  exit 1
fi
echo "Velo started (PID=$PID)"
grep "LRU max size for each wal group" "$LOG_FILE" | head -n 1 || true

MEMTIER_EXTRA=()
if [[ "$FAKER_TEXT_DATA" -eq 1 ]]; then
  MEMTIER_EXTRA+=(--faker-text-data)
fi

echo "Warming up $TOTAL_KEYS unique keys across $SLOT_NUMBER disjoint range(s)..."
for ((w = 0; w < SLOT_NUMBER; w++)); do
  MIN=$((w * KEYS_PER_SLOT + 1))
  MAX=$(((w + 1) * KEYS_PER_SLOT))
  "$MEMTIER" -s 127.0.0.1 -p "$PORT" -t 1 -c 1 --pipeline="$PIPELINE" --ratio=1:0 \
    -n "$KEYS_PER_SLOT" --data-size="$DATA_SIZE" --key-pattern=S:S \
    --key-minimum="$MIN" --key-maximum="$MAX" \
    "${MEMTIER_EXTRA[@]}" --hide-histogram >/dev/null 2>&1 &
done
wait
sleep 1
grep -i "train dict ok" "$LOG_FILE" | tail -n 2 || true

if [[ "$CLEAR_WAL" -eq 1 ]]; then
  echo "Persisting and clearing WAL for slots 0..$((SLOT_NUMBER - 1))..."
  for ((s = 0; s < SLOT_NUMBER; s++)); do
    cnt="$(redis-cli -p "$PORT" manage slot "$s" persist-and-clear-wal)"
    echo "  slot $s: persisted_and_cleared=$cnt"
  done
fi

if [[ "$ENABLE_JFR" -eq 1 ]]; then
  jcmd "$PID" JFR.start name=bench settings=profile filename="$JFR_FILE" duration="${TEST_TIME}s" >/dev/null
  echo "JFR recording started -> $JFR_FILE"
fi

BENCH_FLAGS=("${MEMTIER_EXTRA[@]}")
if [[ "$DISTINCT_CLIENT_SEED" -eq 1 ]]; then
  BENCH_FLAGS+=(--distinct-client-seed)
fi

echo "Running benchmark..."
"$MEMTIER" -s 127.0.0.1 -p "$PORT" -t "$THREADS" -c "$CLIENTS" \
  --pipeline="$PIPELINE" --ratio="$RATIO" --test-time="$TEST_TIME" \
  --data-size="$DATA_SIZE" --key-pattern=R:R \
  --key-minimum=1 --key-maximum="$TOTAL_KEYS" \
  "${BENCH_FLAGS[@]}" --hide-histogram | grep -A 8 "ALL STATS"

if [[ "$ENABLE_JFR" -eq 1 ]]; then
  sleep 1
  jcmd "$PID" JFR.stop name=bench >/dev/null 2>&1 || true
  python3 "$SCRIPT_DIR/parse_jfr.py" "$JFR_FILE"
fi

if [[ "$ENABLE_GC_LOG" -eq 1 ]] && [[ -f "$GC_LOG" ]]; then
  echo ""
  echo "=== GC pauses / stalls ==="
  grep -E "Pause|Allocation Stall" "$GC_LOG" | tail -n 15 || echo "No GC pauses/stalls"
fi

if [[ "$COLLECT_METRICS" -eq 1 ]]; then
  curl -sf "http://127.0.0.1:$PORT/?metrics" > "$METRICS_FILE"
  for ((s = 0; s < SLOT_NUMBER; s++)); do
    curl -sf "http://127.0.0.1:$PORT/?manage&slot&${s}&view-metrics" > "$WORK_DIR/slot_${s}.txt"
  done

  python3 - "$WORK_DIR" << 'PY'
import glob, os, re, sys
from collections import defaultdict

work_dir = sys.argv[1]
sums = defaultdict(float)
for path in sorted(glob.glob(os.path.join(work_dir, "slot_*.txt"))):
    with open(path) as f:
        for line in f:
            m = re.match(r'^([a-zA-Z0-9_]+)\{slot="\d+"\}\s+([0-9eE+\-.]+)$', line.strip())
            if m:
                sums[m.group(1)] += float(m.group(2))

print("\n=== Aggregated HTTP Slot Metrics ===")
for key in [
    "wal_key_count", "persist_key_count", "chunk_segment_used_count",
    "slot_kv_wal_hit_total", "slot_kv_lru_hit_total", "slot_kv_lru_miss_total",
    "slot_kv_lru_current_count_total",
    "chunk_persist_call_count_total", "chunk_persist_cv_count_total",
    "fd_c_0_read_count_total", "fd_c_0_read_bytes_total", "fd_c_0_read_time_total_us",
    "fd_c_0_write_count_total", "fd_c_0_write_bytes_total", "fd_c_0_write_time_total_us",
    "fd_k_0_lru_hit_counter", "fd_k_0_lru_miss_counter",
    "fd_k_0_read_count_total", "fd_k_0_read_bytes_total", "fd_k_0_read_time_total_us",
    "fd_k_0_write_count_total", "fd_k_0_write_bytes_total", "fd_k_0_write_time_total_us",
    "fd_k_0_after_read_compress_time_total_us",
    "fd_k_0_after_lru_read_decompress_time_total_us",
    "wal_disk_usage", "chunk_disk_usage", "key_loader_disk_usage",
]:
    if key in sums:
        print(f"  {key}: {sums[key]:,.0f}")

wal_hit = sums["slot_kv_wal_hit_total"]
lru_hit = sums["slot_kv_lru_hit_total"]
lru_miss = sums["slot_kv_lru_miss_total"]
total_get = wal_hit + lru_hit + lru_miss
if total_get > 0:
    print(f"  >> WAL hit share: {wal_hit / total_get * 100:.2f}%")
if (lru_hit + lru_miss) > 0:
    print(f"  >> KV LRU hit rate: {lru_hit / (lru_hit + lru_miss) * 100:.2f}%")
kb_hit = sums["fd_k_0_lru_hit_counter"]
kb_miss = sums["fd_k_0_lru_miss_counter"]
if (kb_hit + kb_miss) > 0:
    print(f"  >> KeyBucket fd_k_0 LRU hit rate: {kb_hit / (kb_hit + kb_miss) * 100:.2f}%")
PY
fi

echo "Done."
