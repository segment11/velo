#!/usr/bin/env bash
# Cursor timeline of a plain full resync (bug 101.1 stage 2, AI agent 2): how far does SnapshotReader's
# Stage.BUCKETS get, and when? A Velo replica rejects reads while syncing, so progress is observed from
# outside: the master's TCP bytes acked on the replica connection (ss -tin), sampled every ~20 ms together
# with the master reported session state (wait_bgsave -> online). The N_BULK keys are spread uniformly over
# all key buckets, so the byte fraction tracks the bucket-scan fraction. Complements bug101_live_101_1.sh.
# usage: bug101_live_101_1_cursor.sh <N_BULK> <TAG>
set -u
N_BULK=${1:-1000000}
TAG=${2:-cursor}
ROOT=/home/kerry/ws/velo
JAR=$ROOT/build/libs/velo-1.2.0.jar
JAVA=$(command -v java)
BASE=/tmp/opencode/bug101_live/$TAG
KEYS=${KEYS:-$BASE/keys.txt}
MD=$BASE/master
RD=$BASE/replica
MASTER_PORT=$(( 26000 + (RANDOM % 3000) ))
RD_PORT=$(( MASTER_PORT + 1 ))
JVM_OPTS="-XX:+UseZGC -XX:+ZGenerational -XX:MaxDirectMemorySize=64m -Xmx4g"

echo "### $(date -Is)  HEAD=$(git -C "$ROOT" rev-parse --short HEAD)  jar=$(ls -l --time-style=+%H:%M:%S "$JAR" | awk '{print $6}')"
echo "### N_BULK=$N_BULK x 200B random, replica progress = master-side 'ss -tin' bytes_acked of the replication connection"
if [ ! -f "$KEYS" ]; then
  # shellcheck source=20261228_204600_replication_v2_live_keyfinder.sh
  source "$(dirname "$0")/20261228_204600_replication_v2_live_keyfinder.sh"
  mkdir -p "$BASE"
  bug101_gen_keys "$JAR" "$ROOT/build/libs/lib" "$KEYS" "$N_BULK" || exit 1
fi
wait_pong() { for _ in $(seq 1 120); do [ "$(redis-cli -p "$1" ping 2>/dev/null)" = "PONG" ] && return 0; sleep 0.5; done; echo "### server on $1 never answered PONG"; return 1; }
launch() { # name port dir extra-properties
  mkdir -p "$3"
  cat > "$3/velo-$1.properties" <<EOF
slotNumber=1
slotWorkers=1
netWorkers=1
estimateKeyNumber=10000000
dir=$3
net.listenAddresses=0.0.0.0:$2
replicaAnnounceIp=127.0.0.1
replicaAnnouncePort=$2
$4
EOF
  (cd "$ROOT" && setsid nohup "$JAVA" $JVM_OPTS -jar "$JAR" "$3/velo-$1.properties" > "$3/velo.log" 2>&1 < /dev/null &)
  sleep 1
  pgrep -f -- "-jar $JAR $3/velo-$1.properties" > "$3/pid"
}
cleanup() {
  for p in "$RD_PORT" "$MASTER_PORT"; do redis-cli -p "$p" shutdown nosave >/dev/null 2>&1; done
  sleep 2
  for d in "$RD" "$MD"; do [ -f "$d/pid" ] && kill -9 "$(cat "$d/pid")" >/dev/null 2>&1; done
}
trap cleanup EXIT
launch master "$MASTER_PORT" "$MD" "persist.binlogOn=true"
launch replica "$RD_PORT" "$RD" ""
wait_pong "$MASTER_PORT" || exit 1
wait_pong "$RD_PORT" || exit 1

python3 - "$MASTER_PORT" "$RD_PORT" "$KEYS" "$N_BULK" <<'PY'
import re, subprocess, sys, time, random, redis
master_port, rd_port = int(sys.argv[1]), int(sys.argv[2])
keys_file, n_bulk = sys.argv[3], int(sys.argv[4])
bulk_keys = [l.split()[1] for l in open(keys_file) if l.startswith('OUT ')][:n_bulk]
m = redis.Redis(host='127.0.0.1', port=master_port, socket_timeout=300)
rd = redis.Redis(host='127.0.0.1', port=rd_port, socket_timeout=300)
rng = random.Random(101)
p = m.pipeline(transaction=False)
for i, k in enumerate(bulk_keys):
    p.set(k, rng.randbytes(200))
    if i % 5000 == 4999:
        p.execute()
p.execute()
head_before = int(m.info('replication').get('master_repl_offset', 0))
print(f"### master: {n_bulk} keys loaded, binlog head={head_before} bytes")

def acked():
    # the replica connects from an ephemeral port, so filter on the master side only and take the busiest
    # connection (the replication link dwarfs the tiny control client used here)
    out = subprocess.run(['ss', '-tin', 'sport', '=', f':{master_port}'], capture_output=True, text=True).stdout
    vals = [int(x) for x in re.findall(r'bytes_acked:(\d+)', out)]
    return max(vals) if vals else 0

def slave_state():
    for k, v in m.info('replication').items():
        if k.startswith('slave') and isinstance(v, dict) and int(v.get('port', -1)) == rd_port:
            return str(v.get('state'))
    return None

samples = []
t0 = time.time()
rd.replicaof('127.0.0.1', master_port)
last = None
while time.time() - t0 < 900:
    now = time.time() - t0
    a, st = acked(), slave_state()
    samples.append((now, a, st))
    if st == 'online' and last == 'online':
        break
    last = st
    time.sleep(0.02)
final = samples[-1][1]
if final == 0:
    print("### ss returned no bytes_acked for the replication connection; aborting")
    raise SystemExit(1)
first_wb = next((t for t, a, s in samples if s == 'wait_bgsave'), None)
first_on = next((t for t, a, s in samples if s == 'online'), None)
print(f"### master reported wait_bgsave at {first_wb:.3f}s, online at {first_on:.3f}s; bytes acked at online = {final/1e6:.1f} MB")
print("### snapshot progress (byte fraction ~ bucket-scan fraction, keys are uniform over the 262144 buckets):")
marks = [0.02, 0.05, 0.10, 0.15, 0.25, 0.40, 0.50, 0.60, 0.75, 0.85, 0.95]
for f in marks:
    t = next((t for t, a, s in samples if a >= f * final and s == 'wait_bgsave'), None)
    print(f"###   {int(f*100):>3}% of the bytes (bucket ~{int(f*262144):>6}) reached at {t:.3f}s" if t is not None else f"###   {int(f*100):>3}% never seen while in snapshot")
for probe in (0.10, 0.20, 0.40, 0.50, 0.80, 1.0, 1.5, 2.0):
    a = max([a for t, a, s in samples if t <= probe], default=0)
    st = next((s for t, _, s in reversed(samples) if t <= probe), None)
    print(f"###   at {probe:>4.2f}s after REPLICAOF: {a/1e6:6.1f} MB acked = {100*a/final:5.1f}% of the snapshot, state={st}")
PY
