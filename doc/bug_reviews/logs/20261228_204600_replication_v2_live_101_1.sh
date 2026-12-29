#!/usr/bin/env bash
# Live two-process reproduction of bug 101.1 (bug_101 stage 2, AI agent 2).
#
#   A full resync whose snapshot overlaps WAL persists on the master silently loses the entries that a
#   persist moves from a WAL group into key buckets while SnapshotReader has already passed those buckets and
#   has not yet reached that WAL group. Probe keys are placed in several WAL groups (32 key buckets each) and
#   buffered in the WAL at HELLO time (binlog LSN <= baseLsn, so streaming can never repair them). During the
#   snapshot one ordinary client write per probe group crosses the default persist trigger and flushes the
#   group's WAL into its key buckets. The run records, per group, whether the probes survive on the replica.
#
#   Layout is the shipped default (estimateKeyNumber=10000000 -> 262144 buckets, 8192 wal groups of 32 buckets,
#   shortValueSizeTrigger=200, persist also when size >= 0.8*200 and the last persist is older than 2 ms).
#
#   Master preparation:
#     1. N_BULK keys with incompressible 200-byte values, none hashing into a probe group. They make the snapshot
#        span many SNAPSHOT_NEXT round trips (1 MiB budget each). With 1M keys a wal group holds ~122 entries,
#        below the persist trigger, so nearly everything is still in the WAL ('wal_key_count' ~ 1M): the bucket
#        scan is over at once and the transfer IS Stage.WAL, group by group. With 3M keys ~60% is persisted into
#        key buckets ('wal_key_count' ~ 1.2M) and the transfer is mostly Stage.BUCKETS.
#     2. 159 short-value probe keys per probe group: one entry below the persist trigger, so at HELLO they sit in
#        the group's WAL. Checked through 'manage slot 0 view-metrics' (wal_group_first_delay_short_values_size)
#        and 'manage slot 0 bucket <b> view-bucket-keys iterate' (same keyLoader.readKeyBuckets the snapshot uses).
#     3. Control replica: full resync, no trigger -> must converge.
#     4. Diverging replica: fresh REPLICAOF. The master reports it as state=wait_bgsave while the snapshot runs.
#        freeze  : DELAY_MS later the replica is SIGSTOPped, the trigger keys are written into every probe group
#                  (all groups persist), then SIGCONT.
#        natural : no freezing; DELAY_MS after wait_bgsave the trigger keys are written while the snapshot runs.
#
#   Observed (see the evidence log): whichever groups the cursor had already passed lose their probes, the others
#   keep them; the trigger keys themselves always arrive through streaming; master_link_status ends up with equal
#   offsets and no error on either side.
#
# usage: bug101_live_101_1.sh <N_BULK> <freeze|natural> <DELAY_MS> <TAG>      (env KEYS=<key file> JVM_OPTS=...; the key
#       placement file is generated on first use by 20261228_204600_replication_v2_live_keyfinder.sh)
set -u
N_BULK=${1:-400000}
MODE=${2:-freeze}
DELAY_MS=${3:-400}
TAG=${4:-run}
ROOT=/home/kerry/ws/velo
JAR=$ROOT/build/libs/velo-1.2.0.jar
JAVA=$(command -v java)
BASE=/tmp/opencode/bug101_live/$TAG
KEYS=${KEYS:-$BASE/keys.txt}
MD=$BASE/master
RC=$BASE/replica-control
RD=$BASE/replica-diverge
MASTER_PORT=$(( 21000 + (RANDOM % 4000) ))
RC_PORT=$(( MASTER_PORT + 1 ))
RD_PORT=$(( MASTER_PORT + 2 ))
JVM_OPTS=${JVM_OPTS:-"-XX:+UseZGC -XX:+ZGenerational -XX:MaxDirectMemorySize=64m -Xmx4g"}
PROBE_N=159
TRIGGER_N=100

echo "### $(date -Is)  HEAD=$(git -C "$ROOT" rev-parse --short HEAD)  jar=$(ls -l --time-style=+%H:%M:%S "$JAR" | awk '{print $6}')"
echo "### mode=$MODE N_BULK=$N_BULK x 200B random  probes=$PROBE_N per group  trigger keys=$TRIGGER_N per group  DELAY_MS=$DELAY_MS"
if [ ! -f "$KEYS" ]; then
  # shellcheck source=20261228_204600_replication_v2_live_keyfinder.sh
  source "$(dirname "$0")/20261228_204600_replication_v2_live_keyfinder.sh"
  bug101_gen_keys "$JAR" "$ROOT/build/libs/lib" "$KEYS" "$N_BULK" || exit 1
fi
echo "### key placement precomputed with the jar's own KeyHash/Wal.calcWalGroupIndex ($KEYS): $(head -1 "$KEYS")"
grep '^# group' "$KEYS" | sed 's/^/### /'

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
  [ -f "$RD/pid" ] && kill -CONT "$(cat "$RD/pid")" >/dev/null 2>&1
  for p in "$RD_PORT" "$RC_PORT" "$MASTER_PORT"; do redis-cli -p "$p" shutdown nosave >/dev/null 2>&1; done
  sleep 2
  for d in "$RD" "$RC" "$MD"; do [ -f "$d/pid" ] && kill -9 "$(cat "$d/pid")" >/dev/null 2>&1; done
}
trap cleanup EXIT

launch master "$MASTER_PORT" "$MD" "persist.binlogOn=true"
launch replica-control "$RC_PORT" "$RC" ""
launch replica-diverge "$RD_PORT" "$RD" ""
wait_pong "$MASTER_PORT" || exit 1
wait_pong "$RC_PORT" || exit 1
wait_pong "$RD_PORT" || exit 1
echo "### servers up: master=$MASTER_PORT pid $(cat "$MD/pid"), replica-control=$RC_PORT pid $(cat "$RC/pid"), replica-diverge=$RD_PORT pid $(cat "$RD/pid")"

python3 - "$MASTER_PORT" "$RC_PORT" "$RD_PORT" "$KEYS" "$N_BULK" "$MODE" "$DELAY_MS" "$PROBE_N" "$TRIGGER_N" "$RD/pid" <<'PY'
import os, signal, sys, time, random, redis
master_port, rc_port, rd_port = int(sys.argv[1]), int(sys.argv[2]), int(sys.argv[3])
keys_file, n_bulk, mode, delay_ms = sys.argv[4], int(sys.argv[5]), sys.argv[6], int(sys.argv[7])
probe_n, trigger_n, rd_pid_file = int(sys.argv[8]), int(sys.argv[9]), sys.argv[10]

groups = {}
for l in open(keys_file):
    if l.startswith('IN '):
        _, g, k, b = l.split()
        groups.setdefault(int(g), []).append((k, int(b.split('=')[1])))
bulk = [l.split()[1] for l in open(keys_file) if l.startswith('OUT ')][:n_bulk]
probes = {g: [k for k, _ in v[:probe_n]] for g, v in groups.items()}
trigs = {g: [k for k, _ in v[probe_n:probe_n + trigger_n]] for g, v in groups.items()}
assert len(bulk) == n_bulk and all(len(trigs[g]) == trigger_n for g in groups), (len(bulk),)

m = redis.Redis(host='127.0.0.1', port=master_port, socket_timeout=300)
rc = redis.Redis(host='127.0.0.1', port=rc_port, socket_timeout=300)
rd = redis.Redis(host='127.0.0.1', port=rd_port, socket_timeout=300)
rng = random.Random(101)
T0 = time.time()
def ts():
    return f"t+{time.time() - T0:6.2f}s"
def gl():
    return "/".join(f"g{g}(b{min(b for _, b in v)}..)" for g, v in sorted(groups.items()))

def metrics():
    txt = m.execute_command('manage', 'slot', '0', 'view-metrics').decode()
    d = {}
    for line in txt.splitlines():
        name, _, val = line.rpartition(' ')
        d[name.split('{')[0]] = val
    return (f"wal_key_count(all groups)={d['wal_key_count']} "
            f"wal_group_first_delay_short_values_size={d['wal_group_first_delay_short_values_size']} "
            f"wal_group_first_delay_values_size={d['wal_group_first_delay_values_size']} "
            f"wal_group_first_need_persist_count_total={d['wal_group_first_need_persist_count_total']}")

def bucket_keys(b):
    out = m.execute_command('manage', 'slot', '0', 'bucket', str(b), 'view-bucket-keys', 'iterate')
    if isinstance(out, bytes):
        out = out.decode()
    return str(out)

def probes_in_bucket(g):
    b = groups[g][0][1]
    txt = bucket_keys(b)
    return sum(1 for k in probes[g] if k in txt)

def count_exists(r, keys):
    p = r.pipeline(transaction=False)
    for k in keys:
        p.exists(k)
    return sum(p.execute())

def slave_state(port):
    # redis-py returns the slaveN lines as dicts; the raw line is 'slaveN:ip=...,port=...,state=wait_bgsave|online,offset=...,lag=0'
    for k, v in m.info('replication').items():
        if not k.startswith('slave'):
            continue
        if isinstance(v, dict):
            if int(v.get('port', -1)) == port:
                return str(v.get('state'))
        elif f'port={port},' in str(v):
            s = str(v)
            return s[s.index('state=') + 6:].split(',')[0]
    return None

def wait_state(port, want, what, timeout=900):
    t0 = time.time()
    while time.time() - t0 < timeout:
        if slave_state(port) == want:
            return time.time() - t0
        time.sleep(0.02)
    raise SystemExit(f"### {what} never reached state={want} (last={slave_state(port)})")

# 1. bulk load, incompressible values, nothing in a probe group
t = time.time()
p = m.pipeline(transaction=False)
for i, k in enumerate(bulk):
    p.set(k, rng.randbytes(200))
    if i % 5000 == 4999:
        p.execute()
p.execute()
print(f"### [{ts()}] master: loaded {n_bulk} keys x 200B random in {time.time() - t:.1f}s, dbsize={m.dbsize()}")

# 2. probes: 159 per group = one below the time based persist trigger
p = m.pipeline(transaction=False)
for g in sorted(groups):
    for i, k in enumerate(probes[g]):
        p.set(k, f'p{g}-{i}')
p.execute()
print(f"### [{ts()}] master: wrote {probe_n} probe keys into each of {len(groups)} wal groups {gl()}; dbsize={m.dbsize()}")
print(f"### [{ts()}] master metrics after probes: {metrics()}")
print(f"### [{ts()}] master: probes visible in their first bucket via keyLoader.readKeyBuckets: " +
      " ".join(f"g{g}={probes_in_bucket(g)}" for g in sorted(groups)))

# 3. control replica: full resync, no trigger
rc.replicaof('127.0.0.1', master_port)
t_ctrl = wait_state(rc_port, 'online', 'replica-control')
time.sleep(1.0)
print(f"### [{ts()}] CONTROL   replica-control sync={t_ctrl:.2f}s  probes on replica: " +
      " ".join(f"g{g}={count_exists(rc, probes[g])}/{probe_n}" for g in sorted(groups)) +
      f"  replica dbsize={rc.dbsize()} master dbsize={m.dbsize()}")
print(f"### [{ts()}] master metrics after control sync: {metrics()}")

# 4. diverging replica
rd.replicaof('127.0.0.1', master_port)
t_wb = wait_state(rd_port, 'wait_bgsave', 'replica-diverge')
print(f"### [{ts()}] DIVERGE   replica-diverge handshake done, master reports state=wait_bgsave (snapshot running) after {t_wb:.2f}s")
time.sleep(delay_ms / 1000.0)
if mode == 'freeze':
    rd_pid = int(open(rd_pid_file).read().split()[0])
    os.kill(rd_pid, signal.SIGSTOP)
    print(f"### [{ts()}] DIVERGE   replica-diverge (pid {rd_pid}) SIGSTOPped {delay_ms} ms into the snapshot: the master's cursor is parked in Stage.BUCKETS")
print(f"### [{ts()}] DIVERGE   master metrics before trigger: {metrics()}  probes in first bucket: " +
      " ".join(f"g{g}={probes_in_bucket(g)}" for g in sorted(groups)))
t = time.time()
p = m.pipeline(transaction=False)
for g in sorted(groups):
    for k in trigs[g]:
        p.set(k, f'trigger-{g}')
p.execute()
print(f"### [{ts()}] DIVERGE   trigger: one ordinary client write of {trigger_n} keys into each of the {len(groups)} probe groups ({time.time() - t:.3f}s)")
print(f"### [{ts()}] DIVERGE   master metrics after trigger:  {metrics()}  probes in first bucket: " +
      " ".join(f"g{g}={probes_in_bucket(g)}" for g in sorted(groups)))
print(f"### [{ts()}] DIVERGE   master GET of probes after trigger (normal read path): " +
      " ".join(f"g{g}={count_exists(m, probes[g])}/{probe_n}" for g in sorted(groups)))
if mode == 'freeze':
    os.kill(rd_pid, signal.SIGCONT)
    print(f"### [{ts()}] DIVERGE   replica-diverge SIGCONTinued")
t_div = wait_state(rd_port, 'online', 'replica-diverge')
time.sleep(1.5)
res = {g: count_exists(rd, probes[g]) for g in sorted(groups)}
tres = {g: count_exists(rd, trigs[g]) for g in sorted(groups)}
print(f"### [{ts()}] DIVERGE   replica-diverge online {t_div:.2f}s after handshake; PROBES ON REPLICA: " +
      " ".join(f"g{g}={res[g]}/{probe_n}" for g in sorted(groups)) +
      "  trigger keys on replica: " + " ".join(f"g{g}={tres[g]}/{trigger_n}" for g in sorted(groups)) +
      f"  replica dbsize={rd.dbsize()} master dbsize={m.dbsize()}")
for g in sorted(groups):
    if res[g] < probe_n:
        k = probes[g][0]
        print(f"### [{ts()}] DIVERGE   g{g}: GET {k}: master={m.get(k)!r} replica={rd.get(k)!r}")
print(f"### [{ts()}] master metrics at the end: {metrics()}  master GET of probes: " +
      " ".join(f"g{g}={count_exists(m, probes[g])}/{probe_n}" for g in sorted(groups)))
PY

echo "### replica-diverge INFO replication: $(redis-cli -p "$RD_PORT" info replication | grep -E '^(role|master_link_status|master_host|master_port|slave_repl_offset|master_repl_offset)' | tr -d '\r' | tr '\n' ' ')"
echo "### master INFO replication: $(redis-cli -p "$MASTER_PORT" info replication | grep -E '^(role|connected_slaves|master_repl_offset|slave[0-9]+)' | tr -d '\r' | tr '\n' ' ')"
echo "### replica-diverge log: ERROR lines = $(grep -c 'ERROR' "$RD/velo.log"); master log: ERROR lines = $(grep -c 'ERROR' "$MD/velo.log")"
grep 'WARN\|ERROR' "$RD/velo.log" | grep -iE 'upstream|snapshot|disconnect|timed out' | sed -E 's/[0-9]{4}-[0-9]{2}-[0-9]{2}[ T][0-9:.,]+//; s/sessionId=[0-9]+/sessionId=N/g' | cut -c1-170 | sort | uniq -c | sort -rn | head -4
