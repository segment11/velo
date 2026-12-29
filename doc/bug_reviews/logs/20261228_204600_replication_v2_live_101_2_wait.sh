#!/usr/bin/env bash
# Live Velo-vs-Redis 7.2 differential for bug 101.2 (bug_101 stage 2, AI agent 2).
#
#   A replica that is connected but cannot acknowledge (SIGSTOP) while the client writes, then:
#       SET k v ; WAIT 1 30  -> both answer 0 (timed out)
#       WAIT 1 1000          -> Redis keeps waiting for the SAME write offset and answers 0 after ~1 s;
#                               Velo cleared the client's write table when it wrote the previous WAIT reply,
#                               so it answers 1 at once although the replica acknowledged nothing (false positive).
#   After SIGCONT, WAIT 1 2000 answers 1 on both (on Velo only because an empty table counts online replicas).
#
# usage: bug101_live_101_2_wait.sh <TAG>
set -u
TAG=${1:-wait}
ROOT=/home/kerry/ws/velo
JAR=$ROOT/build/libs/velo-1.2.0.jar
JAVA=$(command -v java)
BASE=/tmp/opencode/bug101_live/$TAG
VM=$BASE/velo-master
VR=$BASE/velo-replica
VELO_PORT=$(( 30000 + (RANDOM % 3000) ))
VELO_REPLICA_PORT=$(( VELO_PORT + 1 ))
REDIS_PORT=$(( 34000 + (RANDOM % 3000) ))
REDIS_REPLICA_PORT=$(( REDIS_PORT + 1 ))
JVM_OPTS=${JVM_OPTS:-"-XX:+UseZGC -XX:+ZGenerational -XX:MaxDirectMemorySize=64m -Xmx2g"}

echo "### $(date -Is)  HEAD=$(git -C "$ROOT" rev-parse --short HEAD)  jar=$(ls -l --time-style=+%H:%M:%S "$JAR" | awk '{print $6}')"
echo "### redis: $(redis-server --version | cut -d' ' -f1-3)   velo: $JAR   velo master=$VELO_PORT replica=$VELO_REPLICA_PORT  redis master=$REDIS_PORT replica=$REDIS_REPLICA_PORT"

launch() { # name port dir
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
  for f in "$VR/pid" "$BASE/redis-replica.pid"; do [ -f "$f" ] && kill -CONT "$(cat "$f")" >/dev/null 2>&1; done
  redis-cli -p "$VELO_REPLICA_PORT" shutdown nosave >/dev/null 2>&1
  redis-cli -p "$VELO_PORT" shutdown nosave >/dev/null 2>&1
  redis-cli -p "$REDIS_REPLICA_PORT" shutdown nosave >/dev/null 2>&1
  redis-cli -p "$REDIS_PORT" shutdown nosave >/dev/null 2>&1
  sleep 2
  for d in "$VR" "$VM"; do [ -f "$d/pid" ] && kill -9 "$(cat "$d/pid")" >/dev/null 2>&1; done
  for f in "$BASE/redis-master.pid" "$BASE/redis-replica.pid"; do [ -f "$f" ] && kill -9 "$(cat "$f")" >/dev/null 2>&1; done
}
trap cleanup EXIT

launch master "$VELO_PORT" "$VM" "persist.binlogOn=true"
launch replica "$VELO_REPLICA_PORT" "$VR" ""
redis-server --port "$REDIS_PORT" --daemonize yes --save "" --appendonly no --dir "$BASE" --pidfile "$BASE/redis-master.pid" --logfile "$BASE/redis-master.log"
redis-server --port "$REDIS_REPLICA_PORT" --daemonize yes --save "" --appendonly no --dir "$BASE" --pidfile "$BASE/redis-replica.pid" --logfile "$BASE/redis-replica.log"
for p in "$VELO_PORT" "$VELO_REPLICA_PORT" "$REDIS_PORT" "$REDIS_REPLICA_PORT"; do
  for _ in $(seq 1 120); do [ "$(redis-cli -p "$p" ping 2>/dev/null)" = "PONG" ] && break; sleep 0.5; done
done
redis-cli -p "$VELO_REPLICA_PORT" replicaof 127.0.0.1 "$VELO_PORT" >/dev/null
redis-cli -p "$REDIS_REPLICA_PORT" replicaof 127.0.0.1 "$REDIS_PORT" >/dev/null

python3 - "$VELO_PORT" "$VELO_REPLICA_PORT" "$REDIS_PORT" "$REDIS_REPLICA_PORT" "$VR/pid" "$BASE/redis-replica.pid" <<'PY'
import os, signal, sys, time, redis
vp, vr, rp, rr_, vr_pid_file, rr_pid_file = [int(x) for x in sys.argv[1:5]] + sys.argv[5:7]
vm = redis.Redis(host='127.0.0.1', port=vp, socket_timeout=30)
rc = redis.Redis(host='127.0.0.1', port=vr, socket_timeout=30)
rm = redis.Redis(host='127.0.0.1', port=rp, socket_timeout=30)
rr = redis.Redis(host='127.0.0.1', port=rr_, socket_timeout=30)

def wait_up(r, what):
    t0 = time.time()
    while time.time() - t0 < 120:
        if r.info('replication').get('master_link_status') == 'up':
            return time.time() - t0
        time.sleep(0.1)
    raise SystemExit(f"### {what} never reached master_link_status:up")

ACKED = {}
def timed_wait(master, replica, num, ms, what):
    # the replica is frozen, so its acknowledged offset is the one read before the freeze
    t = time.time()
    n = master.execute_command('WAIT', num, ms)
    dt = (time.time() - t) * 1000
    print(f"### {what:<22} WAIT {num} {ms:<5} -> {n}   after {dt:7.1f} ms   (master offset={master.info('replication').get('master_repl_offset')}, replica acked offset={ACKED[what]})")
    return n, dt

print(f"### both links up: velo after {wait_up(rc, 'velo replica'):.2f}s, redis after {wait_up(rr, 'redis replica'):.2f}s")
vm.set('warm', '1'); rm.set('warm', '1')
time.sleep(0.5)

vr_pid, rr_pid = int(open(vr_pid_file).read().split()[0]), int(open(rr_pid_file).read().strip())
ACKED['VELO'], ACKED['REDIS 7.2.11'] = rc.info('replication').get('slave_repl_offset'), rr.info('replication').get('slave_repl_offset')
os.kill(vr_pid, signal.SIGSTOP); os.kill(rr_pid, signal.SIGSTOP)
print("### both replicas SIGSTOPped: connected, but unable to fetch / acknowledge")
time.sleep(0.3)
vm.set('k1', 'v1'); rm.set('k1', 'v1')
print("### client: SET k1 v1 on both masters")
timed_wait(vm, rc, 1, 30, 'VELO'); timed_wait(rm, rr, 1, 30, 'REDIS 7.2.11')
print("### client retries on the same connection: WAIT 1 1000 for the SAME unacknowledged write")
vn, vdt = timed_wait(vm, rc, 1, 1000, 'VELO'); rn, rdt = timed_wait(rm, rr, 1, 1000, 'REDIS 7.2.11')
print("### second retry: WAIT 1 500")
timed_wait(vm, rc, 1, 500, 'VELO'); timed_wait(rm, rr, 1, 500, 'REDIS 7.2.11')
ACKED_FROZEN = dict(ACKED)
os.kill(vr_pid, signal.SIGCONT); os.kill(rr_pid, signal.SIGCONT)
time.sleep(1.0)
ACKED['VELO'], ACKED['REDIS 7.2.11'] = rc.info('replication').get('slave_repl_offset'), rr.info('replication').get('slave_repl_offset')
print("### both replicas SIGCONTinued and caught up; a fresh WAIT 1 2000 now:")
timed_wait(vm, rc, 1, 2000, 'VELO'); timed_wait(rm, rr, 1, 2000, 'REDIS 7.2.11')
print("### replica has k1 now: velo=%s redis=%s" % (rc.get('k1'), rr.get('k1')))
print("### VERDICT: " + ("DIVERGENCE REPRODUCED - the retried WAIT answered %d on Velo after %.0f ms although the replica's acknowledged offset had not moved (still %s, see the WAIT lines above), Redis 7.2.11 answered %d after %.0f ms"
      % (vn, vdt, ACKED_FROZEN['VELO'], rn, rdt) if (vn == 1 and rn == 0) else f"see lines above (velo={vn}/{vdt:.0f}ms, redis={rn}/{rdt:.0f}ms)"))
PY
