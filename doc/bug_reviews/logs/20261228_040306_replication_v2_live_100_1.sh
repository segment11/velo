#!/usr/bin/env bash
# Live reproduction of bug 100.1 (bug_100 stage 2, AI agent 2).
#
#   A replica that is behind on >=65 big-string writes can never catch up: its FETCH reads a few KiB of
#   BIG_STRING_REF records that DownstreamRegistry.expandReadBatch inflates past Repl.MAX_CONTENT_LENGTH,
#   so the FETCH_BATCH can never be serialised (Repl.buffer() -> IllegalArgumentException) and the link
#   flaps forever from the same checkpoint. Control run with 60 refs (60 MiB < 64 MiB) must catch up.
#
# usage: bug100_live_100_1.sh <N_BIG_KEYS> <TAG>
set -u
N_BIG=${1:-70}
TAG=${2:-n70}
ROOT=/home/kerry/ws/velo
JAR=$ROOT/build/libs/velo-1.2.0.jar
JAVA=$(command -v java)
BASE=/tmp/opencode/bug100_live/$TAG
MD=$BASE/master
RD=$BASE/replica
MASTER_PORT=$(( 20000 + (RANDOM % 8000) ))
REPLICA_PORT=$(( MASTER_PORT + 1 ))
JVM_OPTS="-XX:+UseZGC -XX:+ZGenerational -XX:MaxDirectMemorySize=64m -Xmx2g"
OBSERVE_SECONDS=${OBSERVE_SECONDS:-30}

echo "### $(date -Is)  HEAD=$(git -C "$ROOT" rev-parse --short HEAD)  jar=$(ls -l --time-style=+%H:%M:%S "$JAR" | awk '{print $6}')"
echo "### N_BIG=$N_BIG x 1 MiB  master=$MASTER_PORT replica=$REPLICA_PORT  data=$BASE"

wait_pong() { for _ in $(seq 1 120); do [ "$(redis-cli -p "$1" ping 2>/dev/null)" = "PONG" ] && return 0; sleep 0.5; done; echo "### server on $1 never answered PONG"; return 1; }
wait_link_up() { for _ in $(seq 1 120); do redis-cli -p "$1" info replication 2>/dev/null | grep -q 'master_link_status:up' && return 0; sleep 0.5; done; echo "### replica on $1 never reached master_link_status:up"; return 1; }

launch() { # name port dir  (same properties VeloServer.groovy writes)
  mkdir -p "$3"
  cat > "$3/velo-$1.properties" <<EOF
slotNumber=1
slotWorkers=1
netWorkers=1
indexWorkers=1
dir=$3
net.listenAddresses=0.0.0.0:$2
replicaAnnounceIp=127.0.0.1
replicaAnnouncePort=$2
EOF
  (cd "$ROOT" && setsid nohup "$JAVA" $JVM_OPTS -jar "$JAR" "$3/velo-$1.properties" > "$3/velo.log" 2>&1 < /dev/null &)
  sleep 1
  pgrep -f -- "-jar $JAR $3/velo-$1.properties" > "$3/pid"
}
cleanup() {
  redis-cli -p "$REPLICA_PORT" shutdown nosave >/dev/null 2>&1
  redis-cli -p "$MASTER_PORT" shutdown nosave >/dev/null 2>&1
  sleep 2
  for d in "$RD" "$MD"; do [ -f "$d/pid" ] && kill -9 "$(cat "$d/pid")" >/dev/null 2>&1; done
}
trap cleanup EXIT

launch master "$MASTER_PORT" "$MD"
launch replica "$REPLICA_PORT" "$RD"
wait_pong "$MASTER_PORT" || exit 1
wait_pong "$REPLICA_PORT" || exit 1
echo "### both servers up: master pid $(cat "$MD/pid"), replica pid $(cat "$RD/pid")"

redis-cli -p "$REPLICA_PORT" replicaof 127.0.0.1 "$MASTER_PORT" >/dev/null
wait_link_up "$REPLICA_PORT" || exit 1
redis-cli -p "$MASTER_PORT" set warm 1 >/dev/null
sleep 2
echo "### t0 replica: $(redis-cli -p "$REPLICA_PORT" info replication | grep -E '^(role|master_link_status|master_host|master_port)' | tr -d '\r' | tr '\n' ' ')"
echo "### t0 replica GET warm (proof the link streams): $(redis-cli -p "$REPLICA_PORT" get warm)"

RPID=$(cat "$RD/pid")
kill -STOP "$RPID"
echo "### replica frozen with SIGSTOP (pid $RPID) — writes below pile up in the master binlog while the replica cannot FETCH"
python3 - "$MASTER_PORT" "$N_BIG" <<'PY'
import sys, time, redis
port, n = int(sys.argv[1]), int(sys.argv[2])
r = redis.Redis(host='127.0.0.1', port=port)
val = b'\x00' * (1024 * 1024)
t = time.time()
pipe = r.pipeline(transaction=False)
for i in range(n):
    pipe.set(f'big:{i}', val)
pipe.execute()
print(f"### master: wrote {n} keys x 1 MiB in {time.time() - t:.1f}s (binlog grows by ~{n * 110} bytes of BIG_STRING_REF records)")
PY
kill -CONT "$RPID"
echo "### replica resumed with SIGCONT — observing for ${OBSERVE_SECONDS}s"

for ((t = 1; t <= OBSERVE_SECONDS; t++)); do
  sleep 1
  s=$(redis-cli -p "$REPLICA_PORT" info replication 2>/dev/null | grep -E '^master_link_status' | tr -d '\r')
  c=$(redis-cli -p "$REPLICA_PORT" strlen "big:$((N_BIG - 1))" 2>/dev/null | head -1)
  echo "### t+${t}s replica $s strlen(big:$((N_BIG - 1)))=$c"
done

echo "### final replica INFO replication: $(redis-cli -p "$REPLICA_PORT" info replication | grep -E '^(role|master_link_status|master_host|master_port)' | tr -d '\r' | tr '\n' ' ')"
echo "### final replica STRLEN of all big keys: $(for i in $(seq 0 $((N_BIG - 1))); do redis-cli -p "$REPLICA_PORT" strlen "big:$i" 2>/dev/null | head -1; done | sort | uniq -c | tr '\n' ';')"
echo "### final master INFO replication: $(redis-cli -p "$MASTER_PORT" info replication | grep -E '^(role|connected_slaves|slave[0-9]+)' | tr -d '\r' | tr '\n' ' ')"
echo "### master log: 'exceeds max length' occurrences = $(grep -c 'exceeds max length' "$MD/velo.log")"
grep -E 'exceeds max length' "$MD/velo.log" | cut -c1-220 | sort | uniq -c | sort -rn | head -3
echo "### master log: distinct WARN/ERROR lines about the replica link (top 6):"
grep -E 'WARN|ERROR' "$MD/velo.log" | grep -iE 'repl|downstream|fetch|session|disconnect|exception' | sed -E 's/[0-9]{4}-[0-9]{2}-[0-9]{2}[ T][0-9:.,]+//; s/sessionId=[0-9]+/sessionId=N/g; s/[0-9a-f]{8}-[0-9a-f-]{27}/UUID/g' | cut -c1-200 | sort | uniq -c | sort -rn | head -6
echo "### replica log: 'Scheduling upstream reconnect' count = $(grep -c 'Scheduling upstream reconnect' "$RD/velo.log")"
echo "### replica log: last 6 repl lines:"
grep -E 'Scheduling upstream reconnect|transport disconnected|Received fatal|FETCH_BATCH|Received' "$RD/velo.log" | tail -6 | cut -c1-220
