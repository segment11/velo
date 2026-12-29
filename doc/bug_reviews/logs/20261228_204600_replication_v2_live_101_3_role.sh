#!/usr/bin/env bash
# Live check of bug 101.3 (bug_101 stage 2, AI agent 2): what does ROLE answer on
#   A. a real standalone multi-slot server (slotNumber=2, slotWorkers=2): RGroup.parseSlots does not list
#      "role", so the request goes to a random slot worker and the reported master offset is that worker's slot;
#   B. a real cluster node with an empty slot worker (clusterEnabled=true, slotNumber=2, slotWorkers=2, fresh
#      directory): only inner slot 0 is initialised (LocalPersist.initSlots -> localAssignedInnerSlots falls back
#      to slot 0), so worker 1 owns no slot at all.
# usage: bug101_live_101_3_role.sh <TAG>
set -u
TAG=${1:-role}
ROOT=/home/kerry/ws/velo
JAR=$ROOT/build/libs/velo-1.2.0.jar
JAVA=$(command -v java)
BASE=/tmp/opencode/bug101_live/$TAG
SD=$BASE/standalone-2x2
CL=$BASE/cluster-2x2
SD_PORT=$(( 37000 + (RANDOM % 1000) ))
CL_PORT=$(( 38000 + (RANDOM % 1000) ))
JVM_OPTS=${JVM_OPTS:-"-XX:+UseZGC -XX:+ZGenerational -XX:MaxDirectMemorySize=64m -Xmx2g"}

echo "### $(date -Is)  HEAD=$(git -C "$ROOT" rev-parse --short HEAD)  jar=$(ls -l --time-style=+%H:%M:%S "$JAR" | awk '{print $6}')"
launch() { # name port dir extra-properties
  mkdir -p "$3"
  cat > "$3/velo-$1.properties" <<EOF
slotNumber=2
slotWorkers=2
netWorkers=1
estimateKeyNumber=10000000
dir=$3
net.listenAddresses=0.0.0.0:$2
$4
EOF
  (cd "$ROOT" && setsid nohup "$JAVA" $JVM_OPTS -jar "$JAR" "$3/velo-$1.properties" > "$3/velo.log" 2>&1 < /dev/null &)
  sleep 1
  pgrep -f -- "-jar $JAR $3/velo-$1.properties" > "$3/pid"
}
cleanup() {
  for p in "$CL_PORT" "$SD_PORT"; do redis-cli -p "$p" shutdown nosave >/dev/null 2>&1; done
  sleep 2
  for d in "$CL" "$SD"; do [ -f "$d/pid" ] && kill -9 "$(cat "$d/pid")" >/dev/null 2>&1; done
}
trap cleanup EXIT
launch standalone-2x2 "$SD_PORT" "$SD" "persist.binlogOn=true"
launch cluster-2x2 "$CL_PORT" "$CL" "clusterEnabled=true
persist.binlogOn=true"
for p in "$SD_PORT" "$CL_PORT"; do
  for _ in $(seq 1 120); do [ "$(redis-cli -p "$p" ping 2>/dev/null)" = "PONG" ] && break; sleep 0.5; done
done

python3 - "$SD_PORT" "$CL_PORT" <<'PY'
import random, sys, time, redis
from redis.exceptions import ResponseError
sd_port, cl_port = int(sys.argv[1]), int(sys.argv[2])
N = 60

def roles(port, n):
    r = redis.Redis(host='127.0.0.1', port=port, socket_timeout=10)
    out = []
    for _ in range(n):
        try:
            res = r.execute_command('ROLE')
            out.append('ok: ' + ('master offset=%s' % res[1] if res[0] == b'master' else str(res)))
        except ResponseError as e:
            out.append('ERROR: ' + str(e))
    return out

def summarize(title, out):
    kinds = {}
    for o in out:
        kinds[o] = kinds.get(o, 0) + 1
    print(f"### {title}: {len(out)} ROLE calls -> " + " | ".join(f"{v}x {k}" for k, v in sorted(kinds.items(), key=lambda kv: -kv[1])))
    seq = [o.split('offset=')[1] if 'offset=' in o else 'ERR' for o in out]
    print(f"###   sequence of master offsets (ERR = error reply): {' '.join(seq)}")
    offs = [int(x) for x in seq if x != 'ERR']
    mono = all(a <= b for a, b in zip(offs, offs[1:]))
    print(f"###   offsets never decrease across consecutive calls: {mono}")

sd = redis.Redis(host='127.0.0.1', port=sd_port, socket_timeout=10)
rng = random.Random(7)
p = sd.pipeline(transaction=False)
for i in range(400):
    p.set(f'k{i}', rng.randbytes(rng.randint(10, 120)))
p.execute()
print(f"### A. standalone slotNumber=2 slotWorkers=2: wrote 400 keys, dbsize={sd.dbsize()}")
summarize("A. standalone multi-slot server", roles(sd_port, N))

cl = redis.Redis(host='127.0.0.1', port=cl_port, socket_timeout=10)
info_server = cl.info('server')
try:
    set_reply = str(cl.execute_command('SET', 'foo', 'bar'))
except Exception as e:
    set_reply = f"{type(e).__name__}: {e}"
print(f"### B. cluster node: redis_mode={info_server.get('redis_mode')}; for context a data command on this unassigned node answers: SET foo bar -> {set_reply}")
out = roles(cl_port, N)
summarize("B. cluster node, fresh directory (no slot ranges assigned)", out)
errs = [o for o in out if o.startswith('ERROR')]
print(f"###   error share: {len(errs)}/{len(out)} = {100.0 * len(errs) / len(out):.0f}% (random worker choice: 1 of 2 workers owns no slot)")
PY

echo "### cluster node log: slots initialised / cluster meta lines:"
grep -E "One slot wal group number|Repl clusterx meta|clusterEnabled" "$CL/velo.log" | sed -E 's/[0-9]{4}-[0-9]{2}-[0-9]{2}[ T][0-9:.,]+//' | cut -c1-160 | sort | uniq -c | head -6
echo "### cluster node log: 'No one slot for current thread' occurrences = $(grep -c 'No one slot for current thread' "$CL/velo.log")"
echo "### standalone log: slots initialised = $(grep -c 'One slot wal group number' "$SD/velo.log"), cluster log: slots initialised = $(grep -c 'One slot wal group number' "$CL/velo.log")"
