#!/usr/bin/env bash
# MVP-3 real test (VM variant, same constraints as MVP-0/1/2/A1):
# two Conductor groups (8081/8082) sharing one MariaDB instance with
# separate databases, one ES cluster with per-group indexPrefix,
# Redis 7.4 (Streams), Notify (ingest [::1]:18090, gRPC 127.0.0.1:18091)
# and Go workers. Conductor task_publisher is pure configuration;
# each group publishes to /{token}/{group}/task_status.
# MariaDB via Unix socket, ES + ingest via IPv6 loopback; production
# design uses plain TCP everywhere. Worker fallback poll is shortened
# to 8s for the test (production 30-60s).
set -uo pipefail
cd "$(dirname "$0")"
ROOT="$(cd ../.. && pwd)"
APP="$ROOT/.local/conductor-app"
# Conductor jar under test; default is the extracted 3.22.0 image jar.
# For the 3.21.22 full-chain comparison set CONDUCTOR_JAR to the
# Maven Central 3.21.22 boot jar (see deploy/v1-32122/).
CONDUCTOR_JAR="${CONDUCTOR_JAR:-$APP/conductor-server.jar}"
echo "CONDUCTOR_JAR=$CONDUCTOR_JAR"
JAVA="$APP/jvm/java-21-openjdk-amd64/bin/java"
GO="${GO:-$HOME/.local/go/bin/go}"
TOKEN="mvp3-test-token"
: "${MARIADB_ROOT_PASSWORD:=mvp3-root-dev}"
export MARIADB_ROOT_PASSWORD
export CONTAINERS_CONF="${CONTAINERS_CONF:-$HOME/.config/containers/containers.conf}"
PODMAN="podman --root $HOME/.local/share/containers/storage --runroot /tmp/containers-run"
LOGDIR="$ROOT/.local/mvp3-logs"
WORK="$ROOT/.local/mvp3"
mkdir -p "$LOGDIR" "$WORK"
PIDS=""

cleanup() {
  for pid in $PIDS; do kill "$pid" >/dev/null 2>&1 || true; done
  pkill -f "$WORK/notify -config" >/dev/null 2>&1 || true
  pkill -f "$WORK/worker -config" >/dev/null 2>&1 || true
  $PODMAN rm -f -v mvp3-es mvp3-mariadb mvp3-redis >/dev/null 2>&1 || true
}
trap cleanup EXIT
cleanup

[ -x "$JAVA" ] && [ -f "$CONDUCTOR_JAR" ] || {
  echo "FAIL: extracted conductor app missing under $APP"; exit 1; }

echo "== build notify + worker"
(cd "$ROOT" && "$GO" build -o "$WORK/notify" ./cmd/notify && \
  "$GO" build -o "$WORK/worker" ./cmd/worker) || exit 1

rm -rf /tmp/mvp3-sock /tmp/mvp3-redis
mkdir -p /tmp/mvp3-sock /tmp/mvp3-redis; chmod 777 /tmp/mvp3-sock /tmp/mvp3-redis
chmod 755 init; chmod 644 init/*.sql
$PODMAN run --replace --name mvp3-mariadb --network host \
  -v /tmp/mvp3-sock:/run/mysqld \
  -v "$PWD/init:/docker-entrypoint-initdb.d:ro" \
  -e MARIADB_ROOT_PASSWORD \
  docker.io/library/mariadb:10.11 \
  --port=13306 --innodb-buffer-pool-size=128M --max-connections=80 --max-allowed-packet=64M \
  >"$LOGDIR/mariadb.log" 2>&1 &

$PODMAN run --replace --name mvp3-es --network host \
  -e discovery.type=single-node -e http.port=19200 -e xpack.security.enabled=false \
  -e ES_JAVA_OPTS="-Xms512m -Xmx512m" \
  docker.elastic.co/elasticsearch/elasticsearch:7.17.11 \
  >"$LOGDIR/es.log" 2>&1 &

start_redis() {
  $PODMAN run --replace --name mvp3-redis --network host \
    -v /tmp/mvp3-redis:/data \
    docker.io/library/redis:7.4-alpine \
    redis-server --port 16379 --appendonly yes --dir /data \
    >>"$LOGDIR/redis.log" 2>&1 &
  echo $!
}
PID_REDIS=$(start_redis)

echo "waiting for MariaDB, ES, Redis..."
ES_OK=0; DB_OK=0; REDIS_OK=0
for i in $(seq 1 60); do
  curl -sf -m 3 http://127.0.0.1:19200/_cluster/health >/dev/null 2>&1 && ES_OK=1 || ES_OK=0
  [ -S /tmp/mvp3-sock/mysqld.sock ] && DB_OK=1 || DB_OK=0
  python3 -c "import socket;s=socket.create_connection(('127.0.0.1',16379),2);s.sendall(b'PING\r\n');assert b'PONG' in s.recv(64)" 2>/dev/null && REDIS_OK=1 || REDIS_OK=0
  [ "$ES_OK" = 1 ] && [ "$DB_OK" = 1 ] && [ "$REDIS_OK" = 1 ] && break
  sleep 5
done
echo "ES_OK=$ES_OK DB_OK=$DB_OK REDIS_OK=$REDIS_OK"
[ "$ES_OK" = 1 ] && [ "$DB_OK" = 1 ] && [ "$REDIS_OK" = 1 ] || { echo "FAIL: dependencies not ready"; exit 1; }
sleep 5

cat > "$WORK/notify.json" <<EOF
{"httpListen":"[::1]:18090","grpcListen":"127.0.0.1:18091",
 "redisAddr":"127.0.0.1:16379","stream":"notify:task-scheduled",
 "consumerGroup":"notify","consumerName":"notify-1","token":"$TOKEN",
 "groups":["group-a","group-b"],"wakeK":3,"coalesceMs":150,"heartbeatSec":5}
EOF

start_notify() {
  env -u http_proxy -u https_proxy -u HTTP_PROXY -u HTTPS_PROXY \
    "$WORK/notify" -config "$WORK/notify.json" >>"$LOGDIR/notify.log" 2>&1 &
  echo $!
}

start_worker() { # id group conductorURL domain
  local id="$1" group="$2" url="$3" domain="$4"
  cat > "$WORK/worker-$id.json" <<EOF
{"workerId":"$id","groupId":"$group","conductorURL":"$url",
 "notifyAddr":"127.0.0.1:18091","token":"$TOKEN",
 "taskTypes":["mvp3_echo_task"],"domain":"$domain","fallbackPollSec":8}
EOF
  env -u http_proxy -u https_proxy -u HTTP_PROXY -u HTTPS_PROXY \
    "$WORK/worker" -config "$WORK/worker-$id.json" \
    >>"$LOGDIR/worker-$id.log" 2>&1 &
  echo $!
}

start_group() { # name port database
  local name="$1" port="$2" db="$3"
  cat > "$WORK/config-$name.properties" <<EOF
server.port=$port
conductor.db.type=mysql
conductor.queue.type=mysql
spring.datasource.url=jdbc:mariadb://localhost/$db?localSocket=/tmp/mvp3-sock/mysqld.sock&sslMode=disable
spring.datasource.username=$db
spring.datasource.password=$db
spring.datasource.driver-class-name=org.mariadb.jdbc.Driver
conductor.indexing.enabled=true
conductor.indexing.type=elasticsearch
conductor.elasticsearch.url=http://[::1]:19200
conductor.elasticsearch.indexPrefix=conductor_${name//-/_}
conductor.elasticsearch.version=7
conductor.elasticsearch.clusterHealthColor=yellow
conductor.metrics-prometheus.enabled=false
loadSample=false
conductor.task-status-listener.type=task_publisher
conductor.workflow-status-listener.type=workflow_publisher
conductor.status-notifier.notification.url=http://[::1]:18090/$TOKEN/$name
conductor.status-notifier.notification.endpointTask=task_status
conductor.status-notifier.notification.endpointWorkflow=workflow_status
conductor.status-notifier.notification.subscribedTaskStatuses=SCHEDULED
conductor.status-notifier.notification.request-timeout-msread=3000
conductor.status-notifier.notification.request-time-out-ms-connect=1000
EOF
  env -u http_proxy -u https_proxy -u HTTP_PROXY -u HTTPS_PROXY \
    "$JAVA" -Xms256m -Xmx640m \
    -DCONDUCTOR_CONFIG_FILE="$WORK/config-$name.properties" \
    -cp "$CONDUCTOR_JAR:$ROOT/deploy/mvp0/ext/mariadb-java-client-3.4.1.jar:$ROOT/deploy/mvp0/ext/jna-5.17.0.jar:$ROOT/deploy/mvp0/ext/jna-platform-5.17.0.jar" \
    org.springframework.boot.loader.launch.JarLauncher \
    >"$LOGDIR/conductor-$name.log" 2>&1 &
  echo $!
}

wait_health() { # port logfile label
  local port="$1" log="$2" label="$3" health=""
  for i in $(seq 1 72); do
    if health=$(curl -sf -m 3 "http://127.0.0.1:$port/health" 2>/dev/null); then break; fi
    grep -q "APPLICATION FAILED TO START\|Application run failed" "$log" 2>/dev/null && break
    sleep 5
  done
  echo "$label health: $health"
  [ -n "$health" ]
}

: > "$LOGDIR/notify.log"
echo "starting notify (18090/18091)..."
PID_NOTIFY=$(start_notify); PIDS="$PIDS $PID_NOTIFY"
sleep 1

echo "starting group-a (8081) and group-b (8082) with task_publisher..."
PID_A=$(start_group group-a 8081 conductor_group_a); PIDS="$PIDS $PID_A"
PID_B=$(start_group group-b 8082 conductor_group_b); PIDS="$PIDS $PID_B"
wait_health 8081 "$LOGDIR/conductor-group-a.log" group-a || { echo "FAIL group-a"; grep -E 'Caused by|ERROR' "$LOGDIR/conductor-group-a.log" | tail -10; exit 1; }
wait_health 8082 "$LOGDIR/conductor-group-b.log" group-b || { echo "FAIL group-b"; grep -E 'Caused by|ERROR' "$LOGDIR/conductor-group-b.log" | tail -10; exit 1; }

for w in w-a1 w-b1 w-gpu; do : > "$LOGDIR/worker-$w.log"; done
PID_WA=$(start_worker w-a1 group-a http://127.0.0.1:8081 ""); PIDS="$PIDS $PID_WA"
PID_WB=$(start_worker w-b1 group-b http://127.0.0.1:8082 ""); PIDS="$PIDS $PID_WB"
PID_WG=$(start_worker w-gpu group-a http://127.0.0.1:8081 "gpu"); PIDS="$PIDS $PID_WG"

export MVP3_LOGDIR="$LOGDIR" MVP3_WORK="$WORK"
run_phase() {
  echo "== $1"
  python3 ./test_mvp3.py "$1" 2>&1 | tee "$LOGDIR/$1.log"
  local rc=${PIPESTATUS[0]}
  echo "${1^^}_EXIT=$rc"
  [ "$rc" = 0 ] || { echo "MVP3_PASS=no"; exit 1; }
}

run_phase phase1
run_phase phase2

echo "== starting extra group-a workers w-a2..w-a7 for K test"
for i in 2 3 4 5 6 7; do
  : > "$LOGDIR/worker-w-a$i.log"
  pid=$(start_worker "w-a$i" group-a http://127.0.0.1:8081 ""); PIDS="$PIDS $pid"
done
run_phase phase3
pkill -f "worker-w-a[2-7].json" >/dev/null 2>&1 || true
sleep 1

echo "== stopping notify (fallback poll must cover)"
kill "$PID_NOTIFY" >/dev/null 2>&1 || true; sleep 2
run_phase phase4
echo "== restarting notify"
PID_NOTIFY=$(start_notify); PIDS="$PIDS $PID_NOTIFY"; sleep 1
run_phase phase5

echo "== stopping redis (ingest 503, fallback poll must cover)"
$PODMAN stop mvp3-redis >/dev/null 2>&1 || true; sleep 2
run_phase phase6
echo "== restarting redis"
PID_REDIS=$(start_redis); sleep 3
run_phase phase7

echo "== stream resume: pending unacked entry while notify down"
grep -c "wakeup group=" "$LOGDIR/worker-w-a1.log" > "$WORK/phase8-before.txt" || echo 0 > "$WORK/phase8-before.txt"
kill "$PID_NOTIFY" >/dev/null 2>&1 || true; sleep 2
python3 - <<'PY'
import socket
s = socket.create_connection(("127.0.0.1", 16379), 5)
def cmd(*args):
    out = f"*{len(args)}\r\n".encode()
    for a in args:
        b = str(a).encode()
        out += f"${len(b)}\r\n".encode() + b + b"\r\n"
    s.sendall(out)
    return s.recv(65536)
print(cmd("XADD", "notify:task-scheduled", "*",
          "groupId", "group-a", "taskType", "mvp3_echo_task", "domain", "",
          "taskId", "phase8-pending-task", "retryCount", "0",
          "scheduledTime", "2026-12-11T00:00:00Z"))
# Read as consumer notify-1 without ack -> stays pending for replay.
print(cmd("XREADGROUP", "GROUP", "notify", "notify-1", "COUNT", "10",
          "STREAMS", "notify:task-scheduled", ">")[:200])
PY
PID_NOTIFY=$(start_notify); PIDS="$PIDS $PID_NOTIFY"; sleep 1
run_phase phase8

echo "MVP3_PASS=yes"
