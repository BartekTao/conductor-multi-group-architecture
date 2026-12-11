#!/usr/bin/env bash
# Composite (綜合) real test, 3.21.22 baseline (VM variant):
# MariaDB (socket) + ES (IPv6) + Redis via Podman --network host;
# Conductor group-a/b as host Java (8281/8282) from the official
# 3.21.22 boot jar; Coordinator (18280, MariaDB store); Notify
# (ingest [::1]:18290, gRPC 18291). The Python driver starts the
# 6 worker instances itself (alpha x2, beta/gamma/delta/epsilon x1)
# so it can kill/restart them mid-scenario.
set -uo pipefail
cd "$(dirname "$0")"
ROOT="$(cd ../.. && pwd)"
APP="$ROOT/.local/conductor-app"
CONDUCTOR_JAR="${CONDUCTOR_JAR:-$ROOT/.local/v1-32122/conductor-server-3.21.22-boot.jar}"
echo "CONDUCTOR_JAR=$CONDUCTOR_JAR"
JAVA="$APP/jvm/java-21-openjdk-amd64/bin/java"
GO="${GO:-$HOME/.local/go/bin/go}"
TOKEN="comp-notify-token-dev"
API_KEY="comp-api-key-dev"
ADMIN_KEY="comp-admin-key-dev"
: "${MARIADB_ROOT_PASSWORD:=comp-root-dev}"
export MARIADB_ROOT_PASSWORD
export CONTAINERS_CONF="${CONTAINERS_CONF:-$HOME/.config/containers/containers.conf}"
PODMAN="podman --root $HOME/.local/share/containers/storage --runroot /tmp/containers-run"
LOGDIR="$ROOT/.local/comp-logs"
WORK="$ROOT/.local/comp"
mkdir -p "$LOGDIR" "$WORK"
PIDS=""

cleanup() {
  for pid in $PIDS; do kill "$pid" >/dev/null 2>&1 || true; done
  pkill -f "$WORK/coordinator -config" >/dev/null 2>&1 || true
  pkill -f "$WORK/notify -config" >/dev/null 2>&1 || true
  pkill -f "$WORK/worker -config" >/dev/null 2>&1 || true
  $PODMAN rm -f -v comp-es comp-mariadb comp-redis >/dev/null 2>&1 || true
}
trap cleanup EXIT
cleanup

[ -x "$JAVA" ] && [ -f "$CONDUCTOR_JAR" ] || {
  echo "FAIL: java or 3.21.22 jar missing (run deploy/v1-32122/full-chain.sh once to fetch)"; exit 1; }

echo "== build coordinator + notify + worker"
(cd "$ROOT" && "$GO" build -o "$WORK/coordinator" ./cmd/coordinator && \
  "$GO" build -o "$WORK/notify" ./cmd/notify && \
  "$GO" build -o "$WORK/worker" ./cmd/worker) || exit 1

rm -rf /tmp/comp-sock /tmp/comp-redis
mkdir -p /tmp/comp-sock /tmp/comp-redis; chmod 777 /tmp/comp-sock /tmp/comp-redis
chmod 755 init; chmod 644 init/*.sql
$PODMAN run --replace --name comp-mariadb --network host \
  -v /tmp/comp-sock:/run/mysqld \
  -v "$PWD/init:/docker-entrypoint-initdb.d:ro" \
  -e MARIADB_ROOT_PASSWORD \
  docker.io/library/mariadb:10.11 \
  --port=13308 --innodb-buffer-pool-size=128M --max-connections=100 --max-allowed-packet=64M \
  >"$LOGDIR/mariadb.log" 2>&1 &

$PODMAN run --replace --name comp-es --network host \
  -e discovery.type=single-node -e http.port=19202 -e xpack.security.enabled=false \
  -e ES_JAVA_OPTS="-Xms384m -Xmx384m" \
  docker.elastic.co/elasticsearch/elasticsearch:7.17.11 \
  >"$LOGDIR/es.log" 2>&1 &

$PODMAN run --replace --name comp-redis --network host \
  -v /tmp/comp-redis:/data \
  docker.io/library/redis:7.4-alpine \
  redis-server --port 16381 --appendonly yes --dir /data \
  >"$LOGDIR/redis.log" 2>&1 &

echo "waiting for MariaDB, ES, Redis..."
ES_OK=0; DB_OK=0; REDIS_OK=0
for i in $(seq 1 60); do
  curl -sf -m 3 http://127.0.0.1:19202/_cluster/health >/dev/null 2>&1 && ES_OK=1 || ES_OK=0
  [ -S /tmp/comp-sock/mysqld.sock ] && DB_OK=1 || DB_OK=0
  python3 -c "import socket;s=socket.create_connection(('127.0.0.1',16381),2);s.sendall(b'PING\r\n');assert b'PONG' in s.recv(64)" 2>/dev/null && REDIS_OK=1 || REDIS_OK=0
  [ "$ES_OK" = 1 ] && [ "$DB_OK" = 1 ] && [ "$REDIS_OK" = 1 ] && break
  sleep 5
done
echo "ES_OK=$ES_OK DB_OK=$DB_OK REDIS_OK=$REDIS_OK"
[ "$ES_OK" = 1 ] && [ "$DB_OK" = 1 ] && [ "$REDIS_OK" = 1 ] || { echo "FAIL: dependencies not ready"; exit 1; }
sleep 5

cat > "$WORK/notify.json" <<EOF
{"httpListen":"[::1]:18290","grpcListen":"127.0.0.1:18291",
 "redisAddr":"127.0.0.1:16381","stream":"notify:task-scheduled",
 "replicaId":"notify-1","token":"$TOKEN",
 "groups":["group-a","group-b"],"wakeK":3,"coalesceMs":150,"heartbeatSec":5}
EOF
env -u http_proxy -u https_proxy -u HTTP_PROXY -u HTTPS_PROXY \
  "$WORK/notify" -config "$WORK/notify.json" >"$LOGDIR/notify.log" 2>&1 &
PID_N=$!; PIDS="$PIDS $PID_N"
sleep 1

start_group() { # name port database
  local name="$1" port="$2" db="$3"
  cat > "$WORK/config-$name.properties" <<EOF
server.port=$port
conductor.db.type=mysql
conductor.queue.type=mysql
spring.datasource.url=jdbc:mariadb://localhost/$db?localSocket=/tmp/comp-sock/mysqld.sock&sslMode=disable
spring.datasource.username=$db
spring.datasource.password=$db
spring.datasource.driver-class-name=org.mariadb.jdbc.Driver
conductor.indexing.enabled=true
conductor.indexing.type=elasticsearch
conductor.elasticsearch.url=http://[::1]:19202
conductor.elasticsearch.indexPrefix=conductor_${name//-/_}
conductor.elasticsearch.version=7
conductor.elasticsearch.clusterHealthColor=yellow
conductor.metrics-prometheus.enabled=false
loadSample=false
conductor.task-status-listener.type=task_publisher
conductor.workflow-status-listener.type=workflow_publisher
conductor.status-notifier.notification.url=http://[::1]:18290/$TOKEN/$name
conductor.status-notifier.notification.endpointTask=task_status
conductor.status-notifier.notification.endpointWorkflow=workflow_status
conductor.status-notifier.notification.subscribedTaskStatuses=SCHEDULED
conductor.status-notifier.notification.request-timeout-msread=3000
conductor.status-notifier.notification.request-time-out-ms-connect=1000
EOF
  env -u http_proxy -u https_proxy -u HTTP_PROXY -u HTTPS_PROXY \
    "$JAVA" -Xms128m -Xmx448m \
    -DCONDUCTOR_CONFIG_FILE="$WORK/config-$name.properties" \
    -cp "$CONDUCTOR_JAR:$ROOT/deploy/mvp0/ext/mariadb-java-client-3.4.1.jar:$ROOT/deploy/mvp0/ext/jna-5.17.0.jar:$ROOT/deploy/mvp0/ext/jna-platform-5.17.0.jar" \
    org.springframework.boot.loader.launch.JarLauncher \
    >"$LOGDIR/conductor-$name.log" 2>&1 &
  echo $!
}

wait_health() {
  local port="$1" log="$2" label="$3" health=""
  for i in $(seq 1 72); do
    if health=$(curl -sf -m 3 "http://127.0.0.1:$port/health" 2>/dev/null); then break; fi
    grep -q "APPLICATION FAILED TO START\|Application run failed" "$log" 2>/dev/null && break
    sleep 5
  done
  echo "$label health: $health"
  [ -n "$health" ]
}

echo "starting group-a (8281) and group-b (8282) on 3.21.22..."
PID_A=$(start_group group-a 8281 conductor_group_a); PIDS="$PIDS $PID_A"
PID_B=$(start_group group-b 8282 conductor_group_b); PIDS="$PIDS $PID_B"
wait_health 8281 "$LOGDIR/conductor-group-a.log" group-a || { echo "FAIL group-a"; grep -E 'Caused by|ERROR' "$LOGDIR/conductor-group-a.log" | tail -10; exit 1; }
wait_health 8282 "$LOGDIR/conductor-group-b.log" group-b || { echo "FAIL group-b"; grep -E 'Caused by|ERROR' "$LOGDIR/conductor-group-b.log" | tail -10; exit 1; }

MARIA_DSN='coordinator:coordinator@unix(/tmp/comp-sock/mysqld.sock)/coordinator?parseTime=true'
cat > "$WORK/coordinator.json" <<EOF
{"listen":"127.0.0.1:18280","storeType":"mariadb","mariadbDSN":"$MARIA_DSN",
 "fanoutTimeoutMs":3000,"apiKeys":["$API_KEY"],"adminAPIKeys":["$ADMIN_KEY"],
 "groups":[{"name":"group-a","baseURL":"http://127.0.0.1:8281"},
           {"name":"group-b","baseURL":"http://127.0.0.1:8282"}]}
EOF
env -u http_proxy -u https_proxy -u HTTP_PROXY -u HTTPS_PROXY \
  "$WORK/coordinator" -config "$WORK/coordinator.json" >"$LOGDIR/coordinator.log" 2>&1 &
PIDS="$PIDS $!"
for i in $(seq 1 30); do
  curl -sf -m 3 http://127.0.0.1:18280/health >/dev/null 2>&1 && break
  sleep 1
done
curl -s http://127.0.0.1:18280/health; echo

for f in worker-alpha-1 worker-alpha-2 worker-beta-1 worker-gamma-1 \
         worker-delta-1 worker-epsilon-1 notify-restarted; do
  : > "$LOGDIR/$f.log"
done
rm -f "$WORK/results.json"

export COMP_WORK="$WORK" COMP_LOGDIR="$LOGDIR" COMP_WORKER_BIN="$WORK/worker" \
       COMP_NOTIFY_BIN="$WORK/notify" COMP_NOTIFY_CONFIG="$WORK/notify.json" \
       COMP_NOTIFY_PID="$PID_N"
python3 ./test_comp.py 2>&1 | tee "$LOGDIR/comp.log"
rc=${PIPESTATUS[0]}
echo "COMP_EXIT=$rc"
[ "$rc" = 0 ] && grep -q "COMP_PASS=yes" "$LOGDIR/comp.log" || { echo "COMP_PASS=no"; exit 1; }
echo "COMP_PASS=yes"
