#!/usr/bin/env bash
# MVP-4 probe + capacity real test (VM variant, same constraints as
# MVP-0~4): MariaDB (socket) + ES (IPv6) + Redis containers via
# Podman --network host; Conductor groups a/b/c as host Java
# processes (8281/8282/8283, 3.22.0 jar); Notify x1 (ingest
# [::1]:18290, gRPC 18291 plaintext local); Coordinator x3 configs
# (2-group 18280, 3-group 18281, slow-group 18282 with group-b via
# delaying proxy) sharing the MariaDB `coordinator` database;
# workers per group (fallback 60s so completion implies wakeup).
#
# Publisher events go to the recording receiver hosted by
# probe_events.py ([::1]:18292), which forwards to Notify ingest.
# Covers spec section 7 (delay / rate limit / response timeout
# requeue / slow group / publisher queue) and section 6 capacity
# six items. Results JSON: .local/mvp4-probe/results.json.
# VM numbers are trends only, not production capacity.
set -uo pipefail
cd "$(dirname "$0")"
ROOT="$(cd ../.. && pwd)"
APP="$ROOT/.local/conductor-app"
JAVA="$APP/jvm/java-21-openjdk-amd64/bin/java"
GO="${GO:-$HOME/.local/go/bin/go}"
TOKEN="probe-token-dev"
API_KEY="probe-api-key-dev"
ADMIN_KEY="probe-admin-key-dev"
: "${MARIADB_ROOT_PASSWORD:=probe-root-dev}"
export MARIADB_ROOT_PASSWORD
export CONTAINERS_CONF="${CONTAINERS_CONF:-$HOME/.config/containers/containers.conf}"
PODMAN="podman --root $HOME/.local/share/containers/storage --runroot /tmp/containers-run"
LOGDIR="$ROOT/.local/mvp4-probe-logs"
WORK="$ROOT/.local/mvp4-probe"
mkdir -p "$LOGDIR" "$WORK"
PIDS=""

cleanup() {
  for pid in $PIDS; do kill "$pid" >/dev/null 2>&1 || true; done
  pkill -f "$WORK/coordinator -config" >/dev/null 2>&1 || true
  pkill -f "$WORK/notify -config" >/dev/null 2>&1 || true
  pkill -f "$WORK/worker -config" >/dev/null 2>&1 || true
  $PODMAN rm -f -v probe-es probe-mariadb probe-redis >/dev/null 2>&1 || true
}
trap cleanup EXIT
cleanup

[ -x "$JAVA" ] && [ -f "$APP/conductor-server.jar" ] || {
  echo "FAIL: extracted conductor app missing under $APP"; exit 1; }

echo "== build coordinator + notify + worker"
(cd "$ROOT" && "$GO" build -o "$WORK/coordinator" ./cmd/coordinator && \
  "$GO" build -o "$WORK/notify" ./cmd/notify && \
  "$GO" build -o "$WORK/worker" ./cmd/worker) || exit 1

rm -rf /tmp/probe-sock /tmp/probe-redis
mkdir -p /tmp/probe-sock /tmp/probe-redis; chmod 777 /tmp/probe-sock /tmp/probe-redis
chmod 755 init; chmod 644 init/*.sql
$PODMAN run --replace --name probe-mariadb --network host \
  -v /tmp/probe-sock:/run/mysqld \
  -v "$PWD/init:/docker-entrypoint-initdb.d:ro" \
  -e MARIADB_ROOT_PASSWORD \
  docker.io/library/mariadb:10.11 \
  --port=13308 --innodb-buffer-pool-size=128M --max-connections=100 --max-allowed-packet=64M \
  >"$LOGDIR/mariadb.log" 2>&1 &

$PODMAN run --replace --name probe-es --network host \
  -e discovery.type=single-node -e http.port=19202 -e xpack.security.enabled=false \
  -e ES_JAVA_OPTS="-Xms384m -Xmx384m" \
  docker.elastic.co/elasticsearch/elasticsearch:7.17.11 \
  >"$LOGDIR/es.log" 2>&1 &

$PODMAN run --replace --name probe-redis --network host \
  -v /tmp/probe-redis:/data \
  docker.io/library/redis:7.4-alpine \
  redis-server --port 16381 --appendonly yes --dir /data \
  >"$LOGDIR/redis.log" 2>&1 &

echo "waiting for MariaDB, ES, Redis..."
ES_OK=0; DB_OK=0; REDIS_OK=0
for i in $(seq 1 60); do
  curl -sf -m 3 http://127.0.0.1:19202/_cluster/health >/dev/null 2>&1 && ES_OK=1 || ES_OK=0
  [ -S /tmp/probe-sock/mysqld.sock ] && DB_OK=1 || DB_OK=0
  python3 -c "import socket;s=socket.create_connection(('127.0.0.1',16381),2);s.sendall(b'PING\r\n');assert b'PONG' in s.recv(64)" 2>/dev/null && REDIS_OK=1 || REDIS_OK=0
  [ "$ES_OK" = 1 ] && [ "$DB_OK" = 1 ] && [ "$REDIS_OK" = 1 ] && break
  sleep 5
done
echo "ES_OK=$ES_OK DB_OK=$DB_OK REDIS_OK=$REDIS_OK"
[ "$ES_OK" = 1 ] && [ "$DB_OK" = 1 ] && [ "$REDIS_OK" = 1 ] || { echo "FAIL: dependencies not ready"; exit 1; }
sleep 5 # init SQL

MARIA_DSN='coordinator:coordinator@unix(/tmp/probe-sock/mysqld.sock)/coordinator?parseTime=true'
export PROBE_WORK="$WORK" PROBE_TOKEN="$TOKEN" PROBE_API_KEY="$API_KEY"

cat > "$WORK/notify.json" <<EOF
{"httpListen":"[::1]:18290","grpcListen":"127.0.0.1:18291",
 "redisAddr":"127.0.0.1:16381","stream":"notify:task-scheduled",
 "replicaId":"probe-notify-1","token":"$TOKEN",
 "groups":["group-a","group-b","group-c"],"wakeK":3,"coalesceMs":150,"heartbeatSec":5}
EOF
env -u http_proxy -u https_proxy -u HTTP_PROXY -u HTTPS_PROXY \
  "$WORK/notify" -config "$WORK/notify.json" >"$LOGDIR/notify.log" 2>&1 &
PID_NOTIFY=$!; PIDS="$PIDS $PID_NOTIFY"
sleep 1

start_group() { # name port database
  local name="$1" port="$2" db="$3"
  cat > "$WORK/config-$name.properties" <<EOF
server.port=$port
conductor.db.type=mysql
conductor.queue.type=mysql
spring.datasource.url=jdbc:mariadb://localhost/$db?localSocket=/tmp/probe-sock/mysqld.sock&sslMode=disable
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
conductor.status-notifier.notification.url=http://[::1]:18292/$TOKEN/$name
conductor.status-notifier.notification.endpointTask=task_status
conductor.status-notifier.notification.endpointWorkflow=workflow_status
conductor.status-notifier.notification.subscribedTaskStatuses=SCHEDULED
conductor.status-notifier.notification.request-timeout-msread=3000
conductor.status-notifier.notification.request-time-out-ms-connect=1000
EOF
  env -u http_proxy -u https_proxy -u HTTP_PROXY -u HTTPS_PROXY \
    "$JAVA" -Xms128m -Xmx448m \
    -DCONDUCTOR_CONFIG_FILE="$WORK/config-$name.properties" \
    -cp "$APP/conductor-server.jar:$ROOT/deploy/mvp0/ext/mariadb-java-client-3.4.1.jar:$ROOT/deploy/mvp0/ext/jna-5.17.0.jar:$ROOT/deploy/mvp0/ext/jna-platform-5.17.0.jar" \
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

echo "starting group-a/b/c (8281/8282/8283)..."
PID_A=$(start_group group-a 8281 conductor_group_a); PIDS="$PIDS $PID_A"
PID_B=$(start_group group-b 8282 conductor_group_b); PIDS="$PIDS $PID_B"
PID_C=$(start_group group-c 8283 conductor_group_c); PIDS="$PIDS $PID_C"
wait_health 8281 "$LOGDIR/conductor-group-a.log" group-a || { echo "FAIL group-a"; grep -E 'Caused by|ERROR' "$LOGDIR/conductor-group-a.log" | tail -10; exit 1; }
wait_health 8282 "$LOGDIR/conductor-group-b.log" group-b || { echo "FAIL group-b"; grep -E 'Caused by|ERROR' "$LOGDIR/conductor-group-b.log" | tail -10; exit 1; }
wait_health 8283 "$LOGDIR/conductor-group-c.log" group-c || { echo "FAIL group-c"; grep -E 'Caused by|ERROR' "$LOGDIR/conductor-group-c.log" | tail -10; exit 1; }

start_coordinator() { # id listen groupsJSON
  cat > "$WORK/coordinator-$1.json" <<EOF
{"listen":"$2","storeType":"mariadb","mariadbDSN":"$MARIA_DSN",
 "fanoutTimeoutMs":3000,"apiKeys":["$API_KEY"],"adminAPIKeys":["$ADMIN_KEY"],
 "groups":$3}
EOF
  env -u http_proxy -u https_proxy -u HTTP_PROXY -u HTTPS_PROXY \
    "$WORK/coordinator" -config "$WORK/coordinator-$1.json" \
    >"$LOGDIR/coordinator-$1.log" 2>&1 &
  echo $!
}

G2='[{"name":"group-a","baseURL":"http://127.0.0.1:8281"},{"name":"group-b","baseURL":"http://127.0.0.1:8282"}]'
G3='[{"name":"group-a","baseURL":"http://127.0.0.1:8281"},{"name":"group-b","baseURL":"http://127.0.0.1:8282"},{"name":"group-c","baseURL":"http://127.0.0.1:8283"}]'
GSLOW='[{"name":"group-a","baseURL":"http://127.0.0.1:8281"},{"name":"group-b","baseURL":"http://127.0.0.1:18295"},{"name":"group-c","baseURL":"http://127.0.0.1:8283"}]'
PID_COORD2=$(start_coordinator 2grp 127.0.0.1:18280 "$G2"); PIDS="$PIDS $PID_COORD2"
PID_COORD3=$(start_coordinator 3grp 127.0.0.1:18281 "$G3"); PIDS="$PIDS $PID_COORD3"
PID_COORDS=$(start_coordinator slow 127.0.0.1:18282 "$GSLOW"); PIDS="$PIDS $PID_COORDS"
for p in 18280 18281 18282; do
  for i in $(seq 1 30); do curl -sf -m 3 "http://127.0.0.1:$p/health" >/dev/null 2>&1 && break; sleep 1; done
done
curl -s http://127.0.0.1:18281/health; echo

start_worker() { # id group port
  cat > "$WORK/worker-$1.json" <<EOF
{"workerId":"$1","groupId":"$2","conductorURL":"http://127.0.0.1:$3",
 "notifyAddrs":["127.0.0.1:18291"],"token":"$TOKEN",
 "taskTypes":["probe_echo_task"],"domain":"","fallbackPollSec":60}
EOF
  env -u http_proxy -u https_proxy -u HTTP_PROXY -u HTTPS_PROXY \
    "$WORK/worker" -config "$WORK/worker-$1.json" \
    >"$LOGDIR/worker-$1.log" 2>&1 &
  echo $!
}
PID_WA=$(start_worker w-a group-a 8281); PIDS="$PIDS $PID_WA"
PID_WB=$(start_worker w-b group-b 8282); PIDS="$PIDS $PID_WB"
PID_WC=$(start_worker w-c group-c 8283); PIDS="$PIDS $PID_WC"
# 2 extra workers per group so wake-batch completion is not bound
# by a single worker's serial poll/update loop.
for n in 2 3; do
  PIDS="$PIDS $(start_worker w-a$n group-a 8281)"
  PIDS="$PIDS $(start_worker w-b$n group-b 8282)"
  PIDS="$PIDS $(start_worker w-c$n group-c 8283)"
done

cat > "$WORK/pids.json" <<EOF
{"coordinator-3grp": $PID_COORD3, "coordinator-2grp": $PID_COORD2,
 "notify": $PID_NOTIFY, "worker-a": $PID_WA}
EOF

echo "== running probe_events.py (events + capacity)"
python3 -u ./probe_events.py 2>&1 | tee "$LOGDIR/probe.log"
rc=${PIPESTATUS[0]}
echo "PROBE_EXIT=$rc"
[ "$rc" = 0 ] && echo "MVP4_PROBE_PASS=yes" || echo "MVP4_PROBE_PASS=no"
exit "$rc"
