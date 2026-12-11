#!/usr/bin/env bash
# A1 spike real test (VM variant, same constraints as MVP-0/1/2):
# two Conductor groups (8081/8082) sharing one MariaDB instance with
# separate databases, one ES cluster with per-group indexPrefix, and a
# stdlib Go HTTP receiver on 18090 recording task-status publisher
# events. Each group publishes to a distinct URL path (/group-a,
# /group-b) to test group identification. MariaDB via Unix socket,
# ES via IPv6 loopback; production design uses plain TCP everywhere.
set -uo pipefail
cd "$(dirname "$0")"
ROOT="$(cd ../.. && pwd)"
APP="$ROOT/.local/conductor-app"
JAVA="$APP/jvm/java-21-openjdk-amd64/bin/java"
GO="${GO:-$HOME/.local/go/bin/go}"
: "${MARIADB_ROOT_PASSWORD:=a1-root-dev}"
export MARIADB_ROOT_PASSWORD
export CONTAINERS_CONF="${CONTAINERS_CONF:-$HOME/.config/containers/containers.conf}"
PODMAN="podman --root $HOME/.local/share/containers/storage --runroot /tmp/containers-run"
LOGDIR="$ROOT/.local/a1-logs"
WORK="$ROOT/.local/a1"
mkdir -p "$LOGDIR" "$WORK"
PIDS=""

cleanup() {
  for pid in $PIDS; do kill "$pid" >/dev/null 2>&1 || true; done
  pkill -f "$WORK/receiver -addr" >/dev/null 2>&1 || true
  $PODMAN rm -f -v a1-es a1-mariadb >/dev/null 2>&1 || true
}
trap cleanup EXIT
cleanup

[ -x "$JAVA" ] && [ -f "$APP/conductor-server.jar" ] || {
  echo "FAIL: extracted conductor app missing under $APP"; exit 1; }

echo "== build receiver"
(cd "$ROOT" && "$GO" build -o "$WORK/receiver" ./deploy/a1-spike) || exit 1

rm -rf /tmp/a1-sock; mkdir -p /tmp/a1-sock; chmod 777 /tmp/a1-sock
chmod 755 init; chmod 644 init/*.sql
$PODMAN run --replace --name a1-mariadb --network host \
  -v /tmp/a1-sock:/run/mysqld \
  -v "$PWD/init:/docker-entrypoint-initdb.d:ro" \
  -e MARIADB_ROOT_PASSWORD \
  docker.io/library/mariadb:10.11 \
  --port=13306 --innodb-buffer-pool-size=128M --max-connections=80 --max-allowed-packet=64M \
  >"$LOGDIR/mariadb.log" 2>&1 &

$PODMAN run --replace --name a1-es --network host \
  -e discovery.type=single-node -e http.port=19200 -e xpack.security.enabled=false \
  -e ES_JAVA_OPTS="-Xms512m -Xmx512m" \
  docker.elastic.co/elasticsearch/elasticsearch:7.17.11 \
  >"$LOGDIR/es.log" 2>&1 &

echo "waiting for MariaDB and ES..."
ES_OK=0; DB_OK=0
for i in $(seq 1 60); do
  curl -sf -m 3 http://127.0.0.1:19200/_cluster/health >/dev/null 2>&1 && ES_OK=1 || ES_OK=0
  [ -S /tmp/a1-sock/mysqld.sock ] && DB_OK=1 || DB_OK=0
  [ "$ES_OK" = 1 ] && [ "$DB_OK" = 1 ] && break
  sleep 5
done
echo "ES_OK=$ES_OK DB_OK=$DB_OK"
[ "$ES_OK" = 1 ] && [ "$DB_OK" = 1 ] || { echo "FAIL: dependencies not ready"; exit 1; }
sleep 5

start_receiver() {
  env -u http_proxy -u https_proxy -u HTTP_PROXY -u HTTPS_PROXY \
    "$WORK/receiver" -addr "[::1]:18090" -out "$WORK/events.jsonl" \
    >>"$LOGDIR/receiver.log" 2>&1 &
  echo $!
}

start_group() { # name port database
  local name="$1" port="$2" db="$3"
  cat > "$WORK/config-$name.properties" <<EOF
server.port=$port
conductor.db.type=mysql
conductor.queue.type=mysql
spring.datasource.url=jdbc:mariadb://localhost/$db?localSocket=/tmp/a1-sock/mysqld.sock&sslMode=disable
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
# RestClientManager bean is only defined by the workflow_publisher
# configuration in 3.22.0; without this line startup fails with
# "required a bean of type RestClientManager that could not be found".
conductor.workflow-status-listener.type=workflow_publisher
conductor.status-notifier.notification.url=http://[::1]:18090/$name
conductor.status-notifier.notification.endpointTask=task_status
conductor.status-notifier.notification.endpointWorkflow=workflow_status
conductor.status-notifier.notification.subscribedTaskStatuses=SCHEDULED,IN_PROGRESS,COMPLETED,FAILED
conductor.status-notifier.notification.request-timeout-msread=3000
conductor.status-notifier.notification.request-time-out-ms-connect=1000
EOF
  env -u http_proxy -u https_proxy -u HTTP_PROXY -u HTTPS_PROXY \
    "$JAVA" -Xms256m -Xmx640m \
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

rm -f "$WORK/events.jsonl"
echo "starting receiver (18090)..."
PID_R=$(start_receiver); PIDS="$PIDS $PID_R"
sleep 1

echo "starting group-a (8081) and group-b (8082) with task_publisher..."
PID_A=$(start_group group-a 8081 conductor_group_a); PIDS="$PIDS $PID_A"
PID_B=$(start_group group-b 8082 conductor_group_b); PIDS="$PIDS $PID_B"
wait_health 8081 "$LOGDIR/conductor-group-a.log" group-a || { echo "FAIL group-a"; grep -E 'Caused by|ERROR' "$LOGDIR/conductor-group-a.log" | tail -10; exit 1; }
wait_health 8082 "$LOGDIR/conductor-group-b.log" group-b || { echo "FAIL group-b"; grep -E 'Caused by|ERROR' "$LOGDIR/conductor-group-b.log" | tail -10; exit 1; }
grep -iE 'task.?status|publisher|notif' "$LOGDIR/conductor-group-a.log" | head -10 || true

export A1_EVENTS="$WORK/events.jsonl" A1_WORK="$WORK"
echo "== phase1: SCHEDULED/IN_PROGRESS/COMPLETED/retry/domain/group-path"
python3 ./test_a1.py phase1 2>&1 | tee "$LOGDIR/phase1.log"
PHASE1=${PIPESTATUS[0]}
echo "PHASE1_EXIT=$PHASE1"
[ "$PHASE1" = 0 ] || exit 1

echo "== phase2: receiver down, conductor must be unaffected"
kill "$PID_R" >/dev/null 2>&1 || true
sleep 2
python3 ./test_a1.py phase2 2>&1 | tee "$LOGDIR/phase2.log"
PHASE2=${PIPESTATUS[0]}
echo "PHASE2_EXIT=$PHASE2"
[ "$PHASE2" = 0 ] || exit 1
grep -iE 'notif|publisher' "$LOGDIR/conductor-group-a.log" | tail -10 || true

echo "== phase3: receiver back, check redelivery"
PID_R=$(start_receiver); PIDS="$PIDS $PID_R"
sleep 1
python3 ./test_a1.py phase3 2>&1 | tee "$LOGDIR/phase3.log"
PHASE3=${PIPESTATUS[0]}
echo "PHASE3_EXIT=$PHASE3"
[ "$PHASE3" = 0 ] && echo "A1_SPIKE_PASS=yes" || echo "A1_SPIKE_PASS=no"
[ "$PHASE3" = 0 ]
