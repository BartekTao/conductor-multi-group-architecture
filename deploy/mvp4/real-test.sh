#!/usr/bin/env bash
# MVP-4 core real test (VM variant, same constraints as MVP-0~3):
# MariaDB (socket) + ES (IPv6) + Redis containers via Podman
# --network host; Conductor groups a/b (later c) as host Java
# processes (8181/8182/8183, image-equivalent 3.22.0 jar);
# Coordinator x2 (18180/18183) sharing the MariaDB `coordinator`
# database; Notify x2 (ingest [::1]:18190/18192, gRPC TLS
# 18191/18193, own consumer group each); workers with TLS CA + token
# and multi-replica failover. Ports are offset from MVP-1~3 so suites
# can run side by side. Production design uses plain TCP + LB.
#
# Ingest note: Conductor's publisher URL points at notify-1 only;
# production puts an LB over ingest replicas (publisher cannot
# fail over by itself). Worker failover is exercised for real.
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
TOKEN="mvp4-notify-token-dev"
API_KEY="mvp4-api-key-dev"
ADMIN_KEY="mvp4-admin-key-dev"
: "${MARIADB_ROOT_PASSWORD:=mvp4-root-dev}"
export MARIADB_ROOT_PASSWORD
export CONTAINERS_CONF="${CONTAINERS_CONF:-$HOME/.config/containers/containers.conf}"
PODMAN="podman --root $HOME/.local/share/containers/storage --runroot /tmp/containers-run"
LOGDIR="$ROOT/.local/mvp4-logs"
WORK="$ROOT/.local/mvp4"
mkdir -p "$LOGDIR" "$WORK/tls"
PIDS=""

cleanup() {
  for pid in $PIDS; do kill "$pid" >/dev/null 2>&1 || true; done
  pkill -f "$WORK/coordinator -config" >/dev/null 2>&1 || true
  pkill -f "$WORK/notify -config" >/dev/null 2>&1 || true
  pkill -f "$WORK/worker -config" >/dev/null 2>&1 || true
  $PODMAN rm -f -v mvp4-es mvp4-mariadb mvp4-redis >/dev/null 2>&1 || true
}
trap cleanup EXIT
cleanup

[ -x "$JAVA" ] && [ -f "$CONDUCTOR_JAR" ] || {
  echo "FAIL: extracted conductor app missing under $APP"; exit 1; }

echo "== build coordinator + notify + worker"
(cd "$ROOT" && "$GO" build -o "$WORK/coordinator" ./cmd/coordinator && \
  "$GO" build -o "$WORK/notify" ./cmd/notify && \
  "$GO" build -o "$WORK/worker" ./cmd/worker) || exit 1

echo "== generate test CA + Notify server cert (self-signed, .local only)"
if [ ! -f "$WORK/tls/ca.pem" ]; then
  openssl req -x509 -newkey rsa:2048 -nodes -days 30 \
    -keyout "$WORK/tls/ca-key.pem" -out "$WORK/tls/ca.pem" \
    -subj "/CN=mvp4-test-ca" >/dev/null 2>&1 || exit 1
  openssl req -newkey rsa:2048 -nodes \
    -keyout "$WORK/tls/notify-key.pem" -out "$WORK/tls/notify.csr" \
    -subj "/CN=localhost" >/dev/null 2>&1 || exit 1
  printf 'subjectAltName=IP:127.0.0.1,DNS:localhost\n' > "$WORK/tls/san.cnf"
  openssl x509 -req -in "$WORK/tls/notify.csr" -days 30 \
    -CA "$WORK/tls/ca.pem" -CAkey "$WORK/tls/ca-key.pem" -CAcreateserial \
    -extfile "$WORK/tls/san.cnf" -out "$WORK/tls/notify.pem" >/dev/null 2>&1 || exit 1
fi
echo "tls certs ready"

rm -rf /tmp/mvp4-sock /tmp/mvp4-redis
mkdir -p /tmp/mvp4-sock /tmp/mvp4-redis; chmod 777 /tmp/mvp4-sock /tmp/mvp4-redis
chmod 755 init; chmod 644 init/*.sql
$PODMAN run --replace --name mvp4-mariadb --network host \
  -v /tmp/mvp4-sock:/run/mysqld \
  -v "$PWD/init:/docker-entrypoint-initdb.d:ro" \
  -e MARIADB_ROOT_PASSWORD \
  docker.io/library/mariadb:10.11 \
  --port=13307 --innodb-buffer-pool-size=128M --max-connections=100 --max-allowed-packet=64M \
  >"$LOGDIR/mariadb.log" 2>&1 &

$PODMAN run --replace --name mvp4-es --network host \
  -e discovery.type=single-node -e http.port=19201 -e xpack.security.enabled=false \
  -e ES_JAVA_OPTS="-Xms384m -Xmx384m" \
  docker.elastic.co/elasticsearch/elasticsearch:7.17.11 \
  >"$LOGDIR/es.log" 2>&1 &

$PODMAN run --replace --name mvp4-redis --network host \
  -v /tmp/mvp4-redis:/data \
  docker.io/library/redis:7.4-alpine \
  redis-server --port 16380 --appendonly yes --dir /data \
  >"$LOGDIR/redis.log" 2>&1 &

echo "waiting for MariaDB, ES, Redis..."
ES_OK=0; DB_OK=0; REDIS_OK=0
for i in $(seq 1 60); do
  curl -sf -m 3 http://127.0.0.1:19201/_cluster/health >/dev/null 2>&1 && ES_OK=1 || ES_OK=0
  [ -S /tmp/mvp4-sock/mysqld.sock ] && DB_OK=1 || DB_OK=0
  python3 -c "import socket;s=socket.create_connection(('127.0.0.1',16380),2);s.sendall(b'PING\r\n');assert b'PONG' in s.recv(64)" 2>/dev/null && REDIS_OK=1 || REDIS_OK=0
  [ "$ES_OK" = 1 ] && [ "$DB_OK" = 1 ] && [ "$REDIS_OK" = 1 ] && break
  sleep 5
done
echo "ES_OK=$ES_OK DB_OK=$DB_OK REDIS_OK=$REDIS_OK"
[ "$ES_OK" = 1 ] && [ "$DB_OK" = 1 ] && [ "$REDIS_OK" = 1 ] || { echo "FAIL: dependencies not ready"; exit 1; }
sleep 5 # init SQL

MARIA_DSN='coordinator:coordinator@unix(/tmp/mvp4-sock/mysqld.sock)/coordinator?parseTime=true'
export MVP4_LOGDIR="$LOGDIR" MVP4_WORK="$WORK" MVP4_COORD_BIN="$WORK/coordinator"
export MVP4_MARIA_DSN="$MARIA_DSN"

start_notify() { # replicaId ingestPort grpcPort
  cat > "$WORK/notify-$1.json" <<EOF
{"httpListen":"[::1]:$2","grpcListen":"127.0.0.1:$3",
 "redisAddr":"127.0.0.1:16380","stream":"notify:task-scheduled",
 "replicaId":"$1","token":"$TOKEN",
 "groups":["group-a","group-b","group-c"],"wakeK":3,"coalesceMs":150,"heartbeatSec":5,
 "tlsCertFile":"$WORK/tls/notify.pem","tlsKeyFile":"$WORK/tls/notify-key.pem"}
EOF
  env -u http_proxy -u https_proxy -u HTTP_PROXY -u HTTPS_PROXY \
    "$WORK/notify" -config "$WORK/notify-$1.json" >>"$LOGDIR/notify-$1.log" 2>&1 &
  echo $!
}

start_worker() { # id group conductorURL addrsJSON token caFile
  cat > "$WORK/worker-$1.json" <<EOF
{"workerId":"$1","groupId":"$2","conductorURL":"$3",
 "notifyAddrs":$4,"token":"$5","tlsCAFile":"$6",
 "taskTypes":["mvp4_echo_task"],"domain":"","fallbackPollSec":20}
EOF
  env -u http_proxy -u https_proxy -u HTTP_PROXY -u HTTPS_PROXY \
    "$WORK/worker" -config "$WORK/worker-$1.json" \
    >>"$LOGDIR/worker-$1.log" 2>&1 &
  echo $!
}

start_group() { # name port database
  local name="$1" port="$2" db="$3"
  cat > "$WORK/config-$name.properties" <<EOF
server.port=$port
conductor.db.type=mysql
conductor.queue.type=mysql
spring.datasource.url=jdbc:mariadb://localhost/$db?localSocket=/tmp/mvp4-sock/mysqld.sock&sslMode=disable
spring.datasource.username=$db
spring.datasource.password=$db
spring.datasource.driver-class-name=org.mariadb.jdbc.Driver
conductor.indexing.enabled=true
conductor.indexing.type=elasticsearch
conductor.elasticsearch.url=http://[::1]:19201
conductor.elasticsearch.indexPrefix=conductor_${name//-/_}
conductor.elasticsearch.version=7
conductor.elasticsearch.clusterHealthColor=yellow
conductor.metrics-prometheus.enabled=false
loadSample=false
conductor.task-status-listener.type=task_publisher
conductor.workflow-status-listener.type=workflow_publisher
conductor.status-notifier.notification.url=http://[::1]:18190/$TOKEN/$name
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

start_coordinator() { # id listen groupsJSON
  cat > "$WORK/coordinator-$1.json" <<EOF
{"listen":"$2","storeType":"mariadb","mariadbDSN":"$MARIA_DSN",
 "fanoutTimeoutMs":3000,"apiKeys":["$API_KEY"],"adminAPIKeys":["$ADMIN_KEY"],
 "groups":$3}
EOF
  env -u http_proxy -u https_proxy -u HTTP_PROXY -u HTTPS_PROXY \
    "$WORK/coordinator" -config "$WORK/coordinator-$1.json" \
    >>"$LOGDIR/coordinator-$1.log" 2>&1 &
  echo $!
}

wait_coord() { # port
  for i in $(seq 1 30); do
    curl -sf -m 3 "http://127.0.0.1:$1/health" >/dev/null 2>&1 && return 0
    sleep 1
  done
  echo "FAIL coordinator $1 not healthy"; return 1
}

run_phase() {
  echo "== $1"
  python3 ./test_mvp4.py "$1" 2>&1 | tee "$LOGDIR/$1.log"
  local rc=${PIPESTATUS[0]}
  echo "${1^^}_EXIT=$rc"
  [ "$rc" = 0 ] || { echo "MVP4_CORE_PASS=no"; exit 1; }
}

GROUPS2='[{"name":"group-a","baseURL":"http://127.0.0.1:8181"},{"name":"group-b","baseURL":"http://127.0.0.1:8182"}]'
GROUPS3='[{"name":"group-a","baseURL":"http://127.0.0.1:8181"},{"name":"group-b","baseURL":"http://127.0.0.1:8182"},{"name":"group-c","baseURL":"http://127.0.0.1:8183"}]'

for f in notify-notify-1 notify-notify-2 coordinator-1 coordinator-2 \
         worker-w-a1 worker-w-a2 worker-w-b1 worker-w-c1 worker-w-bad worker-w-plain; do
  : > "$LOGDIR/$f.log"
done
rm -f "$WORK/state.json" "$WORK/creator-stop" "$WORK/creator-result.json"

echo "starting notify x2 (TLS gRPC)..."
PID_N1=$(start_notify notify-1 18190 18191); PIDS="$PIDS $PID_N1"
PID_N2=$(start_notify notify-2 18192 18193); PIDS="$PIDS $PID_N2"
sleep 1

echo "starting group-a (8181) and group-b (8182)..."
PID_A=$(start_group group-a 8181 conductor_group_a); PIDS="$PIDS $PID_A"
PID_B=$(start_group group-b 8182 conductor_group_b); PIDS="$PIDS $PID_B"
wait_health 8181 "$LOGDIR/conductor-group-a.log" group-a || { echo "FAIL group-a"; grep -E 'Caused by|ERROR' "$LOGDIR/conductor-group-a.log" | tail -10; exit 1; }
wait_health 8182 "$LOGDIR/conductor-group-b.log" group-b || { echo "FAIL group-b"; grep -E 'Caused by|ERROR' "$LOGDIR/conductor-group-b.log" | tail -10; exit 1; }

echo "starting coordinator x2 (MariaDB store)..."
PID_C1=$(start_coordinator 1 127.0.0.1:18180 "$GROUPS2"); PIDS="$PIDS $PID_C1"
PID_C2=$(start_coordinator 2 127.0.0.1:18183 "$GROUPS2"); PIDS="$PIDS $PID_C2"
wait_coord 18180 || exit 1
wait_coord 18183 || exit 1
curl -s http://127.0.0.1:18180/health; echo

echo "starting workers (TLS+token, split across notify replicas)..."
PID_WA1=$(start_worker w-a1 group-a http://127.0.0.1:8181 '["127.0.0.1:18191","127.0.0.1:18193"]' "$TOKEN" "$WORK/tls/ca.pem"); PIDS="$PIDS $PID_WA1"
PID_WA2=$(start_worker w-a2 group-a http://127.0.0.1:8181 '["127.0.0.1:18193","127.0.0.1:18191"]' "$TOKEN" "$WORK/tls/ca.pem"); PIDS="$PIDS $PID_WA2"
PID_WB1=$(start_worker w-b1 group-b http://127.0.0.1:8182 '["127.0.0.1:18191","127.0.0.1:18193"]' "$TOKEN" "$WORK/tls/ca.pem"); PIDS="$PIDS $PID_WB1"

run_phase phase1

echo "== stopping coordinator replica 2"
kill "$PID_C2" >/dev/null 2>&1 || true; sleep 2
run_phase phase2
echo "== restarting coordinator replica 2"
PID_C2=$(start_coordinator 2 127.0.0.1:18183 "$GROUPS2"); PIDS="$PIDS $PID_C2"
wait_coord 18183 || exit 1

run_phase phase3a
echo "== stopping notify-2 (w-a2 must fail over to notify-1)"
kill "$PID_N2" >/dev/null 2>&1 || true; sleep 2
run_phase phase3b
echo "== restarting notify-2"
PID_N2=$(start_notify notify-2 18192 18193); PIDS="$PIDS $PID_N2"; sleep 1

run_phase phase4

echo "== expansion: starting group-c (8183) + worker, pre-drain via admin"
PID_C=$(start_group group-c 8183 conductor_group_c); PIDS="$PIDS $PID_C"
wait_health 8183 "$LOGDIR/conductor-group-c.log" group-c || { echo "FAIL group-c"; grep -E 'Caused by|ERROR' "$LOGDIR/conductor-group-c.log" | tail -10; exit 1; }
PID_WC1=$(start_worker w-c1 group-c http://127.0.0.1:8183 '["127.0.0.1:18191","127.0.0.1:18193"]' "$TOKEN" "$WORK/tls/ca.pem"); PIDS="$PIDS $PID_WC1"
# Pre-register draining before any Coordinator config knows group-c.
curl -sf -X PUT -H "X-API-Key: $ADMIN_KEY" -H 'Content-Type: application/json' \
  -d '{"state":"draining"}' http://127.0.0.1:18180/admin/groups/group-c/state; echo

echo "== background creator during coordinator rolling restart to 3 groups"
python3 ./test_mvp4.py creator >"$LOGDIR/creator.log" 2>&1 &
PID_CREATOR=$!
sleep 3
kill "$PID_C1" >/dev/null 2>&1 || true; sleep 1
PID_C1=$(start_coordinator 1 127.0.0.1:18180 "$GROUPS3"); PIDS="$PIDS $PID_C1"
wait_coord 18180 || exit 1
sleep 2
kill "$PID_C2" >/dev/null 2>&1 || true; sleep 1
PID_C2=$(start_coordinator 2 127.0.0.1:18183 "$GROUPS3"); PIDS="$PIDS $PID_C2"
wait_coord 18183 || exit 1
sleep 3
touch "$WORK/creator-stop"
wait "$PID_CREATOR" || true
cat "$LOGDIR/creator.log"
grep -q '"fail": 0' "$WORK/creator-result.json" || { echo "FAIL creator saw failures"; echo "MVP4_CORE_PASS=no"; exit 1; }
echo "EXPANSION creator zero failures during rolling restart"

run_phase phase5
run_phase phase7
run_phase phase8

echo "== worker TLS/token rejection: wrong token, and plaintext to TLS server"
PID_WBAD=$(start_worker w-bad group-a http://127.0.0.1:8181 '["127.0.0.1:18191"]' "wrong-token" "$WORK/tls/ca.pem")
PID_WPLAIN=$(start_worker w-plain group-a http://127.0.0.1:8181 '["127.0.0.1:18191"]' "$TOKEN" "")
sleep 5
kill "$PID_WBAD" "$PID_WPLAIN" >/dev/null 2>&1 || true
grep -E 'stream ended' "$LOGDIR/worker-w-bad.log" | head -2 || true
grep -q 'Unauthenticated' "$LOGDIR/worker-w-bad.log" || { echo "FAIL wrong-token worker not rejected"; echo "MVP4_CORE_PASS=no"; exit 1; }
if grep -q 'subscribed notify=' "$LOGDIR/worker-w-bad.log"; then echo "FAIL wrong-token worker subscribed"; exit 1; fi
grep -E 'stream ended' "$LOGDIR/worker-w-plain.log" | head -2 || true
if grep -q 'subscribed notify=' "$LOGDIR/worker-w-plain.log"; then echo "FAIL plaintext worker subscribed to TLS server"; exit 1; fi
echo "TLS_TOKEN wrong-token=Unauthenticated plaintext=rejected"

echo "== fault: stopping group-b"
kill "$PID_B" >/dev/null 2>&1 || true
for i in $(seq 1 30); do curl -sf -m 2 http://127.0.0.1:8182/health >/dev/null 2>&1 || break; sleep 2; done
sleep 3 # outlast health cache
run_phase phase6a

echo "== fault: stopping group-a and group-c (all down)"
kill "$PID_A" "$PID_C" >/dev/null 2>&1 || true
for p in 8181 8183; do
  for i in $(seq 1 30); do curl -sf -m 2 "http://127.0.0.1:$p/health" >/dev/null 2>&1 || break; sleep 2; done
done
sleep 3
run_phase phase6b

echo "== recovery: restarting all groups"
PID_A=$(start_group group-a 8181 conductor_group_a); PIDS="$PIDS $PID_A"
PID_B=$(start_group group-b 8182 conductor_group_b); PIDS="$PIDS $PID_B"
PID_C=$(start_group group-c 8183 conductor_group_c); PIDS="$PIDS $PID_C"
wait_health 8181 "$LOGDIR/conductor-group-a.log" group-a || exit 1
wait_health 8182 "$LOGDIR/conductor-group-b.log" group-b || exit 1
wait_health 8183 "$LOGDIR/conductor-group-c.log" group-c || exit 1
sleep 3 # health cache
run_phase phase6c

echo "MVP4_CORE_PASS=yes"
