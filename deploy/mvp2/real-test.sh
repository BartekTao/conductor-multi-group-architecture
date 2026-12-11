#!/usr/bin/env bash
# MVP-2 real test (VM variant, same constraints as MVP-0): one MariaDB
# instance with two databases (conductor_group_a/b), one ES cluster with
# per-group indexes, two Conductor Java processes on the host (8081/8082),
# Go Coordinator on 18080. MariaDB via Unix socket, ES via IPv6 loopback;
# production design uses plain TCP everywhere.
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
: "${MARIADB_ROOT_PASSWORD:=mvp2-root-dev}"
export MARIADB_ROOT_PASSWORD
export CONTAINERS_CONF="${CONTAINERS_CONF:-$HOME/.config/containers/containers.conf}"
PODMAN="podman --root $HOME/.local/share/containers/storage --runroot /tmp/containers-run"
LOGDIR="$ROOT/.local/mvp2-logs"
WORK="$ROOT/.local/mvp2"
mkdir -p "$LOGDIR" "$WORK"
PIDS=""

cleanup() {
  for pid in $PIDS; do kill "$pid" >/dev/null 2>&1 || true; done
  pkill -f "$WORK/coordinator -config" >/dev/null 2>&1 || true
  $PODMAN rm -f -v mvp2-es mvp2-mariadb >/dev/null 2>&1 || true
}
trap cleanup EXIT
cleanup

[ -x "$JAVA" ] && [ -f "$CONDUCTOR_JAR" ] || {
  echo "FAIL: extracted conductor app missing under $APP"; exit 1; }

echo "== build coordinator"
(cd "$ROOT" && "$GO" build -o "$WORK/coordinator" ./cmd/coordinator) || exit 1

rm -rf /tmp/mvp2-sock; mkdir -p /tmp/mvp2-sock; chmod 777 /tmp/mvp2-sock
chmod 755 init; chmod 644 init/*.sql # container mysql user must read init SQL
$PODMAN run --replace --name mvp2-mariadb --network host \
  -v /tmp/mvp2-sock:/run/mysqld \
  -v "$PWD/init:/docker-entrypoint-initdb.d:ro" \
  -e MARIADB_ROOT_PASSWORD \
  docker.io/library/mariadb:10.11 \
  --port=13306 --innodb-buffer-pool-size=128M --max-connections=80 --max-allowed-packet=64M \
  >"$LOGDIR/mariadb.log" 2>&1 &

$PODMAN run --replace --name mvp2-es --network host \
  -e discovery.type=single-node -e http.port=19200 -e xpack.security.enabled=false \
  -e ES_JAVA_OPTS="-Xms512m -Xmx512m" \
  docker.elastic.co/elasticsearch/elasticsearch:7.17.11 \
  >"$LOGDIR/es.log" 2>&1 &

echo "waiting for MariaDB and ES..."
ES_OK=0; DB_OK=0
for i in $(seq 1 60); do
  curl -sf -m 3 http://127.0.0.1:19200/_cluster/health >/dev/null 2>&1 && ES_OK=1 || ES_OK=0
  [ -S /tmp/mvp2-sock/mysqld.sock ] && DB_OK=1 || DB_OK=0
  [ "$ES_OK" = 1 ] && [ "$DB_OK" = 1 ] && break
  sleep 5
done
echo "ES_OK=$ES_OK DB_OK=$DB_OK"
curl -s -m 5 http://127.0.0.1:19200/_cluster/health; echo
[ "$ES_OK" = 1 ] && [ "$DB_OK" = 1 ] || { echo "FAIL: dependencies not ready"; exit 1; }
sleep 5 # let init SQL finish

# NOTE: ES7 properties bind indexPrefix (default "conductor"); the
# indexName key in official sample configs is ignored by 3.22.0, which
# silently shares one index across groups. Verified via jar class strings.
start_group() { # name port database
  local name="$1" port="$2" db="$3"
  cat > "$WORK/config-$name.properties" <<EOF
server.port=$port
conductor.db.type=mysql
conductor.queue.type=mysql
spring.datasource.url=jdbc:mariadb://localhost/$db?localSocket=/tmp/mvp2-sock/mysqld.sock&sslMode=disable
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
  grep -E 'Successfully applied|Started .*Application' "$log" | head -3 || true
  [ -n "$health" ]
}

echo "starting group-a (8081) and group-b (8082)..."
PID_A=$(start_group group-a 8081 conductor_group_a); PIDS="$PIDS $PID_A"
PID_B=$(start_group group-b 8082 conductor_group_b); PIDS="$PIDS $PID_B"
wait_health 8081 "$LOGDIR/conductor-group-a.log" group-a || { echo "FAIL group-a"; grep -E 'Caused by' "$LOGDIR/conductor-group-a.log" | tail -5; exit 1; }
wait_health 8082 "$LOGDIR/conductor-group-b.log" group-b || { echo "FAIL group-b"; grep -E 'Caused by' "$LOGDIR/conductor-group-b.log" | tail -5; exit 1; }

echo "starting coordinator (18080)..."
rm -f "$WORK/coordinator-state.json"
sed "s|\.local/mvp2/coordinator-state.json|$WORK/coordinator-state.json|" \
  coordinator.json > "$WORK/coordinator.json"
env -u http_proxy -u https_proxy -u HTTP_PROXY -u HTTPS_PROXY \
  "$WORK/coordinator" -config "$WORK/coordinator.json" >"$LOGDIR/coordinator.log" 2>&1 &
PID_C=$!; PIDS="$PIDS $PID_C"
for i in $(seq 1 20); do
  curl -sf -m 3 http://127.0.0.1:18080/health >/dev/null 2>&1 && break
  sleep 1
done
curl -s http://127.0.0.1:18080/health; echo

echo "== phase1: merged search + metadata dedup + guards"
MVP2_WORK="$WORK" python3 ./test_mvp2.py phase1 2>&1 | tee "$LOGDIR/phase1.log"
PHASE1=${PIPESTATUS[0]}
echo "PHASE1_EXIT=$PHASE1"
[ "$PHASE1" = 0 ] || exit 1

echo "== phase2: restart coordinator with empty mapping, unknown-id lookup + drift"
kill "$PID_C" >/dev/null 2>&1 || true
sleep 2
rm -f "$WORK/coordinator-state.json"
env -u http_proxy -u https_proxy -u HTTP_PROXY -u HTTPS_PROXY \
  "$WORK/coordinator" -config "$WORK/coordinator.json" >"$LOGDIR/coordinator2.log" 2>&1 &
PID_C=$!; PIDS="$PIDS $PID_C"
for i in $(seq 1 20); do
  curl -sf -m 3 http://127.0.0.1:18080/health >/dev/null 2>&1 && break
  sleep 1
done
MVP2_WORK="$WORK" python3 ./test_mvp2.py phase2 2>&1 | tee "$LOGDIR/phase2.log"
PHASE2=${PIPESTATUS[0]}
echo "PHASE2_EXIT=$PHASE2"
[ "$PHASE2" = 0 ] || exit 1

echo "== phase3: stop group-b, partial results from group-a"
kill "$PID_B" >/dev/null 2>&1 || true
for i in $(seq 1 30); do
  curl -sf -m 2 http://127.0.0.1:8082/health >/dev/null 2>&1 || break
  sleep 2
done
sleep 3 # outlast coordinator health cache TTL
MVP2_WORK="$WORK" python3 ./test_mvp2.py phase3 2>&1 | tee "$LOGDIR/phase3.log"
PHASE3=${PIPESTATUS[0]}
echo "PHASE3_EXIT=$PHASE3"
[ "$PHASE3" = 0 ] && echo "MVP2_PASS=yes" || echo "MVP2_PASS=no"
[ "$PHASE3" = 0 ]
