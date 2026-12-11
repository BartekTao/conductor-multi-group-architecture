#!/usr/bin/env bash
# Conductor 3.21.22 timebox spike smoke (VM variant).
#
# The 3.21.22 boot jar comes from Maven Central
# (org.conductoross:conductor-server:3.21.22, -boot classifier) --
# no source build needed. Download + sha256 verify into .local
# (never committed), then run ONE group (8381) with MariaDB socket
# + ES IPv6 using the same config keys as the 3.22.0 runs, and
# smoke_32122.py checks: health, register, create, SCHEDULED
# task_publisher event, poll/complete, ES indexPrefix, search hit.
set -uo pipefail
cd "$(dirname "$0")"
ROOT="$(cd ../.. && pwd)"
APP="$ROOT/.local/conductor-app"
JAVA="$APP/jvm/java-21-openjdk-amd64/bin/java"
WORK="$ROOT/.local/mvp4-probe"
LOGDIR="$ROOT/.local/mvp4-probe-logs"
JAR="$WORK/conductor-server-3.21.22-boot.jar"
JAR_URL="https://repo1.maven.org/maven2/org/conductoross/conductor-server/3.21.22/conductor-server-3.21.22-boot.jar"
TOKEN="smoke-token-dev"
: "${MARIADB_ROOT_PASSWORD:=smoke-root-dev}"
export MARIADB_ROOT_PASSWORD
export CONTAINERS_CONF="${CONTAINERS_CONF:-$HOME/.config/containers/containers.conf}"
PODMAN="podman --root $HOME/.local/share/containers/storage --runroot /tmp/containers-run"
mkdir -p "$WORK" "$LOGDIR"
PIDS=""

cleanup() {
  for pid in $PIDS; do kill "$pid" >/dev/null 2>&1 || true; done
  $PODMAN rm -f -v smoke-es smoke-mariadb >/dev/null 2>&1 || true
}
trap cleanup EXIT
cleanup

if [ ! -f "$JAR" ]; then
  echo "downloading 3.21.22 boot jar from Maven Central..."
  curl -sL -m 600 -o "$JAR" "$JAR_URL" || { echo "FAIL download"; exit 1; }
fi
EXPECTED=$(curl -s -m 30 "$JAR_URL.sha256")
ACTUAL=$(sha256sum "$JAR" | awk '{print $1}')
echo "jar sha256 expected=$EXPECTED actual=$ACTUAL size=$(stat -c%s "$JAR")"
[ "$EXPECTED" = "$ACTUAL" ] || { echo "FAIL sha256 mismatch"; exit 1; }

rm -rf /tmp/smoke-sock
mkdir -p /tmp/smoke-sock; chmod 777 /tmp/smoke-sock
# init SQL for the smoke database/account (local dev only)
mkdir -p "$WORK/smoke-init"
cat > "$WORK/smoke-init/01.sql" <<'SQL'
CREATE DATABASE IF NOT EXISTS conductor_smoke;
CREATE USER IF NOT EXISTS 'conductor_smoke'@'localhost' IDENTIFIED BY 'conductor_smoke';
GRANT ALL PRIVILEGES ON conductor_smoke.* TO 'conductor_smoke'@'localhost';
FLUSH PRIVILEGES;
SQL
chmod 755 "$WORK/smoke-init"; chmod 644 "$WORK/smoke-init/01.sql"

$PODMAN run --replace --name smoke-mariadb --network host \
  -v /tmp/smoke-sock:/run/mysqld \
  -v "$WORK/smoke-init:/docker-entrypoint-initdb.d:ro" \
  -e MARIADB_ROOT_PASSWORD \
  docker.io/library/mariadb:10.11 \
  --port=13309 --innodb-buffer-pool-size=128M --max-connections=100 --max-allowed-packet=64M \
  >"$LOGDIR/smoke-mariadb.log" 2>&1 &
$PODMAN run --replace --name smoke-es --network host \
  -e discovery.type=single-node -e http.port=19203 -e xpack.security.enabled=false \
  -e ES_JAVA_OPTS="-Xms384m -Xmx384m" \
  docker.elastic.co/elasticsearch/elasticsearch:7.17.11 \
  >"$LOGDIR/smoke-es.log" 2>&1 &

echo "waiting for MariaDB + ES..."
ES_OK=0; DB_OK=0
for i in $(seq 1 60); do
  curl -sf -m 3 http://127.0.0.1:19203/_cluster/health >/dev/null 2>&1 && ES_OK=1 || ES_OK=0
  [ -S /tmp/smoke-sock/mysqld.sock ] && DB_OK=1 || DB_OK=0
  [ "$ES_OK" = 1 ] && [ "$DB_OK" = 1 ] && break
  sleep 5
done
echo "ES_OK=$ES_OK DB_OK=$DB_OK"
[ "$ES_OK" = 1 ] && [ "$DB_OK" = 1 ] || { echo "FAIL dependencies"; exit 1; }
sleep 5

cat > "$WORK/config-smoke32122.properties" <<EOF
server.port=8381
conductor.db.type=mysql
conductor.queue.type=mysql
spring.datasource.url=jdbc:mariadb://localhost/conductor_smoke?localSocket=/tmp/smoke-sock/mysqld.sock&sslMode=disable
spring.datasource.username=conductor_smoke
spring.datasource.password=conductor_smoke
spring.datasource.driver-class-name=org.mariadb.jdbc.Driver
conductor.indexing.enabled=true
conductor.indexing.type=elasticsearch
conductor.elasticsearch.url=http://[::1]:19203
conductor.elasticsearch.indexPrefix=conductor_smoke32122
conductor.elasticsearch.version=7
conductor.elasticsearch.clusterHealthColor=yellow
conductor.metrics-prometheus.enabled=false
loadSample=false
conductor.task-status-listener.type=task_publisher
conductor.workflow-status-listener.type=workflow_publisher
conductor.status-notifier.notification.url=http://[::1]:18299/$TOKEN/group-smoke
conductor.status-notifier.notification.endpointTask=task_status
conductor.status-notifier.notification.endpointWorkflow=workflow_status
conductor.status-notifier.notification.subscribedTaskStatuses=SCHEDULED
conductor.status-notifier.notification.request-timeout-msread=3000
conductor.status-notifier.notification.request-time-out-ms-connect=1000
EOF

# Boot jar launched the same way as the extracted 3.22.0 app
# (JarLauncher + external MariaDB driver jars on the classpath).
# The receiver is hosted by smoke_32122.py, so start Conductor
# first and let the client bind the receiver before creating.
env -u http_proxy -u https_proxy -u HTTP_PROXY -u HTTPS_PROXY \
  "$JAVA" -Xms128m -Xmx512m \
  -DCONDUCTOR_CONFIG_FILE="$WORK/config-smoke32122.properties" \
  -cp "$JAR:$ROOT/deploy/mvp0/ext/mariadb-java-client-3.4.1.jar:$ROOT/deploy/mvp0/ext/jna-5.17.0.jar:$ROOT/deploy/mvp0/ext/jna-platform-5.17.0.jar" \
  org.springframework.boot.loader.launch.JarLauncher \
  >"$LOGDIR/conductor-smoke32122.log" 2>&1 &
PIDS="$PIDS $!"

health=""
for i in $(seq 1 72); do
  if health=$(curl -sf -m 3 "http://127.0.0.1:8381/health" 2>/dev/null); then break; fi
  grep -q "APPLICATION FAILED TO START\|Application run failed" "$LOGDIR/conductor-smoke32122.log" 2>/dev/null && break
  sleep 5
done
echo "3.21.22 health: $health"
[ -n "$health" ] || { echo "FAIL 3.21.22 startup"; grep -E 'Caused by|ERROR' "$LOGDIR/conductor-smoke32122.log" | tail -15; exit 1; }
grep -iE "conductor.*version|Started .* in" "$LOGDIR/conductor-smoke32122.log" | head -5 || true

python3 ./smoke_32122.py 2>&1 | tee "$LOGDIR/smoke32122.log"
rc=${PIPESTATUS[0]}
echo "SMOKE32122_EXIT=$rc"
exit "$rc"
