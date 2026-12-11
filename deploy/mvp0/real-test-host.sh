#!/usr/bin/env bash
# MVP-0 real test, VM variant: MariaDB + ES in Podman (host network),
# Conductor Java process on the host (extracted from the conductor image
# into ../../.local/conductor-app). Reason: the VM network policy blocks
# container-to-loopback TCP (other_tcp), so Conductor-in-container cannot
# reach ES; host processes can. MariaDB is reached via Unix socket for the
# same reason. Production design still uses plain TCP everywhere.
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
: "${MARIADB_ROOT_PASSWORD:=mvp0-root-dev}"
: "${MARIADB_PASSWORD:=conductor_group_a}"
export MARIADB_ROOT_PASSWORD MARIADB_PASSWORD
export CONTAINERS_CONF="${CONTAINERS_CONF:-$HOME/.config/containers/containers.conf}"
PODMAN="podman --root $HOME/.local/share/containers/storage --runroot /tmp/containers-run"
LOGDIR="${LOGDIR:-$ROOT/.local/mvp0-logs}"
mkdir -p "$LOGDIR"
COND_PID=""

cleanup() {
  [ -n "$COND_PID" ] && kill "$COND_PID" >/dev/null 2>&1 || true
  $PODMAN rm -f mvp0-es mvp0-mariadb mvp0-extract >/dev/null 2>&1 || true
}
trap cleanup EXIT
cleanup

[ -x "$JAVA" ] && [ -f "$CONDUCTOR_JAR" ] || {
  echo "FAIL: extracted conductor app missing under $APP"; exit 1; }

rm -rf /tmp/mvp0-sock; mkdir -p /tmp/mvp0-sock; chmod 777 /tmp/mvp0-sock
$PODMAN run --replace --name mvp0-mariadb --network host \
  -v /tmp/mvp0-sock:/run/mysqld \
  -v "$PWD/init:/docker-entrypoint-initdb.d:ro" \
  -e MARIADB_ROOT_PASSWORD -e MARIADB_DATABASE=conductor_group_a \
  -e MARIADB_USER=conductor_group_a -e MARIADB_PASSWORD \
  docker.io/library/mariadb:10.11 \
  --port=13306 --innodb-buffer-pool-size=128M --max-connections=50 --max-allowed-packet=64M \
  >"$LOGDIR/mariadb.log" 2>&1 &

$PODMAN run --replace --name mvp0-es --network host \
  -e discovery.type=single-node -e http.port=19200 -e xpack.security.enabled=false \
  -e ES_JAVA_OPTS="-Xms512m -Xmx512m" \
  docker.elastic.co/elasticsearch/elasticsearch:7.17.11 \
  >"$LOGDIR/es.log" 2>&1 &

echo "waiting for MariaDB and ES..."
ES_OK=0; DB_OK=0
for i in $(seq 1 60); do
  curl -sf -m 3 http://127.0.0.1:19200/_cluster/health >/dev/null 2>&1 && ES_OK=1 || ES_OK=0
  [ -S /tmp/mvp0-sock/mysqld.sock ] && DB_OK=1 || DB_OK=0
  [ "$ES_OK" = 1 ] && [ "$DB_OK" = 1 ] && break
  sleep 5
done
echo "ES_OK=$ES_OK DB_OK=$DB_OK"
curl -s -m 5 http://127.0.0.1:19200/_cluster/health; echo
[ "$ES_OK" = 1 ] && [ "$DB_OK" = 1 ] || { echo "FAIL: dependencies not ready"; exit 1; }

# Host variant config: same as socket config, socket path on host.
sed 's|/run/mysqld/mysqld.sock|/tmp/mvp0-sock/mysqld.sock|' \
  "${CONFIG_SRC:-config-mariadb-socket.properties}" > "$APP/config-host.properties"

echo "starting Conductor on host..."
env -u http_proxy -u https_proxy -u HTTP_PROXY -u HTTPS_PROXY \
  "$JAVA" -Xms256m -Xmx768m \
  -DCONDUCTOR_CONFIG_FILE="$APP/config-host.properties" \
  -cp "$CONDUCTOR_JAR:$PWD/ext/mariadb-java-client-3.4.1.jar:$PWD/ext/jna-5.17.0.jar:$PWD/ext/jna-platform-5.17.0.jar" \
  org.springframework.boot.loader.launch.JarLauncher \
  >"$LOGDIR/conductor.log" 2>&1 &
COND_PID=$!

echo "waiting for Conductor health..."
HEALTH=""
for i in $(seq 1 72); do
  if HEALTH=$(curl -sf -m 3 http://127.0.0.1:8080/health 2>/dev/null); then break; fi
  kill -0 "$COND_PID" 2>/dev/null || { echo "FAIL: conductor exited"; break; }
  grep -q "APPLICATION FAILED TO START\|Application run failed" "$LOGDIR/conductor.log" 2>/dev/null && { echo "FAIL: conductor startup failed"; break; }
  sleep 5
done
echo "health: $HEALTH"
grep -E 'Flyway|Successfully applied|Started .*Application|Tomcat started' "$LOGDIR/conductor.log" | head -10 || true
if [ -z "$HEALTH" ]; then
  echo "FAIL: conductor health timeout"
  grep -E 'Caused by' "$LOGDIR/conductor.log" | tail -5
  exit 1
fi

bash ./smoke-test.sh 2>&1 | tee "$LOGDIR/smoke.log"
SMOKE_EXIT=${PIPESTATUS[0]}
echo "SMOKE_EXIT=$SMOKE_EXIT"
grep -q '"status": "COMPLETED"' "$LOGDIR/smoke.log" && echo "WORKFLOW_COMPLETED=yes" || echo "WORKFLOW_COMPLETED=no"

echo "== search retry (indexing delay)"
SEARCH_OK=0
for i in $(seq 1 12); do
  OUT=$(curl -sf -m 5 "http://127.0.0.1:8080/api/workflow/search?query=workflowType%20%3D%20%27mvp0_echo_workflow%27" || echo '{}')
  echo "$OUT" | head -c 500; echo
  echo "$OUT" | grep -q '"totalHits":[1-9]' && { SEARCH_OK=1; break; }
  sleep 5
done
echo "SEARCH_OK=$SEARCH_OK"

echo "== MariaDB tables (queue evidence)"
$PODMAN run --rm --network host -v /tmp/mvp0-sock:/run/mysqld -e MARIADB_PASSWORD docker.io/library/mariadb:10.11 \
  mariadb -S /run/mysqld/mysqld.sock -uconductor_group_a -p"$MARIADB_PASSWORD" conductor_group_a \
  -e "SHOW TABLES; SELECT COUNT(*) AS queue_messages FROM queue_message;" 2>&1 | head -60

echo "== conductor log tail"
tail -15 "$LOGDIR/conductor.log"
[ "$SMOKE_EXIT" = 0 ] && { [ "${SKIP_SEARCH:-0}" = 1 ] || [ "$SEARCH_OK" = 1 ]; }
