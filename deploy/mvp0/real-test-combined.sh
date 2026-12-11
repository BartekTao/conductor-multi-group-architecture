#!/usr/bin/env bash
# MVP-0 real test, VM variant 2: MariaDB in Podman; Elasticsearch and
# Conductor Java process in ONE container so Conductor->ES traffic stays on
# container loopback (VM network policy intercepts other_tcp connections
# from Java processes, container or host). MariaDB via shared Unix socket.
# Production design still uses plain TCP between separate services.
set -uo pipefail
cd "$(dirname "$0")"
ROOT="$(cd ../.. && pwd)"
APP="$ROOT/.local/conductor-app"
: "${MARIADB_ROOT_PASSWORD:=mvp0-root-dev}"
: "${MARIADB_PASSWORD:=conductor_group_a}"
export MARIADB_ROOT_PASSWORD MARIADB_PASSWORD
export CONTAINERS_CONF="${CONTAINERS_CONF:-$HOME/.config/containers/containers.conf}"
PODMAN="podman --root $HOME/.local/share/containers/storage --runroot /tmp/containers-run"
LOGDIR="${LOGDIR:-$ROOT/.local/mvp0-logs}"
mkdir -p "$LOGDIR"

cleanup() { $PODMAN rm -f mvp0-combined mvp0-mariadb mvp0-es mvp0-extract >/dev/null 2>&1 || true; }
trap cleanup EXIT
cleanup

[ -f "$APP/conductor-server.jar" ] || { echo "FAIL: extracted jar missing"; exit 1; }

rm -rf /tmp/mvp0-sock; mkdir -p /tmp/mvp0-sock; chmod 777 /tmp/mvp0-sock
$PODMAN run --replace --name mvp0-mariadb --network host \
  -v /tmp/mvp0-sock:/run/mysqld \
  -v "$PWD/init:/docker-entrypoint-initdb.d:ro" \
  -e MARIADB_ROOT_PASSWORD -e MARIADB_DATABASE=conductor_group_a \
  -e MARIADB_USER=conductor_group_a -e MARIADB_PASSWORD \
  docker.io/library/mariadb:10.11 \
  --port=13306 --innodb-buffer-pool-size=128M --max-connections=50 --max-allowed-packet=64M \
  >"$LOGDIR/mariadb.log" 2>&1 &

$PODMAN run --replace --name mvp0-combined --network host \
  -e discovery.type=single-node -e http.port=19200 -e xpack.security.enabled=false \
  -e ES_JAVA_OPTS="-Xms512m -Xmx512m" -e MARIADB_PASSWORD \
  -v /tmp/mvp0-sock:/run/mysqld \
  -v "$APP/conductor-server.jar:/app/conductor-server.jar:ro" \
  -v "$APP/jvm/java-21-openjdk-amd64:/opt/jvm21:ro" \
  -v "$APP/etc-java:/etc/java-21-openjdk:ro" \
  -v "$PWD/config-mariadb-socket.properties:/app/config.properties:ro" \
  -v "$PWD/ext/mariadb-java-client-3.4.1.jar:/app/ext/mariadb.jar:ro" \
  -v "$PWD/ext/jna-5.17.0.jar:/app/ext/jna.jar:ro" \
  -v "$PWD/ext/jna-platform-5.17.0.jar:/app/ext/jna-platform.jar:ro" \
  --entrypoint sh docker.elastic.co/elasticsearch/elasticsearch:8.13.4 -c '
    /usr/local/bin/docker-entrypoint.sh elasticsearch &
    ES_PID=$!
    for i in $(seq 1 60); do
      curl -sf -m 3 http://127.0.0.1:19200/_cluster/health >/dev/null 2>&1 && break
      sleep 3
    done
    echo "ES ready, starting Conductor"
    exec /usr/share/elasticsearch/jdk/bin/java -Xms256m -Xmx768m \
      -DCONDUCTOR_CONFIG_FILE=/app/config.properties \
      -cp /app/conductor-server.jar:/app/ext/mariadb.jar:/app/ext/jna.jar:/app/ext/jna-platform.jar \
      org.springframework.boot.loader.launch.JarLauncher
  ' >"$LOGDIR/combined.log" 2>&1 &
COMB_PID=$!

echo "waiting for MariaDB socket..."
for i in $(seq 1 40); do [ -S /tmp/mvp0-sock/mysqld.sock ] && break; sleep 3; done
[ -S /tmp/mvp0-sock/mysqld.sock ] && echo "DB_OK=1" || { echo "FAIL: MariaDB socket missing"; exit 1; }

echo "waiting for ES + Conductor health..."
HEALTH=""
for i in $(seq 1 90); do
  curl -sf -m 3 http://127.0.0.1:19200/_cluster/health >/dev/null 2>&1 && ES_OK=1 || ES_OK=0
  if HEALTH=$(curl -sf -m 3 http://127.0.0.1:8080/health 2>/dev/null); then break; fi
  kill -0 "$COMB_PID" 2>/dev/null || { echo "FAIL: combined exited"; break; }
  grep -q "APPLICATION FAILED TO START\|Application run failed" "$LOGDIR/combined.log" 2>/dev/null && { echo "FAIL: conductor startup failed"; break; }
  sleep 5
done
echo "ES_OK=${ES_OK:-0} health: $HEALTH"
curl -s -m 5 http://127.0.0.1:19200/_cluster/health; echo
grep -E 'Flyway|Successfully applied|Started .*Application|Tomcat started|ES ready' "$LOGDIR/combined.log" | head -10 || true
if [ -z "$HEALTH" ]; then
  echo "FAIL: conductor health timeout"
  grep -E 'Caused by' "$LOGDIR/combined.log" | tail -5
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

echo "== combined log tail"
tail -15 "$LOGDIR/combined.log"
[ "$SMOKE_EXIT" = 0 ] && { [ "${SKIP_SEARCH:-0}" = 1 ] || [ "$SEARCH_OK" = 1 ]; }
