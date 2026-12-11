#!/usr/bin/env bash
# MVP-0 real test in ONE process tree: MariaDB + ES + Conductor foreground
# (background shell jobs, not daemonized) so VM network-protocol approvals
# cover the service connections. Then smoke test + evidence checks.
set -uo pipefail
cd "$(dirname "$0")"
: "${MARIADB_ROOT_PASSWORD:=mvp0-root-dev}"
: "${MARIADB_PASSWORD:=conductor_group_a}"
export MARIADB_ROOT_PASSWORD MARIADB_PASSWORD
export CONTAINERS_CONF="${CONTAINERS_CONF:-$HOME/.config/containers/containers.conf}"
PODMAN="podman --root $HOME/.local/share/containers/storage --runroot /tmp/containers-run"
CONDUCTOR_IMAGE="${CONDUCTOR_IMAGE:-docker.io/conductoross/conductor:3.22.0}"
LOGDIR="${LOGDIR:-/tmp/mvp0-logs}"
mkdir -p "$LOGDIR"

cleanup() {
  $PODMAN rm -f mvp0-conductor mvp0-es mvp0-mariadb >/dev/null 2>&1 || true
}
trap cleanup EXIT
cleanup

rm -rf /tmp/mvp0-sock; mkdir -p /tmp/mvp0-sock; chmod 777 /tmp/mvp0-sock
$PODMAN run --replace --name mvp0-mariadb --network host \
  -v /tmp/mvp0-sock:/run/mysqld \
  -v "$PWD/init:/docker-entrypoint-initdb.d:ro" \
  -e MARIADB_ROOT_PASSWORD -e MARIADB_DATABASE=conductor_group_a \
  -e MARIADB_USER=conductor_group_a -e MARIADB_PASSWORD \
  docker.io/library/mariadb:10.11 \
  --port=13306 --innodb-buffer-pool-size=128M --max-connections=50 --max-allowed-packet=64M \
  >"$LOGDIR/mariadb.log" 2>&1 &
DB_PID=$!

$PODMAN run --replace --name mvp0-es --network host \
  -e discovery.type=single-node -e http.port=19200 -e xpack.security.enabled=false \
  -e ES_JAVA_OPTS="-Xms512m -Xmx512m" \
  docker.elastic.co/elasticsearch/elasticsearch:7.17.11 \
  >"$LOGDIR/es.log" 2>&1 &
ES_PID=$!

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
[ "$ES_OK" = 1 ] && [ "$DB_OK" = 1 ] || { echo "FAIL: dependencies not ready"; tail -n 5 "$LOGDIR/mariadb.log"; tail -n 5 "$LOGDIR/es.log"; exit 1; }

echo "pre-warming ES approval from container network..."
$PODMAN run --rm --network host docker.io/library/alpine:3.20 wget -qO- http://127.0.0.1:19200/_cluster/health || true
echo
$PODMAN run --replace --name mvp0-conductor --network host \
  -e MARIADB_PASSWORD \
  -v /tmp/mvp0-sock:/run/mysqld \
  -v "$PWD/config-mariadb-socket.properties:/app/config/config-mariadb-socket.properties:ro" \
  -v "$PWD/ext/mariadb-java-client-3.4.1.jar:/app/ext/mariadb.jar:ro" \
  -v "$PWD/ext/jna-5.17.0.jar:/app/ext/jna.jar:ro" \
  -v "$PWD/ext/jna-platform-5.17.0.jar:/app/ext/jna-platform.jar:ro" \
  --entrypoint sh "$CONDUCTOR_IMAGE" -c \
  'nginx; cd /app/libs && exec java -Xms256m -Xmx768m -DCONDUCTOR_CONFIG_FILE=/app/config/config-mariadb-socket.properties -cp /app/libs/conductor-server.jar:/app/ext/mariadb.jar:/app/ext/jna.jar:/app/ext/jna-platform.jar org.springframework.boot.loader.launch.JarLauncher' \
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
grep -E 'Flyway|Migrating|Successfully applied|Started .*Application|Tomcat started' "$LOGDIR/conductor.log" | head -10 || true
if [ -z "$HEALTH" ]; then
  echo "FAIL: conductor health timeout"
  grep -E 'Caused by|ERROR|Unable to obtain' "$LOGDIR/conductor.log" | head -10
  exit 1
fi

bash ./smoke-test.sh 2>&1 | tee "$LOGDIR/smoke.log"
SMOKE_EXIT=${PIPESTATUS[0]}
echo "SMOKE_EXIT=$SMOKE_EXIT"

echo "== search retry (indexing delay)"
for i in $(seq 1 12); do
  OUT=$(curl -sf -m 5 "http://127.0.0.1:8080/api/workflow/search?query=workflowType%20%3D%20%27mvp0_echo_workflow%27" || echo '{}')
  echo "$OUT" | head -c 500; echo
  echo "$OUT" | grep -q '"totalHits":[1-9]' && break
  sleep 5
done

echo "== MariaDB tables (queue evidence)"
$PODMAN run --rm --network host -v /tmp/mvp0-sock:/run/mysqld -e MARIADB_PASSWORD docker.io/library/mariadb:10.11 \
  mariadb -S /run/mysqld/mysqld.sock -uconductor_group_a -p"$MARIADB_PASSWORD" conductor_group_a \
  -e "SHOW TABLES;" 2>&1 | head -50

echo "== conductor log tail"
tail -15 "$LOGDIR/conductor.log"
exit "$SMOKE_EXIT"
