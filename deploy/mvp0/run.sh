#!/usr/bin/env bash
# MVP-0 real test: Conductor + MariaDB (queue+DB) + Elasticsearch 7.
# VM constraints: podman --network host, storage under home, keyring=false
# (see ~/.config/containers/containers.conf). Ports: 13306 (MariaDB; VM policy intercepts 3306) / 9200 / 8080.
set -euo pipefail
cd "$(dirname "$0")"
# Local dev credentials only; override via environment. Never commit real secrets
# (this repo is public).
: "${MARIADB_ROOT_PASSWORD:=mvp0-root-dev}"
: "${MARIADB_PASSWORD:=conductor_group_a}"
export MARIADB_ROOT_PASSWORD MARIADB_PASSWORD
export CONTAINERS_CONF="${CONTAINERS_CONF:-$HOME/.config/containers/containers.conf}"
PODMAN="podman --root $HOME/.local/share/containers/storage --runroot /tmp/containers-run"
CONDUCTOR_IMAGE="${CONDUCTOR_IMAGE:-docker.io/conductoross/conductor:3.22.0}"
# NOTE: conductoross/conductor:3.21.22 is not published (manifest unknown,
# checked 2026-12-10); 3.22.0 is the closest published tag. Config verified
# against conductor-oss/conductor tag v3.21.22 source.

$PODMAN rm -f mvp0-conductor mvp0-es mvp0-mariadb 2>/dev/null || true

$PODMAN run -d --replace --name mvp0-mariadb --network host \
  -e MARIADB_ROOT_PASSWORD \
  -e MARIADB_DATABASE=conductor_group_a \
  -e MARIADB_USER=conductor_group_a \
  -e MARIADB_PASSWORD \
  docker.io/library/mariadb:10.11 \
  --port=13306 --innodb-buffer-pool-size=128M --max-connections=50 --max-allowed-packet=64M

$PODMAN run -d --replace --name mvp0-es --network host \
  -e discovery.type=single-node -e http.port=19200 \
  -e xpack.security.enabled=false \
  -e ES_JAVA_OPTS="-Xms512m -Xmx512m" \
  docker.elastic.co/elasticsearch/elasticsearch:7.17.11

echo "waiting for MariaDB and ES..."
for i in $(seq 1 60); do
  curl -sf http://127.0.0.1:19200/_cluster/health >/dev/null 2>&1 && ES_OK=1 || ES_OK=0
  (echo > /dev/tcp/127.0.0.1/13306) >/dev/null 2>&1 && DB_OK=1 || DB_OK=0
  [ "$ES_OK" = 1 ] && [ "$DB_OK" = 1 ] && break
  sleep 5
done
curl -s http://127.0.0.1:19200/_cluster/health; echo

$PODMAN run -d --replace --name mvp0-conductor --network host \
  -e CONFIG_PROP=config-mariadb.properties \
  -e MARIADB_PASSWORD \
  -e JAVA_OPTS="-Xms256m -Xmx768m" \
  -v "$PWD/config-mariadb.properties:/app/config/config-mariadb.properties:ro" \
  "$CONDUCTOR_IMAGE"

echo "waiting for Conductor health..."
for i in $(seq 1 60); do
  curl -sf http://127.0.0.1:8080/health && break || sleep 5
done
echo
$PODMAN ps
