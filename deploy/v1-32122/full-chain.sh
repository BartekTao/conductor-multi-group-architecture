#!/usr/bin/env bash
# Conductor 3.21.22 full-chain comparison (VM variant).
#
# Re-runs the MVP-0..MVP-4 real tests against the official
# org.conductoross:conductor-server:3.21.22 boot jar from Maven
# Central instead of the extracted 3.22.0 image jar, by exporting
# CONDUCTOR_JAR (each deploy/mvp*/real-test*.sh honours it).
# The jar is downloaded to .local and sha256-verified; it is never
# committed (.local/ and *.jar are gitignored).
#
# Usage: bash deploy/v1-32122/full-chain.sh [stage ...]
#   stages: mvp0 mvp1 mvp2 mvp3 mvp4   (default: all, in order)
# Each stage is the unmodified MVP real test; a stage failure is
# recorded and the remaining stages still run, so one run yields a
# complete pass/fail table. Exit code is non-zero if any stage fails.
set -uo pipefail
cd "$(dirname "$0")"
ROOT="$(cd ../.. && pwd)"
WORK="$ROOT/.local/v1-32122"
LOGDIR="$ROOT/.local/v1-32122-logs"
JAR="$WORK/conductor-server-3.21.22-boot.jar"
JAR_URL="https://repo1.maven.org/maven2/org/conductoross/conductor-server/3.21.22/conductor-server-3.21.22-boot.jar"
mkdir -p "$WORK" "$LOGDIR"

# Reuse the jar already fetched by the MVP-4 smoke when present.
if [ ! -f "$JAR" ] && [ -f "$ROOT/.local/mvp4-probe/conductor-server-3.21.22-boot.jar" ]; then
  cp "$ROOT/.local/mvp4-probe/conductor-server-3.21.22-boot.jar" "$JAR"
fi
if [ ! -f "$JAR" ]; then
  echo "downloading 3.21.22 boot jar from Maven Central..."
  curl -sL -m 600 -o "$JAR" "$JAR_URL" || { echo "FAIL download"; exit 1; }
fi
EXPECTED=$(curl -s -m 30 "$JAR_URL.sha256")
ACTUAL=$(sha256sum "$JAR" | awk '{print $1}')
echo "jar=$JAR size=$(stat -c%s "$JAR")"
echo "sha256 expected=$EXPECTED"
echo "sha256 actual  =$ACTUAL"
[ "$EXPECTED" = "$ACTUAL" ] || { echo "FAIL sha256 mismatch"; exit 1; }
export CONDUCTOR_JAR="$JAR"

declare -A CMD=(
  [mvp0]="bash $ROOT/deploy/mvp0/real-test-host.sh"
  [mvp1]="bash $ROOT/deploy/mvp1/real-test.sh"
  [mvp2]="bash $ROOT/deploy/mvp2/real-test.sh"
  [mvp3]="bash $ROOT/deploy/mvp3/real-test.sh"
  [mvp4]="bash $ROOT/deploy/mvp4/real-test.sh"
)
STAGES=("$@")
[ ${#STAGES[@]} -gt 0 ] || STAGES=(mvp0 mvp1 mvp2 mvp3 mvp4)

RESULTS=""
OVERALL=0
export CONTAINERS_CONF="${CONTAINERS_CONF:-$HOME/.config/containers/containers.conf}"
PODMAN="podman --root $HOME/.local/share/containers/storage --runroot /tmp/containers-run"
# Stage scripts share host ports (MariaDB 13306, ES 19200, groups
# 8080-8083); a previous stage's containers can linger and make the
# next stage's MariaDB/ES fail to bind. Force-remove leftovers and
# wait for the ports before each stage.
preclean() {
  $PODMAN ps -a --format '{{.Names}}' 2>/dev/null | grep -E '^mvp[0-9]-' \
    | xargs -r $PODMAN rm -f -v >/dev/null 2>&1 || true
  for i in $(seq 1 30); do
    ss -tln 2>/dev/null | grep -qE ':(13306|19200|8080|8081|8082|8083|18080) ' || return 0
    sleep 2
  done
  echo "WARN: ports still busy before stage"; ss -tln | grep -E ':(13306|19200|8080|8081|8082|8083|18080) ' || true
}

for stage in "${STAGES[@]}"; do
  preclean
  echo "================================================================"
  echo "== STAGE $stage (Conductor 3.21.22) start $(date -Is)"
  start=$(date +%s)
  ${CMD[$stage]} >"$LOGDIR/$stage.log" 2>&1
  rc=$?
  dur=$(( $(date +%s) - start ))
  echo "== STAGE $stage exit=$rc duration=${dur}s log=$LOGDIR/$stage.log"
  grep -E "PASS=|_EXIT=|health:|CONDUCTOR_JAR=" "$LOGDIR/$stage.log" | tail -8 || true
  if [ "$rc" = 0 ]; then RESULTS="$RESULTS $stage=PASS(${dur}s)"; else
    RESULTS="$RESULTS $stage=FAIL(rc=$rc,${dur}s)"; OVERALL=1
    echo "-- tail of $stage log --"; tail -25 "$LOGDIR/$stage.log"
  fi
  sleep 5 # let containers/processes from the stage fully exit
done
echo "================================================================"
echo "FULLCHAIN_32122_RESULTS:$RESULTS"
[ "$OVERALL" = 0 ] && echo "FULLCHAIN_32122_PASS=yes" || echo "FULLCHAIN_32122_PASS=no"
exit "$OVERALL"
