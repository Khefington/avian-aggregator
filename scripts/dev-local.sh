#!/usr/bin/env bash
# Fast dev loop without Docker: a real 3-broker KRaft cluster plus all services as local JVMs.
# Needs Java 21 and Maven (Kafka's jars come from Maven Central, no tarball download).
#
#   scripts/dev-local.sh up       # brokers on :19091-19093, view on :8081/:8082, aggregators :8281-8283
#   scripts/dev-local.sh test [scenario] [loadtest args]   # default: all acceptance scenarios
#   scripts/dev-local.sh restart-aggregator N              # kill -9 and restart one, like Swarm
#   scripts/dev-local.sh status
#   scripts/dev-local.sh down     # stop everything (data kept in .dev/)
#   scripts/dev-local.sh wipe     # stop and remove .dev/
#
#   AGGREGATORS=2 VIEWS=1 taskset -c 0 scripts/dev-local.sh up   # lab profile pinned to one CPU
set -euo pipefail
SELF="$(cd "$(dirname "$0")" && pwd)/$(basename "$0")"
cd "$(dirname "$SELF")/.."
ROOT="$PWD"
DEV="$ROOT/.dev"
KAFKA_VERSION="${KAFKA_VERSION:-4.3.2}"
BOOTSTRAP="localhost:19091,localhost:19092,localhost:19093"

kafka_jars() {
  [[ -d "$DEV/kafka/lib" ]] && return
  mkdir -p "$DEV/kafka"
  cat > "$DEV/kafka/pom.xml" <<EOF
<project xmlns="http://maven.apache.org/POM/4.0.0"><modelVersion>4.0.0</modelVersion>
  <groupId>dev</groupId><artifactId>kafka-run</artifactId><version>1</version>
  <dependencies>
    <dependency><groupId>org.apache.kafka</groupId><artifactId>kafka_2.13</artifactId><version>$KAFKA_VERSION</version></dependency>
    <dependency><groupId>org.apache.kafka</groupId><artifactId>kafka-tools</artifactId><version>$KAFKA_VERSION</version></dependency>
    <dependency><groupId>org.slf4j</groupId><artifactId>slf4j-api</artifactId><version>2.0.16</version></dependency>
    <dependency><groupId>org.apache.logging.log4j</groupId><artifactId>log4j-slf4j2-impl</artifactId><version>2.24.3</version></dependency>
  </dependencies></project>
EOF
  (cd "$DEV/kafka" && mvn -B -q dependency:copy-dependencies -DoutputDirectory=lib)
  printf 'Configuration:\n  Appenders:\n    Console: {name: OUT, PatternLayout: {Pattern: "[%%d] %%p %%m (%%c)%%n"}}\n  Loggers:\n    Root: {level: WARN, AppenderRef: [{ref: OUT}]}\n' > "$DEV/kafka/log4j2.yaml"
}

start() { # name, then env assignments and command
  local name=$1; shift
  nohup env "$@" > "$DEV/logs/$name.log" 2>&1 &
  echo $! > "$DEV/pids/$name.pid"
}

kafka_up() {
  kafka_jars
  mkdir -p "$DEV/logs" "$DEV/pids"
  local cp="$DEV/kafka/lib/*" log="-Dlog4j2.configurationFile=$DEV/kafka/log4j2.yaml"
  local cid; cid=$(cat "$DEV/kafka/cluster.id" 2>/dev/null || java -cp "$cp" kafka.tools.StorageTool random-uuid | tail -1)
  echo "$cid" > "$DEV/kafka/cluster.id"
  for i in 1 2 3; do
    cat > "$DEV/kafka/broker$i.properties" <<EOF
process.roles=broker,controller
node.id=$i
controller.quorum.voters=1@localhost:29091,2@localhost:29092,3@localhost:29093
listeners=PLAINTEXT://localhost:1909$i,CONTROLLER://localhost:2909$i
advertised.listeners=PLAINTEXT://localhost:1909$i
controller.listener.names=CONTROLLER
listener.security.protocol.map=PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT
log.dirs=$DEV/kafka/data$i
default.replication.factor=3
min.insync.replicas=2
offsets.topic.replication.factor=3
transaction.state.log.replication.factor=3
transaction.state.log.min.isr=2
auto.create.topics.enable=false
group.initial.rebalance.delay.ms=0
EOF
    [[ -d "$DEV/kafka/data$i" ]] || java -cp "$cp" "$log" kafka.tools.StorageTool format -t "$cid" -c "$DEV/kafka/broker$i.properties" >/dev/null
    start "broker$i" java -Xmx512m -cp "$cp" "$log" kafka.Kafka "$DEV/kafka/broker$i.properties"
  done
  echo "Kafka $KAFKA_VERSION: $BOOTSTRAP"
}

start_aggregator() {
  start "aggregator$1" KAFKA_BOOTSTRAP="$BOOTSTRAP" INBOX_ROOT="$DEV/inbox" HTTP_PORT="828$1" \
    STREAMS_STATE_DIR="$DEV/streams$1" java -Xmx384m -jar aggregator/target/avian-aggregator.jar server config/aggregator.yml
}

apps_up() {
  [[ -f view-api/target/avian-view-api.jar ]] || { echo "Build first: (cd ui && npm ci && npm run build) && cp -R ui/dist/. view-api/src/main/resources/ui/ && mvn -q package"; exit 1; }
  mkdir -p "$DEV/inbox/sightings" "$DEV/inbox/checklists" "$DEV/logs" "$DEV/pids" "$DEV/history"
  local common=(KAFKA_BOOTSTRAP="$BOOTSTRAP" INBOX_ROOT="$DEV/inbox")
  start ingest "${common[@]}" HTTP_PORT=8180 INSTANCE_ID=1 java -Xmx384m -jar ingest/target/avian-ingest.jar server config/ingest.yml
  for i in $(seq 1 "${AGGREGATORS:-3}"); do start_aggregator "$i"; done
  for i in $(seq 1 "${VIEWS:-2}"); do
    start "view$i" "${common[@]}" HTTP_PORT="808$i" INSTANCE_ID="$i" \
      INGEST_URL=http://localhost:8180 HISTORY_DIR="$DEV/history" java -Xmx384m -jar view-api/target/avian-view-api.jar server config/view.yml
  done
  echo "UI: http://localhost:8081  (second replica: http://localhost:8082)"
}

down() {
  local pids=() f p i alive
  for f in "$DEV"/pids/*.pid; do [[ -f "$f" ]] && pids+=("$(cat "$f")"); done
  for p in "${pids[@]}"; do kill "$p" 2>/dev/null || true; done
  # Wait for a real exit: on a loaded single CPU a broker can take >3 s to stop, and one still
  # running while 'wipe' deletes .dev/ recreates its log dir without meta.properties.
  for i in $(seq 1 60); do
    alive=0
    for p in "${pids[@]}"; do kill -0 "$p" 2>/dev/null && alive=1; done
    (( alive )) || break
    sleep 0.5
  done
  for p in "${pids[@]}"; do kill -9 "$p" 2>/dev/null || true; done
  rm -f "$DEV"/pids/*.pid
}

case "${1:-}" in
  up) kafka_up; sleep 10; apps_up ;;
  down) down ;;
  wipe) down; sleep 3; rm -rf "$DEV" ;;
  status)
    for i in $(seq 1 "${AGGREGATORS:-3}"); do printf 'aggregator%s ' "$i"; curl -s "localhost:828$i/api/status" || echo down; echo; done
    curl -s localhost:8081/api/stats; echo ;;
  restart-aggregator)
    # What Swarm's restart policy does after a crash: start the replica again on its state dir.
    n="${2:?usage: restart-aggregator N}"
    kill -9 "$(cat "$DEV/pids/aggregator$n.pid" 2>/dev/null)" 2>/dev/null || true
    start_aggregator "$n" ;;
  test)
    shift
    python3 tools/loadtest.py "${1:-all}" --url http://localhost:8081 --url http://localhost:8082 \
      --inbox "$DEV/inbox" --generator "java -jar $ROOT/loadgen/target/avian-loadgen.jar" \
      --kill-cmd "kill -9 \$(cat $DEV/pids/aggregator2.pid)" \
      --restart-cmd "$SELF restart-aggregator 2" \
      --aggregator-status http://localhost:8281 --aggregator-status http://localhost:8282 \
      "${@:2}" ;;
  *) sed -n '2,14p' "$SELF"; exit 64 ;;
esac
