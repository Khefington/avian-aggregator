#!/bin/sh
# Picks the service to run. Config files use ${ENV_VAR:-default}, so all tuning is via environment.
set -eu

service="${1:-view}"
[ "$#" -gt 0 ] && shift

# JAVA_OPTS holds several flags and must word-split.
# shellcheck disable=SC2086
case "$service" in
  ingest|aggregator)
    exec java $JAVA_OPTS -jar "/app/avian-$service.jar" server "/app/config/$service.yml" ;;
  view)
    exec java $JAVA_OPTS -jar /app/avian-view-api.jar server /app/config/view.yml ;;
  loadgen)
    exec java -Xmx512m -jar /app/avian-loadgen.jar "$@" ;;
  *)
    echo "usage: entrypoint.sh {ingest|aggregator|view|loadgen [args]}" >&2
    exit 64 ;;
esac
