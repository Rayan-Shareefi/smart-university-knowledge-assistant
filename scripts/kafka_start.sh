#!/usr/bin/env bash
# =============================================================================
# Start the single-node KRaft Kafka broker and create the SUKA topics.
# Idempotent: safe to re-run, formats storage only on first launch.
#
#   bash scripts/kafka_start.sh
# =============================================================================
set -uo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck disable=SC1091
source "$HERE/env.sh"

log() { echo "[kafka] $*"; }

[ -x "$KAFKA_HOME/bin/kafka-server-start.sh" ] || { log "ERROR: Kafka not found at $KAFKA_HOME - run scripts/setup_toolchain.sh"; exit 1; }
[ -x "$JAVA_HOME/bin/java" ] || { log "ERROR: JDK not found at $JAVA_HOME - run scripts/setup_toolchain.sh"; exit 1; }

RUN_DIR="$HOME/.suka"
CONF="$RUN_DIR/server.properties"
PIDFILE="$RUN_DIR/kafka.pid"
LOGFILE="$RUN_DIR/kafka.out"
mkdir -p "$RUN_DIR" "$SUKA_KAFKA_DATA"

# ------------------------------------------------------------------ already running?
if [ -f "$PIDFILE" ] && kill -0 "$(cat "$PIDFILE")" 2>/dev/null; then
  log "broker already running (pid $(cat "$PIDFILE"))"
else
  # ---------------------------------------------------------------- render config
  sed "s|__LOG_DIRS__|$SUKA_KAFKA_DATA|g" "$SUKA_REPO_ROOT/config/kafka/server.properties" > "$CONF"

  # ---------------------------------------------------------------- format storage once
  if [ ! -f "$SUKA_KAFKA_DATA/meta.properties" ]; then
    CLUSTER_ID="$("$KAFKA_HOME/bin/kafka-storage.sh" random-uuid)"
    log "formatting KRaft storage (cluster id $CLUSTER_ID)"
    "$KAFKA_HOME/bin/kafka-storage.sh" format -t "$CLUSTER_ID" -c "$CONF" --standalone >/dev/null \
      || { log "ERROR: storage format failed"; exit 1; }
  else
    log "reusing existing KRaft storage at $SUKA_KAFKA_DATA"
  fi

  # ---------------------------------------------------------------- launch
  log "starting broker ..."
  nohup "$KAFKA_HOME/bin/kafka-server-start.sh" "$CONF" > "$LOGFILE" 2>&1 &
  echo $! > "$PIDFILE"
  log "broker pid $(cat "$PIDFILE"), log: $LOGFILE"
fi

# ------------------------------------------------------------------ wait for readiness
log "waiting for broker to accept API requests ..."
READY=0
for i in $(seq 1 60); do
  if "$KAFKA_HOME/bin/kafka-broker-api-versions.sh" \
       --bootstrap-server "$SUKA_KAFKA_BOOTSTRAP_SERVERS" >/dev/null 2>&1; then
    READY=1
    log "broker ready after ${i}s"
    break
  fi
  sleep 1
done

if [ "$READY" -ne 1 ]; then
  log "ERROR: broker did not become ready in 60s. Last 30 log lines:"
  tail -30 "$LOGFILE"
  exit 1
fi

# ------------------------------------------------------------------ topics
create_topic() {
  local name="$1" parts="$2"
  if "$KAFKA_HOME/bin/kafka-topics.sh" --bootstrap-server "$SUKA_KAFKA_BOOTSTRAP_SERVERS" \
       --describe --topic "$name" >/dev/null 2>&1; then
    log "topic exists: $name"
  else
    "$KAFKA_HOME/bin/kafka-topics.sh" --bootstrap-server "$SUKA_KAFKA_BOOTSTRAP_SERVERS" \
      --create --topic "$name" --partitions "$parts" --replication-factor 1 >/dev/null \
      && log "topic created: $name ($parts partitions)"
  fi
}

create_topic "${SUKA_KAFKA_TOPIC_RAW:-suka.documents.raw}" 3
create_topic "${SUKA_KAFKA_TOPIC_DLQ:-suka.documents.dlq}" 1

log "topics now on the cluster:"
"$KAFKA_HOME/bin/kafka-topics.sh" --bootstrap-server "$SUKA_KAFKA_BOOTSTRAP_SERVERS" --list | sed 's/^/  /'
log "ready at $SUKA_KAFKA_BOOTSTRAP_SERVERS"
