#!/usr/bin/env bash
# =============================================================================
# Stop the SUKA Kafka broker.
#   bash scripts/kafka_stop.sh          # graceful shutdown, keeps the data
#   bash scripts/kafka_stop.sh --purge  # also delete the log dirs (fresh start)
# =============================================================================
set -uo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck disable=SC1091
source "$HERE/env.sh"

log() { echo "[kafka] $*"; }
PIDFILE="$HOME/.suka/kafka.pid"

if [ -f "$PIDFILE" ] && kill -0 "$(cat "$PIDFILE")" 2>/dev/null; then
  log "stopping broker (pid $(cat "$PIDFILE")) ..."
  "$KAFKA_HOME/bin/kafka-server-stop.sh" >/dev/null 2>&1
  for _ in $(seq 1 30); do
    kill -0 "$(cat "$PIDFILE")" 2>/dev/null || break
    sleep 1
  done
  kill -9 "$(cat "$PIDFILE")" 2>/dev/null
  rm -f "$PIDFILE"
  log "stopped"
else
  log "no running broker recorded"
  pkill -f "kafka.Kafka" 2>/dev/null && log "killed a stray broker process"
  rm -f "$PIDFILE"
fi

if [ "${1:-}" = "--purge" ]; then
  log "purging $SUKA_KAFKA_DATA"
  rm -rf "$SUKA_KAFKA_DATA"
  log "purged - the next start will format fresh storage"
fi
