#!/usr/bin/env bash
# Stop the Airflow scheduler and webserver.
set -uo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck disable=SC1091
source "$HERE/env.sh"

RUN_DIR="$HOME/.suka"
for name in scheduler webserver; do
  pidfile="$RUN_DIR/airflow-$name.pid"
  if [ -f "$pidfile" ] && kill -0 "$(cat "$pidfile")" 2>/dev/null; then
    echo "[airflow] stopping $name (pid $(cat "$pidfile"))"
    pkill -TERM -P "$(cat "$pidfile")" 2>/dev/null
    kill -TERM "$(cat "$pidfile")" 2>/dev/null
    sleep 2
    kill -9 "$(cat "$pidfile")" 2>/dev/null
    rm -f "$pidfile"
  else
    echo "[airflow] $name not running"
    rm -f "$pidfile"
  fi
done
