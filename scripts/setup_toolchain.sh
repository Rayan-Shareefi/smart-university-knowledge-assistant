#!/usr/bin/env bash
# =============================================================================
# Install the non-Python toolchain into the user's home directory.
#
#   - uv            Python package / virtual-environment manager
#   - Temurin JDK   required by the Kafka broker
#   - Apache Kafka  single-node KRaft broker
#
# Everything is installed under $HOME, so **no sudo / root is required**.
#
#   bash scripts/setup_toolchain.sh
# =============================================================================
set -uo pipefail

KAFKA_VER="${KAFKA_VER:-4.1.2}"
JDK_MAJOR="${JDK_MAJOR:-21}"

OPT="${SUKA_OPT:-$HOME/opt}"
mkdir -p "$OPT"
export PATH="$HOME/.local/bin:$PATH"

log() { echo "[toolchain] $*"; }

# ------------------------------------------------------------------ uv
if command -v uv >/dev/null 2>&1; then
  log "uv already present ($(uv --version))"
else
  log "installing uv ..."
  curl -LsSf https://astral.sh/uv/install.sh | sh >/tmp/uv_install.log 2>&1 || {
    log "ERROR: uv install failed"; tail -20 /tmp/uv_install.log; exit 1; }
  export PATH="$HOME/.local/bin:$PATH"
  log "installed $(uv --version)"
fi

# ------------------------------------------------------------------ JDK
JDK_HOME="$OPT/jdk"
if [ -x "$JDK_HOME/bin/java" ]; then
  log "JDK already present ($("$JDK_HOME/bin/java" -version 2>&1 | head -1))"
else
  log "downloading Temurin JDK ${JDK_MAJOR} ..."
  curl -fsSL -o /tmp/jdk.tar.gz \
    "https://api.adoptium.net/v3/binary/latest/${JDK_MAJOR}/ga/linux/x64/jdk/hotspot/normal/eclipse" || {
      log "ERROR: JDK download failed"; exit 1; }
  mkdir -p /tmp/jdkx && tar -xzf /tmp/jdk.tar.gz -C /tmp/jdkx
  rm -rf "$JDK_HOME"
  mv "$(find /tmp/jdkx -maxdepth 1 -mindepth 1 -type d | head -1)" "$JDK_HOME"
  rm -rf /tmp/jdkx /tmp/jdk.tar.gz
  log "installed $("$JDK_HOME/bin/java" -version 2>&1 | head -1)"
fi

# ------------------------------------------------------------------ Kafka
KAFKA_HOME="$OPT/kafka"
if [ -x "$KAFKA_HOME/bin/kafka-server-start.sh" ]; then
  log "Kafka already present at $KAFKA_HOME"
else
  log "downloading Apache Kafka ${KAFKA_VER} ..."
  curl -fsSL -o /tmp/kafka.tgz \
    "https://dlcdn.apache.org/kafka/${KAFKA_VER}/kafka_2.13-${KAFKA_VER}.tgz" || {
      log "ERROR: Kafka download failed"; exit 1; }
  mkdir -p /tmp/kx && tar -xzf /tmp/kafka.tgz -C /tmp/kx
  rm -rf "$KAFKA_HOME"
  mv "/tmp/kx/kafka_2.13-${KAFKA_VER}" "$KAFKA_HOME"
  rm -rf /tmp/kx /tmp/kafka.tgz
  log "installed Kafka ${KAFKA_VER} at $KAFKA_HOME"
fi

log "toolchain ready - next run: bash scripts/setup_python_envs.sh"
