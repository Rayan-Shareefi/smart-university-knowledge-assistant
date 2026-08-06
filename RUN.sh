#!/usr/bin/env bash
# =============================================================================
#  Smart University Knowledge Assistant  -  one command to run everything.
#
#  Type RUN.cmd on Windows, or ./RUN.sh on Linux and macOS:
#
#      RUN                    full setup, then run the pipeline
#      RUN --setup-only       install the prerequisites and stop
#      RUN --ask "..."        just ask a question
#      RUN --airflow          also start the Airflow web interface
#      RUN --evidence         regenerate all the evidence from a clean slate
#
#  Installs everything into your home directory. No Docker, no sudo, nothing
#  system-wide. Safe to run more than once: every step skips what is already
#  in place.
#
#  RUN.cmd on Windows calls this same script inside WSL, so there is only one
#  implementation to keep correct.
# =============================================================================
set -uo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$HERE" || exit 1

SETUP_ONLY=0
WITH_AIRFLOW=0
WITH_EVIDENCE=0
QUESTION=""

# Both spellings are accepted. RUN.cmd forwards arguments verbatim, and someone
# on Windows will reasonably type the PowerShell-style `-Ask` this project used
# to document.
while [ $# -gt 0 ]; do
  case "$1" in
    --setup-only|-SetupOnly|-setuponly) SETUP_ONLY=1; shift ;;
    --airflow|-Airflow|-airflow)        WITH_AIRFLOW=1; shift ;;
    --evidence|-Evidence|-evidence)     WITH_EVIDENCE=1; shift ;;
    --ask|-Ask|-ask)
      if [ $# -lt 2 ]; then
        echo "$1 needs a question, for example: $1 \"how many credit hours is SWE 321?\"" >&2
        exit 1
      fi
      QUESTION="$2"; shift 2 ;;
    # Print the header comment block, stopping at the first line that is not a
    # comment. A fixed line range drifts the moment the header is edited, and
    # it was already printing `set -uo pipefail` as if it were help text.
    -h|--help|-Help)  awk 'NR>1 { if (!/^#/) exit; sub(/^# ?/, ""); print }' "$0"; exit 0 ;;
    *)
      echo "unknown option: $1" >&2
      echo "try: $(basename "$0") --help" >&2
      exit 1 ;;
  esac
done

# ------------------------------------------------------------------ transcript
# Mirror everything to logs/last-run.log. On Windows this file is the only
# record left if the console was opened by a double-click, because it closes
# the moment the run ends. Colour codes are stripped from the file copy so it
# stays readable in Notepad.
mkdir -p logs
if [ -z "${SUKA_RUN_LOGGING:-}" ] && command -v tee >/dev/null 2>&1; then
  export SUKA_RUN_LOGGING=1
  exec > >(tee >(sed -u 's/\x1b\[[0-9;]*m//g' > logs/last-run.log)) 2>&1
fi

# ------------------------------------------------------------------ output
c_head=$'\033[36m'; c_ok=$'\033[32m'; c_warn=$'\033[33m'; c_err=$'\033[31m'; c_off=$'\033[0m'
step() { printf '\n%s=== %s %s%s\n' "$c_head" "$1" "$(printf '=%.0s' $(seq 1 $((62 - ${#1}))))" "$c_off"; }
ok()   { printf '%s  [ok]   %s%s\n' "$c_ok" "$1" "$c_off"; }
info() { printf '  ....   %s\n' "$1"; }
warn() { printf '%s  [!]    %s%s\n' "$c_warn" "$1" "$c_off"; }
fail() { printf '%s  [X]    %s%s\n' "$c_err" "$1" "$c_off"; }

printf '\n  Smart University Knowledge Assistant\n'
printf '  SDAIA Academy - Modern Data Engineering for AI Systems\n'

# ------------------------------------------------------------------ 1. prerequisites
step "1. Checking prerequisites"

if [ "$(uname -s)" != "Linux" ] && [ "$(uname -s)" != "Darwin" ]; then
  fail "unsupported platform: $(uname -s). On Windows run RUN.cmd instead."
  exit 1
fi
ok "platform: $(uname -s) $(uname -m)"

for tool in curl tar; do
  command -v "$tool" >/dev/null 2>&1 || { fail "'$tool' is required but not installed"; exit 1; }
done
ok "curl and tar available"

if ! command -v python3 >/dev/null 2>&1; then
  fail "python3 is required but not installed"
  exit 1
fi
ok "python3: $(python3 --version 2>&1)"

info "checking internet access (needed the first time only)"
if curl -sS -o /dev/null --max-time 15 https://pypi.org/simple/ 2>/dev/null; then
  ok "internet reachable"
else
  warn "could not reach pypi.org - fine if everything is already installed"
fi

# ------------------------------------------------------------------ 2. toolchain
step "2. Installing the toolchain (into your home directory)"
info "uv, a Java runtime and Apache Kafka - no sudo needed"
bash scripts/setup_toolchain.sh || { fail "toolchain installation failed"; exit 1; }
ok "toolchain ready"

# ------------------------------------------------------------------ 3. python
step "3. Creating the Python environments"
if [ -x "$HOME/.venvs/suka/bin/python" ] && [ -x "$HOME/.venvs/suka-airflow/bin/python" ]; then
  ok "both environments already exist - skipping (this saves several minutes)"
else
  info "this takes 3 to 6 minutes the first time"
  bash scripts/setup_python_envs.sh || { fail "environment creation failed"; exit 1; }
  ok "environments ready"
fi

# ------------------------------------------------------------------ 4. kafka
step "4. Starting the Kafka broker"
bash scripts/kafka_start.sh || { fail "the Kafka broker did not start"; exit 1; }
ok "broker running on localhost:9092"

if [ "$SETUP_ONLY" -eq 1 ]; then
  step "Setup complete"
  printf '  Run the pipeline with:  ./RUN.sh\n\n'
  exit 0
fi

# ------------------------------------------------------------------ 5. a question only
if [ -n "$QUESTION" ]; then
  step "Asking"
  ./scripts/suka ask "$QUESTION"
  printf '\n'
  exit 0
fi

# ------------------------------------------------------------------ 6. pipeline
step "5. Running the pipeline"
info "documents -> Kafka -> contract validation -> Delta Bronze/Silver/Gold -> RAG"
info "the first run downloads about 180 MB of models"

if [ "$WITH_EVIDENCE" -eq 1 ]; then
  info "capturing full evidence (clean slate, Airflow DAG, failure paths, tests)"
  bash scripts/capture_evidence.sh || { fail "evidence capture stopped - see above"; exit 1; }
else
  ./scripts/suka pipeline || {
    fail "the pipeline stopped. The messages above name the stage and the reason."
    printf '  Troubleshooting: docs/RUNBOOK.md\n'
    exit 1
  }
fi
ok "pipeline completed"

# ------------------------------------------------------------------ 7. prove it
step "6. Proving it works"
./scripts/suka ask "What is the minimum attendance requirement?"

# ------------------------------------------------------------------ 8. airflow
if [ "$WITH_AIRFLOW" -eq 1 ]; then
  step "7. Starting Airflow"
  bash scripts/airflow_init.sh >/dev/null 2>&1
  bash scripts/airflow_start.sh
  printf '\n'
  ok "Airflow is at http://localhost:8080  (username: suka, password: suka)"
  printf "  Unpause 'suka_document_pipeline' there and press the play button.\n"
  printf '  Stop it later with:  bash scripts/airflow_stop.sh\n'
fi

# ------------------------------------------------------------------ done
step "Done"
if [ -n "${SUKA_LAUNCHED_FROM_WINDOWS:-}" ]; then
  cat <<'EOF'
  Ask it anything:
      RUN --ask "How many credit hours is SWE 321?"

  See what is in the lakehouse:
      suka status

  Run the Airflow DAG (the orchestration deliverable):
      RUN --airflow

  Regenerate all the evidence from a clean slate:
      RUN --evidence
EOF
else
  cat <<'EOF'
  Ask it anything:
      ./RUN.sh --ask "How many credit hours is SWE 321?"

  See what is in the lakehouse:
      ./scripts/suka status

  Run the Airflow DAG (the orchestration deliverable):
      ./RUN.sh --airflow

  Regenerate all the evidence from a clean slate:
      ./RUN.sh --evidence
EOF
fi
cat <<'EOF'

  Everything already produced by a real run is in the evidence/ folder, and
  notebooks/01_pipeline_walkthrough.ipynb is an executed notebook with all of
  its output captured.
EOF
printf '\n'
