#!/usr/bin/env bash
# One entry point for the lab. Acts only on this project's containers, files and helper process.
set -euo pipefail
cd "$(dirname "$0")/.."
ROOT=$PWD
JMX_VERSION=1.0.1
JMX_SHA256=7d61f737fd661610ccc14aea79764faa1ea94a340cbc8f0029b3d2edea3d80c1
JMX_JAR=infra/kafka/lib/jmx_prometheus_javaagent.jar

say() { printf '%s\n' "$*"; }
setting() { sed -n "s/^$1=//p" .env; }
secret() { python3 -c 'import secrets; print(secrets.token_urlsafe(24))'; }

setup() {
  mkdir -p data/kafka data/rabbitmq results/trials run infra/kafka/lib
  chmod 700 data results run
  if [[ ! -f .env ]]; then
    umask 077
    sed -e "s/^BROKERBENCH_PROJECT=.*/BROKERBENCH_PROJECT=brokerbench-$(id -un)/" \
        -e "s/^BB_UID=.*/BB_UID=$(id -u)/" -e "s/^BB_GID=.*/BB_GID=$(id -g)/" \
        -e "s/^BB_TOKEN=.*/BB_TOKEN=$(secret)/" \
        -e "s/^RABBITMQ_PASSWORD=.*/RABBITMQ_PASSWORD=$(secret)/" .env.example > .env
    say "Created .env with new secrets"
  fi
  if [[ ! -f $JMX_JAR ]]; then
    curl -sfL -o "$JMX_JAR" "https://repo1.maven.org/maven2/io/prometheus/jmx/jmx_prometheus_javaagent/$JMX_VERSION/jmx_prometheus_javaagent-$JMX_VERSION.jar"
  fi
  sha256sum --quiet -c <<< "$JMX_SHA256  $JMX_JAR"
}

helper_pid() {
  local pid
  pid=$(cat run/helper.pid 2>/dev/null) || return 1
  # Check the command line too, so a recycled process id is never mistaken for ours.
  tr '\0' ' ' < "/proc/$pid/cmdline" 2>/dev/null | grep -q "labd.py $ROOT" && echo "$pid"
}

start_helper() {
  if helper_pid > /dev/null; then return; fi
  setsid nohup python3 src/brokerbench/helper/labd.py "$ROOT" > run/helper.log 2>&1 < /dev/null &
  echo $! > run/helper.pid
}

stop_helper() { local pid; if pid=$(helper_pid); then kill "$pid"; fi; rm -f run/helper.pid; }

port_is_free_or_ours() {
  local port; port=$(setting BB_PORT)
  if ss -ltnH "sport = :$port" | grep -q . && [[ -z $(docker compose ps -q api 2>/dev/null) ]]; then
    say "Port $port is used by something else. Change BB_PORT in .env."; exit 1
  fi
}

up() {
  setup
  port_is_free_or_ours
  docker compose build -q
  docker compose create -q kafka rabbitmq 2>/dev/null || docker compose create kafka rabbitmq
  start_helper
  docker compose up -d --wait generator workers prometheus runner api
  url
}

url() {
  local port code lan
  port=$(setting BB_PORT); code=$(setting BB_TOKEN); lan=$(setting BB_LAN_IP)
  say "" "Dashboard (after forwarding port $port in VS Code):" "  http://127.0.0.1:$port/#code=$code"
  if [[ -n $lan ]]; then say "From the office network:" "  http://$lan:$port/#code=$code"; fi
  say ""
}

case "${1:-help}" in
  setup) setup ;;
  up) up ;;
  url) url ;;
  status) docker compose ps -a; helper_pid > /dev/null && say "Host helper: running" || say "Host helper: stopped" ;;
  logs) docker compose logs --tail=100 "${@:2}" ;;
  down) docker compose stop; stop_helper; say "Stopped. Results and settings are kept." ;;
  preflight) scripts/preflight.sh ;;
  smoke) .venv/bin/python scripts/smoke.py "${@:2}" ;;
  cleanup)
    say "This deletes the lab's containers and broker data. Saved results stay in results/."
    read -rp "Type $(setting BROKERBENCH_PROJECT) to confirm: " answer
    [[ $answer == "$(setting BROKERBENCH_PROJECT)" ]] || { say "Nothing was deleted."; exit 1; }
    docker compose down; stop_helper; rm -rf data/kafka data/rabbitmq ;;
  *) say "Usage: scripts/lab.sh {setup|up|url|status|logs|smoke|preflight|down|cleanup}" ;;
esac
