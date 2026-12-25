#!/usr/bin/env bash
# Read-only check of the server. Changes nothing and never fails on a missing tool.
cd "$(dirname "$0")/.." || exit 1
section() { printf '\n== %s\n' "$1"; }
try() { command -v "$1" > /dev/null && "$@" 2>&1 || echo "$1: not available"; }

section "System";  uname -srm; grep PRETTY_NAME /etc/os-release
section "CPU";     echo "$(nproc) threads"; lscpu | grep -E 'Model name|Socket|NUMA node[0-9]'; uptime
section "Memory";  free -h
section "Disk";    df -hT .; df -i .
section "Cgroup";  stat -fc %T /sys/fs/cgroup; cat /proc/self/cgroup
section "Docker";  try docker version --format 'server {{.Server.Version}}'; try docker compose version; try docker context show
section "Tools";   try python3 --version; try node --version
section "GPU (context only)"; try nvidia-smi --query-gpu=index,name,memory.total,memory.used,utilization.gpu --format=csv
section "Dashboard port"
port=$(sed -n 's/^BB_PORT=//p' .env 2>/dev/null); port=${port:-18081}
if ss -ltnH "sport = :$port" | grep -q .; then echo "$port is in use"; else echo "$port is free"; fi
section "Low-memory moments in the recorded history (available RAM under 64 GiB)"
if command -v sar > /dev/null; then
  for file in /var/log/sysstat/sa[0-9][0-9]; do
    LC_ALL=C sar -r -f "$file" 2> /dev/null | awk -v day="${file##*sa}" \
      '$1 ~ /^[0-9][0-9]:/ && $3 ~ /^[0-9]+$/ && $3 < 64 * 1048576 {n++; if (!low || $3 < low) {low = $3; at = $1}}
       END {if (n) printf "day %s: lowest %.1f GiB at %s\n", day, low / 1048576, at}'
  done
else echo "sar: not available"; fi
