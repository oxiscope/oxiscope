#!/usr/bin/env bash
set -euo pipefail
ulimit -n 4096
config=/etc/oxiscope-lab
stop_proxy() {
  local name=$1 pidfile pid state args
  pidfile=/run/oxiscope-$name.pid
  [ -f "$pidfile" ] || return 0
pid=$(cat "$pidfile")
# nginx -t may create an empty PID file even without a running master.
if [ -z "$pid" ]; then rm -f "$pidfile"; return 0; fi
[[ "$pid" =~ ^[1-9][0-9]*$ ]] || { echo 'invalid proxy PID' >&2; exit 1; }
state=$(awk '/^State:/ {print $2}' "/proc/$pid/status" 2>/dev/null || true)
if [ -z "$state" ] || [ "$state" = Z ]; then rm -f "$pidfile"; return 0; fi
  if [ -r "/proc/$pid/cmdline" ]; then
    args=$(tr '\0' '\n' < "/proc/$pid/cmdline")
    [[ "$args" = *"$config/"* ]] || { echo 'proxy PID ownership mismatch' >&2; exit 1; }
    kill -TERM "$pid"
    for _attempt in $(seq 1 100); do
      state=$(awk '/^State:/ {print $2}' "/proc/$pid/status" 2>/dev/null || true)
      if [ -z "$state" ] || [ "$state" = Z ]; then break; fi
      sleep .1
    done
    if [ -n "$state" ] && [ "$state" != Z ]; then echo 'proxy did not stop' >&2; exit 1; fi
  fi
  rm -f "$pidfile"
}
case "${1:-status}" in
 nginx|caddy|direct)
  stop_proxy nginx
  stop_proxy caddy
  case "$1" in
    nginx) nginx -t -c "$config/nginx.conf"; nginx -c "$config/nginx.conf";;
    caddy) caddy validate --config "$config/Caddyfile" --adapter caddyfile
      nohup caddy run --config "$config/Caddyfile" --adapter caddyfile > /run/oxiscope-caddy.log 2>&1 < /dev/null &
      echo $! > /run/oxiscope-caddy.pid;;
  esac
 ;;
 reset)
  # Only the newly created benchmark disk is eligible. Preserved ingest evidence
  # lives on a different host image and is never attached during proxy tests.
  [ -f /data/oxiscope-proxy-benchmark-only ] || { echo 'missing benchmark-only marker' >&2; exit 1; }
  oxiscope-lab-service stop
  rm -rf -- /data/oxiscope
  oxiscope-lab-service start
 ;;
 snapshot)
  date -u +%s
  cat /proc/stat
  cat /proc/meminfo
  cat /proc/diskstats
  for name in oxiscope nginx caddy; do
    for pid in $(pgrep -x "$name" || true); do
      printf 'PROCESS %s %s\n' "$name" "$pid"
      cat "/proc/$pid/stat" "/proc/$pid/status" "/proc/$pid/io" 2>/dev/null || true
    done
  done
  df -Pk /data
 ;;
 status) ps -eo pid,ppid,rss,comm | awk 'NR==1 || $4 ~ /^(oxiscope|nginx|caddy)$/';;
 *) echo 'usage: guest-proxy.sh nginx|caddy|direct|reset|snapshot|status' >&2; exit 2;;
esac
