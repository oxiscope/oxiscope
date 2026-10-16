#!/bin/bash
set -euo pipefail
case "${1:-status}" in
 stop|kill)
  if [ -f /data/oxiscope.pid ]; then
    pid=$(cat /data/oxiscope.pid)
    if [ "$(cat /proc/"$pid"/comm 2>/dev/null || true)" = oxiscope ]; then
      if [ "$1" = kill ]; then kill -KILL "$pid"; else kill -TERM "$pid"; fi
      for _attempt in $(seq 1 100); do
        state=$(awk '/^State:/ {print $2}' /proc/"$pid"/status 2>/dev/null || true)
        [ -z "$state" ] || [ "$state" = Z ] && exit 0
        sleep .1
      done
      echo 'server did not stop' >&2; exit 1
    fi
  fi
 ;;
 start)
  if [ -f /data/oxiscope.pid ] && [ "$(cat /proc/"$(cat /data/oxiscope.pid)"/comm 2>/dev/null || true)" = oxiscope ]; then
    state=$(awk '/^State:/ {print $2}' /proc/"$(cat /data/oxiscope.pid)"/status)
    [ "$state" = Z ] || { echo 'server already running' >&2; exit 1; }
  fi
  [ "$(df -Pk /data | awk 'NR==2 {print $4}')" -ge 262144 ] || { echo 'insufficient data disk' >&2; exit 1; }
  nohup oxiscope serve --data-dir /data/oxiscope --host 0.0.0.0 --port 8080 --queue-max-bytes 67108864 --index-delay-ms "${2:-10}" --index-batch-bytes "${3:-4194304}" --index-catch-up "${4:-false}" >> /data/oxiscope.log 2>&1 < /dev/null &
  echo $! > /data/oxiscope.pid
 ;;
 status)
  oxiscope --data-dir /data/oxiscope queue
  df -Pk /data
 ;;
 *) echo 'usage: oxiscope-lab-service start [index-delay-ms] [index-batch-bytes] [index-catch-up]|stop|kill|status' >&2; exit 2;;
esac
