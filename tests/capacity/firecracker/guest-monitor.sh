#!/bin/bash
# Abort the workload before the dedicated data filesystem exhausts.
printf 'epoch,pid,rss_kib,mem_available_kib,data_available_kib,data_directory_bytes,nginx_rss_kib,caddy_rss_kib\n' > /run/oxiscope-metrics.csv
while sleep 2; do
  pid=$(cat /data/oxiscope.pid)
  avail=$(df -Pk /data | awk 'NR==2 {print $4}')
  rss=$(awk '/^VmRSS:/ {print $2}' /proc/"$pid"/status 2>/dev/null)
  mem=$(awk '/^MemAvailable:/ {print $2}' /proc/meminfo)
  disk=$(du -sk /data/oxiscope | awk '{print $1*1024}')
  nginx_rss=$(ps -C nginx -o rss= | awk '{sum+=$1} END {print sum+0}')
  caddy_rss=$(ps -C caddy -o rss= | awk '{sum+=$1} END {print sum+0}')
  printf '%s,%s,%s,%s,%s,%s,%s,%s\n' "$(date +%s)" "$pid" "${rss:-0}" "$mem" "$avail" "$disk" "$nginx_rss" "$caddy_rss" >> /run/oxiscope-metrics.csv
  if [ "$avail" -lt 262144 ]; then
    printf 'data filesystem below 256MiB free; stopping Oxiscope PID %s\n' "$pid" > /run/oxiscope-watchdog-stop
    if [ "$(cat /proc/"$pid"/comm 2>/dev/null || true)" = oxiscope ]; then kill -TERM "$pid"; fi
    exit 1
  fi
done
