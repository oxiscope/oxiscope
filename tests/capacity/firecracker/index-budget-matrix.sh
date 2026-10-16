#!/bin/bash
set -euo pipefail
# Run on the Linux host outside the guest; no HTTP tunnel is required.
# The private LAB_DIR/guest helper must target this lab only.
[ "$#" = 3 ] || { echo 'usage: index-budget-matrix.sh SOURCE_DIR LAB_DIR NEW_OUTPUT_DIR' >&2; exit 2; }
source_dir=$(realpath "$1")
lab=$(realpath "$2")
out=$(realpath -m "$3")
base=${OXISCOPE_LAB_BASE_URL:-http://172.30.247.2:8080}
[ -x "$lab/guest" ] && [ -x "$source_dir/target/release/xtask" ]
umask 077
mkdir "$out"
credentials=$(mktemp "$lab/index-credentials.XXXXXX")
cd "$source_dir"
# shellcheck disable=SC2329 # Invoked through EXIT.
finish() {
  result=$?
  trap - EXIT
  "$lab/guest" 'cat /run/oxiscope-metrics.csv' > "$out/memory.csv" 2> "$out/memory.stderr" || true
  rm -f "$credentials"
  printf 'matrix_exit_status=%s\n' "$result" > "$out/matrix-status.txt"
  exit "$result"
}
trap finish EXIT
host_snapshot() {
  date -u +%s
  cat /proc/stat /proc/diskstats /proc/pressure/{cpu,io,memory}
  cat /proc/"$(cat "$lab/pid")"/status /proc/"$(cat "$lab/pid")"/stat
}
guest_snapshot() {
  # shellcheck disable=SC2016 # Expand PID on the guest, not this host.
  "$lab/guest" 'date -u +%s; cat /proc/stat /proc/diskstats /proc/meminfo; pid=$(cat /data/oxiscope.pid); printf "PROCESS oxiscope %s\n" "$pid"; cat /proc/$pid/stat /proc/$pid/status /proc/$pid/io; df -B1 /data'
}
for profile in small large; do
  if [ "$profile" = small ]; then padding=1024; rate=5000; warm_rate=1000; else padding=65536; rate=300; warm_rate=100; fi
  for pass in 1 2; do
    budgets='4194304 1048576 262144'
    [ "$pass" != 2 ] || budgets='262144 1048576 4194304'
    for budget in $budgets; do
      name="$profile-pass$pass-budget$budget-attempt1"
      attempt="$out/$name"
      mkdir "$attempt"
      printf 'started\n' > "$attempt/attempt-status.txt"
      printf '{"profile":"%s","pass":%s,"index_batch_bytes":%s,"index_delay_ms":10,"queue_max_bytes":67108864,"payload_padding_bytes":%s,"rate":%s,"seconds":20,"warmup_rate":%s,"warmup_seconds":3}\n' "$profile" "$pass" "$budget" "$padding" "$rate" "$warm_rate" > "$attempt/settings.json"
      "$lab/guest" "set -e; test -f /data/index-budget-experiment-only; oxiscope-lab-service stop; rm -rf -- /data/oxiscope; oxiscope-lab-service start 10 $budget"
      ready=false
      for _attempt in $(seq 1 100); do
        if curl -fsS --max-time 1 "$base/health/ready" >/dev/null; then ready=true; break; fi
        sleep .1
      done
      "$ready"
      "$lab/guest" 'oxiscope --data-dir /data/oxiscope config' > "$credentials"
      chmod 600 "$credentials"
      args=(capacity --base-url "$base" --config "$credentials" --concurrency 128 --payload-bytes "$padding" --payload-pattern random --timeout-secs 10 --drain-timeout-secs 120)
      warm_status=0
      /usr/bin/time -v -o "$attempt/warmup-driver.txt" target/release/xtask "${args[@]}" --rate "$warm_rate" --seconds 3 --report "$attempt/warmup.json" > "$attempt/warmup.stdout" 2> "$attempt/warmup.stderr" || warm_status=$?
      printf 'warmup_exit_status=%s\n' "$warm_status" >> "$attempt/attempt-status.txt"
      if [ "$warm_status" -ne 0 ]; then guest_snapshot > "$attempt/guest-after-warmup-failure.txt"; exit "$warm_status"; fi
      jq -e ".drained and .final_queue.pending_events == 0 and .load.ambiguous == 0 and .initial_queue.indexed_events == 0 and .final_queue.indexed_events == .load.acknowledged" "$attempt/warmup.json" > /dev/null
      guest_snapshot > "$attempt/guest-before.txt"
      host_snapshot > "$attempt/host-before.txt"
      status=0
      /usr/bin/time -v -o "$attempt/driver.txt" target/release/xtask "${args[@]}" --rate "$rate" --seconds 20 --report "$attempt/report.json" > "$attempt/driver.stdout" 2> "$attempt/driver.stderr" || status=$?
      printf 'measurement_exit_status=%s\n' "$status" >> "$attempt/attempt-status.txt"
      host_snapshot > "$attempt/host-after.txt"
      guest_snapshot > "$attempt/guest-after.txt"
      "$lab/guest" 'dmesg' > "$attempt/dmesg-after.txt"
      if [ -e "$attempt/report.json" ]; then
        jq '{initial_indexed:.initial_queue.indexed_events, final_indexed:.final_queue.indexed_events, acknowledged:.load.acknowledged, ambiguous:.load.ambiguous, pending:.final_queue.pending_events, indexed_delta:(.final_queue.indexed_events-.initial_queue.indexed_events), ack_matches_indexed_delta:(if .initial_queue.pending_events==0 and .final_queue.pending_events==0 and .load.ambiguous==0 then ((.final_queue.indexed_events-.initial_queue.indexed_events)==.load.acknowledged) else null end)}' "$attempt/report.json" > "$attempt/accounting.json"
      fi
      accounting_status=0
      jq -e --slurpfile warm "$attempt/warmup.json" ' .initial_queue.pending_events == 0 and .initial_queue.indexed_events == $warm[0].final_queue.indexed_events and (if .load.ambiguous == 0 and .drained then (.final_queue.indexed_events-.initial_queue.indexed_events)==.load.acknowledged else true end)' "$attempt/report.json" > /dev/null || accounting_status=$?
      printf 'accounting_exit_status=%s\n' "$accounting_status" >> "$attempt/attempt-status.txt"
      printf 'completed\n' >> "$attempt/attempt-status.txt"
      printf 'completed %s status=%s\n' "$name" "$status"
      if [ "$status" -ne 0 ]; then exit "$status"; fi
      if [ "$accounting_status" -ne 0 ]; then exit "$accounting_status"; fi
    done
  done
done
"$lab/guest" 'cat /run/oxiscope-metrics.csv' > "$out/memory.csv"
