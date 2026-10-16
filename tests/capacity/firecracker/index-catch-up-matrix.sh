#!/bin/bash
set -euo pipefail
# Run on the Linux host outside the guest; no HTTP tunnel is required.
# The private LAB_DIR/guest helper must target this lab only.
[ "$#" = 3 ] || { echo 'usage: index-catch-up-matrix.sh SOURCE_DIR LAB_DIR NEW_OUTPUT_DIR' >&2; exit 2; }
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
validate_config() {
  jq -e --argjson budget "$budget" --argjson catch_up "$catch_up" '
    .initial_queue.index_batch_bytes == $budget and
    .initial_queue.index_delay_ms == 10 and
    .initial_queue.index_catch_up == $catch_up and
    .initial_queue.max_pending_bytes == 67108864 and
    .final_queue.index_batch_bytes == $budget and
    .final_queue.index_delay_ms == 10 and
    .final_queue.index_catch_up == $catch_up and
    .final_queue.max_pending_bytes == 67108864' "$1" > /dev/null
}
profile=large
padding=65536; rate=300; warm_rate=100
for pass in 1 2; do
  cases='fixed-4mib fixed-256kib catchup-256kib'
  [ "$pass" != 2 ] || cases='catchup-256kib fixed-256kib fixed-4mib'
  for label in $cases; do
    case "$label" in
      fixed-4mib) budget=4194304; catch_up=false;;
      fixed-256kib) budget=262144; catch_up=false;;
      catchup-256kib) budget=262144; catch_up=true;;
    esac
    name="$profile-pass$pass-$label-attempt1"
    attempt="$out/$name"
    mkdir "$attempt"
    printf 'started\n' > "$attempt/attempt-status.txt"
    printf '{"profile":"%s","pass":%s,"index_batch_bytes":%s,"index_catch_up":%s,"label":"%s","index_delay_ms":10,"queue_max_bytes":67108864,"payload_padding_bytes":%s,"rate":%s,"seconds":60,"warmup_rate":%s,"warmup_seconds":3}\n' "$profile" "$pass" "$budget" "$catch_up" "$label" "$padding" "$rate" "$warm_rate" > "$attempt/settings.json"
    "$lab/guest" "set -e; test -f /data/index-catchup-experiment-only; oxiscope-lab-service stop; rm -rf -- /data/oxiscope; oxiscope-lab-service start 10 $budget $catch_up"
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
    if ! validate_config "$attempt/warmup.json"; then
      printf 'warmup_effective_config_valid=false\n' >> "$attempt/attempt-status.txt"
      exit 1
    fi
    printf 'warmup_effective_config_valid=true\n' >> "$attempt/attempt-status.txt"
    guest_snapshot > "$attempt/guest-before.txt"
    host_snapshot > "$attempt/host-before.txt"
    status=0
    /usr/bin/time -v -o "$attempt/driver.txt" target/release/xtask "${args[@]}" --rate "$rate" --seconds 60 --report "$attempt/report.json" > "$attempt/driver.stdout" 2> "$attempt/driver.stderr" || status=$?
    printf 'measurement_exit_status=%s\n' "$status" >> "$attempt/attempt-status.txt"
    host_snapshot > "$attempt/host-after.txt"
    guest_snapshot > "$attempt/guest-after.txt"
    "$lab/guest" 'dmesg' > "$attempt/dmesg-after.txt"
    if [ -e "$attempt/report.json" ]; then
      jq '{initial_indexed:.initial_queue.indexed_events, final_indexed:.final_queue.indexed_events, acknowledged:.load.acknowledged, ambiguous:.load.ambiguous, pending:.final_queue.pending_events, indexed_delta:(.final_queue.indexed_events-.initial_queue.indexed_events), ack_matches_indexed_delta:(if .initial_queue.pending_events==0 and .final_queue.pending_events==0 and .load.ambiguous==0 then ((.final_queue.indexed_events-.initial_queue.indexed_events)==.load.acknowledged) else null end)}' "$attempt/report.json" > "$attempt/accounting.json"
    fi
    config_status=0
    validate_config "$attempt/report.json" || config_status=$?
    printf 'effective_config_exit_status=%s\n' "$config_status" >> "$attempt/attempt-status.txt"
    accounting_status=0
    jq -e --slurpfile warm "$attempt/warmup.json" ' .initial_queue.pending_events == 0 and .initial_queue.indexed_events == $warm[0].final_queue.indexed_events and (if .load.ambiguous == 0 and .drained then (.final_queue.indexed_events-.initial_queue.indexed_events)==.load.acknowledged else true end)' "$attempt/report.json" > /dev/null || accounting_status=$?
    printf 'accounting_exit_status=%s\n' "$accounting_status" >> "$attempt/attempt-status.txt"
    printf 'completed\n' >> "$attempt/attempt-status.txt"
    printf 'completed %s status=%s\n' "$name" "$status"
    if [ "$status" -ne 0 ]; then exit "$status"; fi
    if [ "$accounting_status" -ne 0 ]; then exit "$accounting_status"; fi
    if [ "$config_status" -ne 0 ]; then exit "$config_status"; fi
  done
done
"$lab/guest" 'cat /run/oxiscope-metrics.csv' > "$out/memory.csv"
