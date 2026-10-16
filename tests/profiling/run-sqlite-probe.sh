#!/usr/bin/env bash
# Capture one untraced Linux probe. The profiler owns its temporary database;
# report.json includes its full event/payload verification, not just timings.
set -euo pipefail
if [ "$#" -ne 6 ]; then
  echo 'usage: run-sqlite-probe.sh BINARY MODE EVENTS JSON_BYTES TEMP_PARENT OUTPUT_DIR' >&2
  exit 2
fi
[[ $(uname -s) == Linux && -r /proc/stat && -r /proc/meminfo ]] || {
  echo 'Linux with readable /proc is required' >&2; exit 2;
}
binary=$(realpath "$1")
mode=$2
events=$3
bytes=$4
parent=$(realpath "$5")
output=$(realpath -m "$6")
[[ -x "$binary" && -d "$parent" ]] || { echo 'binary or temporary parent unavailable' >&2; exit 2; }
# mkdir is the ownership claim: never truncate another attempt's artifacts.
mkdir -- "$output" || { echo 'output directory must be new; existing artifacts retained' >&2; exit 2; }
profiler_pid=
sampler_pid=
profiler_status=not_started
snapshot() {
  printf 'epoch_seconds '; date -u +%s
  cat /proc/stat /proc/diskstats /proc/meminfo
  df -B1 -- "$parent"
}
# shellcheck disable=SC2329 # Invoked through the EXIT trap.
finish() {
  result=$?
  trap - EXIT INT TERM
  # These are unreaped children of this shell, not PIDs read from disk.
  if [ -n "$sampler_pid" ]; then kill -TERM "$sampler_pid" 2>/dev/null || true; wait "$sampler_pid" 2>/dev/null || true; fi
  if [ -n "$profiler_pid" ]; then
    kill -TERM "$profiler_pid" 2>/dev/null || true
    if wait "$profiler_pid" 2>/dev/null; then profiler_status=0; else profiler_status=$?; fi
  fi
  snapshot > "$output/after.txt" 2> "$output/after-error.txt" || true
  printf 'wrapper_exit_status=%s\nprofiler_exit_status=%s\n' "$result" "$profiler_status" > "$output/status.txt"
  exit "$result"
}
trap finish EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
snapshot > "$output/before.txt"
TMPDIR="$parent" "$binary" "$mode" "$events" "$bytes" "$parent" > "$output/report.json" 2> "$output/profiler.stderr" &
profiler_pid=$!
profiler_status=running
(
  printf 'epoch_seconds,profiler_rss_kib,guest_mem_available_kib,data_available_kib\n'
  while [ ! -e "$output/profiler-finished" ] && kill -0 "$profiler_pid" 2>/dev/null; do
    # /proc may disappear between liveness check and read. Missing RSS is zero.
    rss=$(awk '/^VmRSS:/ {print $2}' "/proc/$profiler_pid/status" 2>/dev/null || true)
    available=$(awk '/^MemAvailable:/ {print $2}' /proc/meminfo)
    free=$(df -Pk -- "$parent" | awk 'NR==2 {print $4}')
    printf '%s,%s,%s,%s\n' "$(date +%s)" "${rss:-0}" "$available" "$free"
    sleep .5
  done
) > "$output/memory.csv" 2> "$output/sampler.stderr" &
sampler_pid=$!
if wait "$profiler_pid"; then profiler_status=0; else profiler_status=$?; fi
profiler_pid=
touch "$output/profiler-finished"
# A sampler failure must not discard the completed profiler report.
if wait "$sampler_pid"; then sampler_status=0; else sampler_status=$?; fi
sampler_pid=
printf 'sampler_exit_status=%s\n' "$sampler_status" > "$output/sampler-status.txt"
if [ "$profiler_status" -ne 0 ]; then exit "$profiler_status"; fi
exit "$sampler_status"
