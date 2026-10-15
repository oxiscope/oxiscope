#!/usr/bin/env bash
# Run from the separate load-generator machine after preparing the isolated lab.
# Requires existing SSH forwards:18080/18081/18082/18443/18444 to guest ports.
set -euo pipefail
host=${OXISCOPE_LAB_HOST:-benchmark-host}
lab=${OXISCOPE_LAB_WORK:-/var/tmp/oxiscope-firecracker-lab}
out=${1:-target/firecracker/proxy}
load_seconds=${OXISCOPE_LAB_SECONDS:-30}
stress_rate=${OXISCOPE_LAB_STRESS_RATE:-0}
stress_seconds=${OXISCOPE_LAB_STRESS_SECONDS:-15}
[[ "$lab" =~ ^/var/tmp/oxiscope-[a-zA-Z0-9._-]+$ ]] || { echo 'invalid lab path' >&2; exit 2; }
umask 077
mkdir -p "$out"
guest() {
  local quoted
  printf -v quoted '%q' "$1"
  ssh -o BatchMode=yes "$host" "$lab/guest $quoted"
}
scp -q "$host:$lab/ca.crt" "$out/ca.crt"
trap 'guest "oxiscope-lab-proxy direct" >/dev/null 2>&1 || true; rm -f "$out/config.json"' EXIT
cases=(direct-http nginx-http caddy-http nginx-https caddy-https)
if [ "${OXISCOPE_LAB_REVERSE:-0}" = 1 ]; then cases=(caddy-https nginx-https caddy-http nginx-http direct-http); fi
for name in "${cases[@]}"; do
  case "$name" in
    direct-http) proxy=direct; base=http://127.0.0.1:18080;;
    nginx-http) proxy=nginx; base=http://127.0.0.1:18081;;
    caddy-http) proxy=caddy; base=http://127.0.0.1:18082;;
    nginx-https) proxy=nginx; base=https://127.0.0.1:18443;;
    caddy-https) proxy=caddy; base=https://127.0.0.1:18444;;
  esac
  echo "Starting $name: isolated fresh database, 5s warmup, ${load_seconds}s measured load"
  guest 'oxiscope-lab-proxy direct && oxiscope-lab-proxy reset'
  guest "oxiscope-lab-proxy $proxy"
  guest 'oxiscope --data-dir /data/oxiscope config' > "$out/config.json"
  ready=false
  for _attempt in {1..100}; do
    curl_args=(-fsS --max-time 1)
    if [[ "$base" = https:* ]]; then curl_args+=(--cacert "$out/ca.crt"); fi
    if curl "${curl_args[@]}" "$base/health/ready" >/dev/null 2>&1; then ready=true; break; fi
    sleep .1
  done
  "$ready" || { echo 'proxy readiness failed' >&2; exit 1; }
  args=(capacity --base-url "$base" --config "$out/config.json" --concurrency 128 --payload-bytes 1024)
  if [[ "$base" = https:* ]]; then args+=(--ca-cert "$out/ca.crt"); fi
  target/release/xtask "${args[@]}" --rate 1000 --seconds 5 --report "$out/$name-warmup.json"
  guest 'oxiscope-lab-proxy snapshot' > "$out/$name-before.txt"
  target/release/xtask "${args[@]}" --rate 1000 --seconds "$load_seconds" --report "$out/$name.json"
  guest 'oxiscope-lab-proxy snapshot' > "$out/$name-after.txt"
  if [ "$stress_rate" != 0 ]; then
    guest 'oxiscope-lab-proxy snapshot' > "$out/$name-stress-before.txt"
    target/release/xtask "${args[@]}" --rate "$stress_rate" --seconds "$stress_seconds" --report "$out/$name-stress.json"
    guest 'oxiscope-lab-proxy snapshot' > "$out/$name-stress-after.txt"
  fi
done
guest 'cat /run/oxiscope-metrics.csv' > "$out/metrics.csv"
echo "Completed matrix: $out (sampled readback; no crash injected)"
