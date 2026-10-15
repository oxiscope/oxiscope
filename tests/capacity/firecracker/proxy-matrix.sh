#!/usr/bin/env bash
# Run from the separate load-generator machine after preparing the isolated lab.
# Requires existing SSH forwards:18080/18081/18082/18443/18444 to guest ports.
set -euo pipefail
host=${OXISCOPE_LAB_HOST:-starship}
lab=${OXISCOPE_LAB_WORK:-/var/tmp/oxiscope-firecracker-lab}
out=${1:-target/firecracker/proxy}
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
for name in direct-http nginx-http caddy-http nginx-https caddy-https; do
  case "$name" in
    direct-http) proxy=direct; base=http://127.0.0.1:18080;;
    nginx-http) proxy=nginx; base=http://127.0.0.1:18081;;
    caddy-http) proxy=caddy; base=http://127.0.0.1:18082;;
    nginx-https) proxy=nginx; base=https://127.0.0.1:18443;;
    caddy-https) proxy=caddy; base=https://127.0.0.1:18444;;
  esac
  echo "Starting $name: isolated fresh database, 5s warmup, 30s measured load"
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
  args=(capacity --base-url "$base" --config "$out/config.json" --rate 1000 --concurrency 128 --payload-bytes 1024)
  if [[ "$base" = https:* ]]; then args+=(--ca-cert "$out/ca.crt"); fi
  target/release/xtask "${args[@]}" --seconds 5 --report "$out/$name-warmup.json"
  guest 'oxiscope-lab-proxy snapshot' > "$out/$name-before.txt"
  target/release/xtask "${args[@]}" --seconds 30 --report "$out/$name.json"
  guest 'oxiscope-lab-proxy snapshot' > "$out/$name-after.txt"
done
guest 'cat /run/oxiscope-metrics.csv' > "$out/metrics.csv"
echo "Completed matrix: $out (sampled readback; no crash injected)"
