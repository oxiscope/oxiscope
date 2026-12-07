# Deployment contract and targets

This POC follows oximg's approach of one executable, environment configuration,
health checks and explicit deployment targets. Its data model is stateful:
accepted errors and credentials must survive process/container replacement.

## Target matrix

| Target | Delivery | Current validation |
|---|---|---|
| macOS native | Cargo build/install; single binary | Local Apple Silicon tested with SDK harness |
| Linux amd64 / arm64 | Native binary or Docker | Packaging workflow + container CI supplied; not locally executed |
| Windows amd64 | Native executable | Packaging workflow supplied; not locally executed |
| Docker / Compose | Dockerfile, persistent named volume, non-root UID 10001 | Files supplied; local Docker daemon unavailable |
| VPS / systemd | `deploy/systemd/oxiscope.service` | Template; not deployed |
| Kubernetes | `deploy/kubernetes/oxiscope.yaml`, [`deploy/gke/README.md`](../deploy/gke/README.md) | Single replica + PVC (`ReadWriteOnce`) + `Recreate` manifests & GKE runbook |
| Fly.io / Railway / Render with persistent disk | Same container, mount persistent storage at `/data`, one replica | Candidate, no provider deployment validated |
| Cloud Run | Requires a durable external storage backend | Unsupported for durable POC operation |
| Cloudflare Containers | Requires a supported persistent storage design | Not implemented or validated |
| Cloudflare Workers | Requires a different runtime/storage adapter | Not implemented; not a native-binary target |

Do not present packaging configuration as tested platform support. Manual
`Build deployment artifacts` GitHub Actions builds Linux musl, macOS and Windows
archives with SHA-256 checksums and a multi-architecture OCI image. It uploads
workflow artifacts only; it does not create releases or publish registry images.

## Native archive

For a matching workflow artifact (or the locally generated `dist/` archive),
verify the adjacent SHA-256 file, extract the archive, then run:

```sh
./oxiscope config
./oxiscope serve
```

Windows uses `oxiscope.exe`. macOS artifacts are currently unsigned; release
signing/notarization is not implemented. No download/install URL is advertised
until release assets actually exist. The current local macOS archive is built
with `cargo build --release --locked -p oxi-server --target aarch64-apple-darwin`
and packaged by `cargo xtask package aarch64-apple-darwin`.

## Configuration

CLI flags take precedence over environment variables. No config file or external
service is required. `oxiscope --help` lists commands.

| Flag | Environment | Default |
|---|---|---|
| `--data-dir` | `OXISCOPE_DATA_DIR` | `oxiscope-data` relative to working directory |
| `--host` | `OXISCOPE_HOST` | `127.0.0.1` |
| `--port` | `PORT` | `8080` |
| `--base-url` | `OXISCOPE_BASE_URL` | `http://127.0.0.1:<port>` for generated DSN |
| `--trace-retention-days` | `OXISCOPE_TRACE_RETENTION_DAYS` | `7` (prunes raw `apm_traces`, `apm_profiles`, `logs`, `cron_checkins`; errors never pruned) |
| `--rollup-retention-days` | `OXISCOPE_ROLLUP_RETENTION_DAYS` | `90` (prunes 1m APM, SQL, segment, release-health, and log rollups + deploys) |
| `--otlp-trace-idle-ms` | `OXISCOPE_OTLP_TRACE_IDLE_MS` | `5000` (buffer window for OTLP spans split across export requests; `0` flushes each request immediately) |
| `--forward-errors-dsn` | `OXISCOPE_FORWARD_ERRORS_DSN` | Unset (durable SQLite `forward_outbox` mirror of accepted `event` items to upstream DSN with retry + `Retry-After` / `X-Sentry-Rate-Limits`; status exposed under `/api/v1/queue` `error_forwarder`) |
| `--alert-webhook-url` | `OXISCOPE_ALERT_WEBHOOK_URL` | Unset (issue.created & issue.regression webhooks) |
| `--high-allocations-warn` | `OXISCOPE_HIGH_ALLOCATIONS_WARN` | `10000` (`0` disables allocation findings) |
| `--high-allocations-critical` | `OXISCOPE_HIGH_ALLOCATIONS_CRITICAL` | `50000` |

> **Tip (Zero-risk parallel evaluation):** When evaluating Oxiscope APM next to an existing Sentry project without placing Oxiscope in the primary error-delivery path, prefer `Oxiscope::SentrySplitTransport` (`oxiscope >= 0.2.0`) or `createSentrySplitTransport` (`@oxiscope/otel >= 0.2.0`) instead of re-pointing `SENTRY_DSN` and relying solely on `--forward-errors-dsn`. To keep your primary Sentry transaction quota and per-endpoint/job rates unchanged while sampling higher in Oxiscope, use `Oxiscope.split_traces_sampler(primary:, oxiscope:)` in Ruby or pass a `(headers, transaction)` function to `upstream_traces_sample_rate` / `upstreamTracesSampleRate` (a plain number acts as a flat cap rather than a proportional share). Note that `--forward-errors-dsn` mirrors `event` items only (sessions, check-ins, and transactions are not re-sent upstream).

Base URL is an HTTP(S) origin without a path prefix, query or credentials. It
controls the DSN printed by `config`, not the bind address. Use your externally
reachable HTTPS origin behind a TLS reverse proxy. A remote SDK cannot use a
localhost DSN. Native binary defaults to loopback; the Docker image listens on
`0.0.0.0`, with Compose publishing only on the host's loopback interface.

On Unix, new data directories use mode 0700 and the SQLite file uses 0600.
Pre-existing directory permissions are left untouched. Windows filesystem ACLs
remain the operator's responsibility. The database stores the ingest key and the
separate private read token; local CLI/MCP trusts access to this directory.

## Docker

```sh
docker compose up --build -d --wait
docker compose exec oxiscope oxiscope config
docker compose exec oxiscope oxiscope healthcheck
docker compose logs -f
docker compose down
```

Do not use `down --volumes` unless you intend to delete the events and credentials.
A bind mount is also possible; give UID 10001 write access first. Read-only root
filesystem is supported with `/data` writable. TLS belongs at the ingress/proxy.
No application event payload is written to the server's normal logs.

For a LAN test, explicitly change the published port binding; for public use,
put the HTTP API behind TLS and operational request/disk quotas. The server has
bounded concurrent requests and body sizes and automatic time-based retention
(`--trace-retention-days` default `7`, `--rollup-retention-days` default `90`,
visible at `GET /api/v1/capabilities` and `oxi status`), though per-project rate
quotas remain unimplemented. Unsupported items are counted in the ingestion
response and discarded; SDKs may not display that response body. Disable
unneeded SDK signals.

## systemd

Copy the built Linux binary to `/usr/local/bin/oxiscope` and the provided unit to
`/etc/systemd/system/oxiscope.service`, then:

```sh
sudo systemctl daemon-reload
sudo systemctl enable --now oxiscope
sudo /usr/local/bin/oxiscope --data-dir /var/lib/oxiscope config
```

`StateDirectory` and `DynamicUser` manage storage ownership. A reverse proxy can
forward HTTPS to `127.0.0.1:8080`. To change settings, use a systemd drop-in rather
than editing the shipped unit. The process handles SIGINT/SIGTERM and drains HTTP.

## Kubernetes

Build/push your own image, update the manifest's image reference, and apply it.
Use a block-backed filesystem PVC that supports SQLite WAL and file locking;
network/shared filesystems are outside this POC's support. One server owns one
database. `Recreate` prevents overlapping versions during updates. Resource values
in the template are starting limits, not measured capacity guarantees. There is
no HA or horizontal scaling in this POC.

The Service is internal. Add your cluster's TLS ingress as needed. Credentials:
`kubectl exec deployment/oxiscope -- oxiscope config` (private output).

## Persistence, backups and upgrades

An HTTP success for accepted error events follows an SQLite transaction commit
with WAL and `synchronous=FULL`. This relies on the host storage honoring sync;
the harness verifies process-crash recovery, not power-loss behavior. Stable
project-scoped event IDs deduplicate retries. A timeout may happen after commit;
resending the same event ID is safe. No SDK retry guarantee is implied.

For cold backups, stop the server and all CLI/MCP processes, then back up the
**whole data directory**, including any SQLite WAL files. For live online
snapshots while the server is running, use:

```sh
oxiscope --data-dir /data backup /path/to/snapshot.sqlite
```

`oxiscope backup` (and `oxi backup`) creates an atomic `VACUUM INTO` snapshot,
runs `PRAGMA integrity_check`, and writes a self-contained SQLite file safely. Do
not copy raw `oxiscope.sqlite` directly while writes continue. Backups include
credentials and raw SDK payloads. Automatic retention runs every 60 seconds in
the APM writer (`--trace-retention-days` default `7` for raw traces, profiles,
structured logs, and check-ins; `--rollup-retention-days` default `90` for 1m
rollups and deploy markers; error `issues` and `events` are not pruned). Token
rotation, scoped tokens, and PII scrubbing are not yet implemented. Future
schema versions (current: `schema_version: 8`) are rejected rather than opened
blindly.

Cloud Run's writable filesystem is ephemeral, so setting `max-instances=1` does
not make SQLite durable. Putting SQLite WAL on an object-storage FUSE mount is
not a supported substitute. Supporting that platform properly requires another
store, not just another deploy script.

References reviewed 2026-10-15:

- [oximg deployment targets](https://github.com/oximg/oximg/blob/main/docs/deploy-targets.md)
- [Cloud Run container filesystem contract](https://docs.cloud.google.com/run/docs/container-contract#file_system)
- [Cloudflare container architecture](https://developers.cloudflare.com/containers/concepts/architecture/)

## Durable inbox and upgrade behavior

Schema v2–v8 stores live in the same SQLite database (`schema_version: 8` on
current builds). Opening an older v1–v7 data directory migrates it
automatically; an older server binary cannot open newer schemas. Preserve the
entire data directory when upgrading, and use `oxiscope backup <output>` for
online verified snapshots (`VACUUM INTO` + `PRAGMA integrity_check`).

`serve --queue-max-bytes 268435456 --index-delay-ms 10` uses a 256 MiB logical
pending payload budget and a 10 ms indexing interval. `--index-batch-bytes`
controls the per-transaction logical indexing payload budget, from 1 to 4194304
bytes (default 4194304), with a separate maximum of 256 events. An oversized first
event is processed alone so a small budget cannot permanently stall the queue.
This is a tuning option, not a memory ceiling. Smaller batches can reduce writer
blocking while increasing backlog and recovery time at the same indexing delay.
The environment variables `OXISCOPE_QUEUE_MAX_BYTES`, `OXISCOPE_INDEX_DELAY_MS`
and `OXISCOPE_INDEX_BATCH_BYTES` work with explicit `serve` or no subcommand.
`--index-catch-up true` or `OXISCOPE_INDEX_CATCH_UP=true` enables immediate
subsequent indexing after nonempty batches (default `false`). Incoming receipt
work is checked between batches; an empty batch restores `--index-delay-ms`,
and indexing failures retain their retry backoff. Initial startup still waits
the configured indexing interval. A slow SQLite transaction can still delay
receipts; this option provides no hard acknowledgment-latency guarantee.
Increasing the queue budget requires additional disk headroom for SQLite/WAL,
indexes and retained events. The limit does not cap total filesystem consumption.
Watch authenticated `/api/v1/queue` pending bytes, oldest receipt time and indexing
errors. The local `queue` CLI reads persisted counts even when HTTP is stopped.

HTTP200 confirms a committed inbox receipt; event/issue queries are eventually
consistent. Graceful shutdown finishes already admitted writer work and leaves
unindexed receipts durable for startup replay. Forced termination recovery is
covered by `cargo xtask burst`; power-loss/hardware-loss behavior is not validated.
Capacity exhaustion is a503 with Retry-After, not silently discarded telemetry.
Clients need persistent local spooling/retries to cover responses they never
receive, admission rejection and server/network downtime.

## Constrained Firecracker capacity lab

Use neutral target names in public artifacts, such as `firecracker-linux-x86_64`,
and role-based SSH examples such as `benchmark-host`. Do not include personal
device names, usernames, home-directory paths, or actual private-network addresses.
Record CPU model, architecture, resource limits and storage characteristics when
they explain a measurement. Set `OXISCOPE_LAB_HOST` locally to the actual SSH alias;
that local value does not belong in committed reports, examples or PR descriptions.

`tests/capacity/firecracker/` contains the configuration and guest scripts used
for the Linux x86_64 Firecracker experiment: one vCPU, 256 MiB guest RAM, no swap, a separate
2 GiB ext4 data drive, and Firecracker `Writeback` block devices. The initial
queue budget is 64 MiB and indexing runs every 10 ms during ingestion. This is
an experimental target, not a published capacity guarantee.

The Linux-only helper requires Firecracker/KVM, sudo, jq, e2fsprogs, OpenSSH,
and a prepared Ubuntu rootfs containing bash, openssh-server, iproute2, procps,
coreutils, mount, and the shared libraries required by the release binary.
The measured base was Ubuntu 24.04. Packages were installed into a copied
rootfs with service startup disabled; no existing runner service was started.
The helper intentionally does not download images or install host packages.

```sh
# Run on the Linux host; use unused paths and subnet 172.30.247.0/30.
lab=tests/capacity/firecracker/lab.sh
work=/var/tmp/oxiscope-capacity-example
"$lab" prepare "$work" /path/to/prepared-rootfs.ext4 /path/to/vmlinux /path/to/oxiscope
"$lab" boot "$work"
ssh -i "$work/id_ed25519" -o UserKnownHostsFile="$work/known_hosts" root@172.30.247.2
# Inside the guest, synchronize UTC with the host before measurements:
date -u -s @HOST_EPOCH_SECONDS
oxiscope-lab-service start
nohup oxiscope-lab-monitor >/run/monitor.log 2>&1 </dev/null &
# Capture credentials privately; do not commit or publish this output.
oxiscope --data-dir /data/oxiscope config
```

Use `oxiscope-lab-service stop`, `start [index-delay-ms] [index-batch-bytes] [index-catch-up]`, `kill`, and `status`
inside the guest for server lifecycle and persisted queue inspection. The
monitor records service RSS, guest available RAM, filesystem free space and
allocated data-directory bytes every two seconds in `/run/oxiscope-metrics.csv`.
It stops the service when free data space falls below 256 MiB; this is a coarse
experimental guard, not a production disk quota. Capture metrics before stopping
the VM because `/run` is temporary. After collecting results, stop the guest
service, exit SSH, then run `"$lab" stop "$work"` on the host. Disk images and
private keys remain in the private work directory for explicit later removal.
Do not publish the database, keys, or server log without inspecting credentials.

The helper refuses an existing work directory or tap, copies the source rootfs,
uses a custom minimal init, and only creates the `oxilab0` host-only tap. It does
not change host forwarding, NAT, firewall rules, or existing runner services.
Only one lab using this fixed subnet/tap may run per host. Confirm the subnet is
unused first. The measured configuration contains example asset paths; the helper
rewrites them under the selected work directory.

For a client on another machine, forward the guest port through the host:

```sh
ssh -N -L 18080:172.30.247.2:8080 benchmark-host
```

This path includes SSH/Tailscale overhead and multiplexing; report it with the
results, and do not treat measured latency as pure server latency. Record client
schedule misses separately from HTTP rejection and ambiguous delivery. Keep
indexing enabled for sustained tests and observe whether backlog grows.

The 256 MiB budget limits guest RAM, not the entire host footprint: Firecracker
threads, host filesystem cache, SSH transport and other host workloads consume
additional resources. The measured host used encrypted NVMe-backed btrfs; the
data image was created with NOCOW before writes to disable compression. Guest
ext4, host btrfs, encryption, and flush latency all affect results. The host was
shared and no fixed IOPS quota or CPU affinity was applied. A minimal init also
has lower overhead than a general-purpose VM running systemd and background
services. Keep these conditions attached to any performance claim.

### HTTP and TLS proxy comparisons

The optional lab fixtures `nginx.conf`, `Caddyfile`, `guest-proxy.sh`, and
`test-certificates.sh` compare direct HTTP with Nginx HTTP/TLS and Caddy HTTP/TLS.
Install Nginx, Caddy and OpenSSL in the **copied** Ubuntu rootfs while the VM is
off, keeping `/usr/sbin/policy-rc.d` set to exit 101. Do not mount an image that
Firecracker is using. The measured packages were Ubuntu Nginx 1.24.0, Caddy
2.6.2 and OpenSSL 3.0.13; these results do not characterize every newer release.

Copy the proxy configs into `/etc/oxiscope-lab/`, install `guest-proxy.sh` as
`/usr/local/bin/oxiscope-lab-proxy`, and generate private test certificates with:

```sh
# Inside the prepared guest (or chroot with the script installed):
test-certificates.sh /etc/oxiscope-lab/tls
nginx -t -c /etc/oxiscope-lab/nginx.conf
caddy validate --config /etc/oxiscope-lab/Caddyfile --adapter caddyfile
```

The shared RSA-2048 leaf certificate is signed by an isolated seven-day test CA
and includes `localhost` and `127.0.0.1`. Supply only `ca.crt` explicitly to the
benchmark client. Never install this CA in global trust or publish its private
key. Both proxies use the same certificate and HTTP/1.1; HTTP/2 and HTTP/3 are
separate experiments. Direct TLS is not provided by the current API server.

| Case | Guest port | Active extra process |
| --- | --- | --- |
| Direct HTTP | 8080 | None |
| Nginx HTTP / TLS | 8081 / 8443 | Nginx master and one worker |
| Caddy HTTP / TLS | 8082 / 8444 | Caddy |

`oxiscope-lab-proxy direct`, `nginx`, or `caddy` stops the previous lab proxy and
starts only the selected one. The proxy and Oxiscope share the same guest CPU
and RAM budget. HTTP access logging is disabled. Nginx request/response buffering
and upstream retries are disabled; Caddy uses its default unbuffered request
path with zero retry duration. Both forward upstream errors and Retry-After,
cap request bodies at 1 MiB, use 120-second idle timeouts and retain up to 64
idle upstream connections. Nginx's request reuse limit is raised to 100,000 to
avoid its default reconnection threshold during the comparison. Proxy process
open-file limits are 4,096. These settings reduce confounders without asserting
that the implementations have identical internal behavior.

For paired runs, preserve the completed ingestion disk image offline and attach
a **new** 2 GiB data image. Create `/data/oxiscope-proxy-benchmark-only` on this new
disk. Only then can `oxiscope-lab-proxy reset` stop the server, remove the new
benchmark database and restart it. Credentials change on every reset; capture
them privately. Never place this marker on a production or evidence volume.

Use the same fresh database, five-second warmup and 30-second measured load for
each case, with the same rate, concurrency, payload, SDK event shape and client
transport. This comparison is a short baseline, not a sustained capacity claim.
Run `oxiscope-lab-proxy snapshot` before and after each measured phase to capture
per-process CPU ticks, RSS, I/O counters and guest CPU/memory/disk counters.
`guest-monitor.sh` adds summed Nginx master/worker RSS and Caddy RSS to its CSV.
Retain raw counters, phase boundaries, client schedule misses and clock offset;
report aggregate proxy memory rather than only the worker or server process.

The client can forward all four proxy ports through the host with additional
SSH `-L` arguments. TLS is then encrypted **inside** SSH, which is useful for a
controlled same-path comparison but does not represent public TLS ingress.
Keep certificate validation enabled and pass the isolated CA explicitly.

Configuration semantics: [Nginx proxy module](https://nginx.org/en/docs/http/ngx_http_proxy_module.html),
[Caddy reverse proxy](https://caddyserver.com/docs/caddyfile/directives/reverse_proxy),
and [Caddy request body limits](https://caddyserver.com/docs/caddyfile/directives/request_body).

Run the matrix from the repository root on the separate client, after building
the release xtask. Forward all five ports through **one** SSH connection for the
comparison, including the direct path:

```sh
ssh -N -L 18080:172.30.247.2:8080 -L 18081:172.30.247.2:8081 \
  -L 18082:172.30.247.2:8082 -L 18443:172.30.247.2:8443 \
  -L 18444:172.30.247.2:8444 benchmark-host
# In another terminal, with the prepared host helper at WORK/guest:
tests/capacity/firecracker/proxy-matrix.sh target/firecracker/proxy
OXISCOPE_LAB_REVERSE=1 OXISCOPE_LAB_SECONDS=15 OXISCOPE_LAB_STRESS_RATE=5000 \
  tests/capacity/firecracker/proxy-matrix.sh target/firecracker/proxy-reverse
node tests/capacity/summarize.mjs target/firecracker/proxy
```

`OXISCOPE_LAB_HOST` and `OXISCOPE_LAB_WORK` select the host and isolated work
directory. The matrix expects WORK/guest to be an SSH wrapper accepting a quoted
guest shell command. It removes its temporary credential JSON on exit, switches
back to direct mode, and retains public reports/counters. Warmup delivery is also
reported: the same offered schedule does not guarantee identical delivered seed
counts if the client misses slots. A stress phase follows the measured phase in
the same database. Resetting the database does not reset host/guest disk caches
or eliminate shared-host noise.

### Choosing a public HTTP entry point

Oxiscope already serves HTTP; a second HTTP server is not inherently required.
Direct HTTP is suitable for loopback, a controlled private network, or behind an
existing ingress that terminates TLS. The current Oxiscope server does not
terminate TLS itself. For a public VPS endpoint, use an HTTPS reverse proxy or
load balancer, bind Oxiscope to loopback, and set its public base URL to the
external HTTPS origin. Adding another proxy behind an existing ingress is optional.

Caddy is a convenient option when automatic certificate acquisition and renewal
matter. Nginx fits existing Nginx deployments and can have a smaller measured
memory footprint; certificate provisioning is a separate configuration choice.
The lab disables automatic HTTPS to share a private test certificate, so its
Caddyfile is a benchmark fixture, not the public deployment default.

Sentry self-hosted recommends a dedicated external load balancer/reverse proxy
for TLS termination, client-IP forwarding and `/_health/` checks. Its Compose
stack already contains an internal Nginx routing event APIs to Relay and other
requests to Web. Those internal routing needs differ from this single-service
POC. Neither reverse-proxy request buffering nor TLS changes Oxiscope's durable
receipt contract: success must still follow the backend inbox commit.

Sources: [Sentry production guidance](https://develop.sentry.dev/self-hosted/),
[Sentry Nginx configuration](https://github.com/getsentry/self-hosted/blob/master/nginx.conf),
[Caddy automatic HTTPS](https://caddyserver.com/docs/automatic-https).

## Web UI (`/ui`) Across Distributions

`oxiscope serve` serves `/ui` in one of two modes, reported in `GET /api/v1/capabilities` (`ui_mode`, `ui_version`, and `ui_info`):

| Distribution | `/ui` Mode | Where assets live | Notes |
| --- | --- | --- | --- |
| `ghcr.io/oxiscope/oxiscope` container image | `bundle` (full **Oxiscope Studio**) | `/usr/share/oxiscope/ui` (`OXISCOPE_UI_DIR`) | Multi-arch (`amd64` / `arm64`), includes interactive Aggregate Trace drill-down and Stack Flamegraph |
| GitHub Release archives (`oxiscope-v*.tar.gz`) | `bundle` (full **Oxiscope Studio**) | `./ui/` next to `oxiscope` binary | Automatically detected via sibling `ui/` directory beside executable |
| Source checkout | `bundle` after `cd apps/oxiscope-app && nsh package --target web` | `apps/oxiscope-app/.nsh/out/Oxiscope` | Automatically detected when started from repo root, or pass `--ui-dir` |
| `cargo install oxiscope` | `embedded` fallback unless `--ui-dir` / `OXISCOPE_UI_DIR` is set | Compiled into binary (`ui.html`) | Displays an **Embedded Fallback UI** banner with instructions to load a Studio bundle |

## Host-Mounted Dashboard Proxy (`Oxiscope::Web` & `@oxiscope/otel`)

Instead of exposing Oxiscope publicly with its own TLS, hostname, and per-user browser tokens, you can keep `oxiscope serve` on a private cluster network and mount the dashboard behind your application's own sign-in:

### Rails / Rack (`oxiscope` / `oxiscope-rails`)

```ruby
# Environment on app host:
#   OXISCOPE_URL=http://oxiscope.internal:8080   # or derived from OXISCOPE_DSN
#   OXISCOPE_API_TOKEN=<api_token>               # stays server-side only

# config/routes.rb (Rails with Devise/warden)
authenticate :user, ->(u) { u.admin? } do
  mount Oxiscope::Web => "/oxiscope"
end
```

### Express / Fastify / Next.js (`@oxiscope/otel`)

```js
// Express / Connect
import { createOxiscopeWebHandler } from "@oxiscope/otel";
app.use("/oxiscope", requireAdmin, createOxiscopeWebHandler());
```

```ts
// Next.js App Router (app/admin/oxiscope/[[...path]]/route.ts)
import { createOxiscopeFetchHandler } from "@oxiscope/otel";
const handler = createOxiscopeFetchHandler({ basePath: "/admin/oxiscope" });
export const GET = withAdminAuth(handler);
```

Security properties of both host proxies:
- Read-only allow-list (`GET /api/v1/*`, `/ui/`, `/ui/*`) by default; `/mcp` and all ingest endpoints (`/api/*/envelope/`, `/v1/traces`, `/v1/logs`, etc.) are blocked.
- `ingest_key` is stripped from `GET /api/v1/projects`.
- `api_token` never leaves the host backend (`proxyAuth: true` hides the token prompt in both Oxiscope Studio and the fallback page).
- Issue status mutations (`Resolve` / `Ignore` / `Reopen`) require explicit `allow_writes: true` / `allowWrites: true` (`OXISCOPE_WEB_ALLOW_WRITES=true`) and enforce `application/json` + same-origin CSRF checks.
- Refuses unmounted `/` execution in production unless explicitly opted in.
