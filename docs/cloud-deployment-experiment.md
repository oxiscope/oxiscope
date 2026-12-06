# Cloud Deployment Experiment & Production Rollout Guide

This note documents a live, reproducible production rehearsal of Oxiscope deployed on Ubuntu 24.04 LTS behind Nginx TLS (`deploy/provision-ubuntu.sh` + `deploy/systemd/oxiscope.service` + `deploy/backup-sqlite.sh`) on Hetzner Cloud Singapore (`sin`, `cpx22`), followed by cost and architecture guidance for running **Rails + Sidekiq on GCP Taiwan (`asia-east1`)** and **Next.js on Vercel**.

All cloud sandboxes used for this experiment were torn down immediately after capturing measurements (`0` remaining servers, ephemeral SSH keys removed), and no IPs, tokens, or DSNs are recorded in this repository.

## 1. Hetzner Singapore (`sin`, `cpx22`) Live WAN HTTPS Experiment

### Infrastructure & Deployment Stack

- **VM**: Hetzner Cloud `cpx22` in Singapore (`sin`) — 2 vCPU (`AMD EPYC-Genoa`), 4 GB RAM, 75 GB root volume (`$30.99/mo`, `$0.0497/hr`, 1 TB outbound traffic included).
- **OS**: Ubuntu 24.04 LTS (`Linux 6.8.0-151-generic x86_64`, `glibc 2.39`).
- **Provisioning**: Single command on a fresh VM via [deploy/provision-ubuntu.sh](file:///Volumes/DevSSD/oxiscope/oxiscope/deploy/provision-ubuntu.sh):
  - Installs `nginx`, `sqlite3`, `openssl`, `ufw`, `curl`.
  - Runs [deploy/systemd/oxiscope.service](file:///Volumes/DevSSD/oxiscope/oxiscope/deploy/systemd/oxiscope.service) on `127.0.0.1:8080` with `DynamicUser=yes`, `StateDirectory=oxiscope`, `LimitNOFILE=65536`, `--http-slots 128`, `--decode-slots 32`.
  - Configures [deploy/nginx/oxiscope.conf.template](file:///Volumes/DevSSD/oxiscope/oxiscope/deploy/nginx/oxiscope.conf.template) with TLS 1.2/1.3, HTTP/1.1 upstream `keepalive 64`, `keepalive_requests 100000`, `proxy_request_buffering off`, `proxy_buffering off`, and `access_log off`.
  - Installs [deploy/backup-sqlite.sh](file:///Volumes/DevSSD/oxiscope/oxiscope/deploy/backup-sqlite.sh) at `/usr/local/bin/oxiscope-backup` with daily `/etc/cron.d/oxiscope-backup`.
- **Network Baseline (`flagship` -> Hetzner `sin`)**:
  - ICMP RTT (4 packets, 0% loss): `min = 212.975 ms`, `avg = 213.221 ms`, `max = 213.542 ms`, `mdev = 0.205 ms`.
  - Cold HTTPS handshake + health probe: `connect = 0.221s`, `tls = 0.448s`, `ttfb = 0.669s`.

### WAN HTTPS Benchmark Results (`xtask apm-bench --ca-cert`)

Open-loop full-stack Rails + Next.js tunnel + OTLP workload over public WAN TLS (every `200 OK` receipt verified against `/api/v1/apm/endpoints` and `/api/v1/queue` indexed counts):

| Scenario | Monthly Eq. | Rate / Concurrency | Scheduled | Acked (Tx / Err) | HTTP 429 / 503 | Client Misses | Ack Latency (p50 / p95 / p99) | Read Latency (p50 / err) | Reconciliation | Report |
|---|---:|---|---:|---|---|---:|---|---|---|---|
| **1x Baseline** | 130M req/mo | `50 RPS × 20s`, `c=128` | `1,000` | `1,000` (`998` / `2`) | `0 / 0` | `0` | `224.0 / 235.2 / 605.2 ms` | `219.0 ms / 0` | `tx_match=true`, `error_match=true` | [wan-1x-50rps.json](file:///Volumes/DevSSD/oxiscope/oxiscope/tests/capacity/results/hetzner-sin-cpx22-wan/wan-1x-50rps.json) |
| **10x Load** | 1.3B req/mo | `500 RPS × 20s`, `c=512` | `10,000` | `10,000` (`9,980` / `20`) | `0 / 0` | `0` | `222.9 / 267.6 / 649.2 ms` | `219.7 ms / 0` | `tx_match=true`, `error_match=true` | [wan-10x-500rps.json](file:///Volumes/DevSSD/oxiscope/oxiscope/tests/capacity/results/hetzner-sin-cpx22-wan/wan-10x-500rps.json) |

Key observations from the WAN benchmark:

1. **Near-Zero Server Latency Overhead**: Against a `213.2 ms` raw WAN RTT, HTTPS `p50` ack latency was `224.0 ms` at `50 RPS` (`+10.8 ms`) and `222.9 ms` at `500 RPS` (`+9.7 ms`), showing Nginx TLS termination + keepalive absorbed WAN round trips cleanly while loopback ingest took `< 10 ms`.
2. **Client Concurrency vs. Little's Law on High-RTT WAN**: An intermediate `500 RPS` run with `--concurrency 256` experienced `76` client-side semaphore misses (`0` server `429`/`503`) because `500 RPS × 0.213s RTT ≈ 107` mean in-flight sockets leaves tighter burst headroom over trans-Pacific links; raising client `--concurrency 512` reduced misses to `0`. Notice also that `Nginx` absorbs WAN connection concurrency before handing off `<1 ms` requests to `127.0.0.1:8080`, so default server `--http-slots 128` handled `500 RPS` with zero backpressure.
3. **Tiny Server Footprint**: After `10,000` WAN requests (`31.14 MiB` wire / `59.68 MiB` decoded), `oxiscope` held **`VmHWM = 17,072 kB` (~`16.7 MiB`)** and **`VmRSS = 17,060 kB`** across `5–11` threads. SQLite storage totaled `4.9 MiB` (`844 KiB` DB + `4.1 MiB` WAL).
4. **Online Backup & Remote Agent CLI Verification**:
   - Running `/usr/local/bin/oxiscope-backup` via SQLite `.backup` + `PRAGMA integrity_check` + `gzip` + `sha256sum` succeeded cleanly (`360,786` bytes compressed for ~10.9k transactions + 20 errors).
   - Running macOS `oxi` against the public TLS endpoint via `--ca-cert` verified `auth login`, `healthcheck`, `status`, `logs send`, `logs patterns --level warn+ --format md`, and `diagnose --format md` cleanly.

---

## 2. Production Topology Recommendation: GCP Taiwan (`asia-east1`) + Vercel

While Hetzner `sin` (`cpx22`, `$30.99/mo`) is cost-effective for standalone workloads, your production **Rails + Sidekiq workers already run in GCP Taiwan (`asia-east1`)** and your frontend runs on **Vercel**.

### Cost & Latency Comparison (`130M req/mo` Baseline -> `1.3B req/mo` 10x)

Assuming ~`3.11 KiB/req` compressed wire payload (measured directly in `wan-1x-50rps.json`: `3.11 MiB / 1,000 req`), `130M req/mo` pushes **`~395 GB/mo`** (`~3.95 TB/mo` at 10x) from Rails + Sidekiq into Oxiscope:

| Deployment Option | Compute Est. (monthly) | Cross-Cloud Network Egress from GCP `asia-east1` | Network RTT (Rails -> Oxiscope) | Total Monthly Est. (`1x` / `10x`) | Verdict |
|---|---:|---:|---:|---:|---|
| **Hetzner `sin` (`cpx22`)** | `$30.99` | **GCP Internet Egress `$0.12/GB`**: `~$47/mo` (`1x`) / `~$474/mo` (`10x`) | `~35–50 ms` WAN + TLS | **`~$78` / `~$505`** | Egress dominates cost at scale |
| **GCP `asia-east1` Same-Zone (`e2-medium` + 30GB PD-SSD)** | `~$29–$32` | **`$0/GB`** (Same-Zone Internal VPC IP) | **`< 1 ms`** VPC | **`~$32` / `~$32`** | **Best TCO & latency**; `e2-medium` (2 vCPU / 4 GB) handles 10x+ |
| **GCP `asia-east1` (`c4d-standard-2` / `n2d-standard-2` + 50GB PD-SSD)** | `~$60–$85` | **`$0/GB`** (Same-Zone Internal VPC IP) | **`< 1 ms`** VPC | **`~$65–$90`** | Dedicated-core headroom toward `50x–100x` |
| *Hosted Sentry SaaS (reference)* | Tiered seats + events | Included on your egress too | Public WAN | Hundreds to `$2,000+` | Replacing this pays back immediately |

> [!IMPORTANT]
> Keeping Oxiscope in the **exact same GCP zone** (`asia-east1-a`/`b`/`c`) as your Rails + Sidekiq nodes eliminates GCP's `$0.12/GB` Internet Egress charge completely for backend telemetry, saving `~$47/mo` at `1x` and `~$474/mo` at `10x` while dropping backend telemetry RTT from WAN tens-of-ms to sub-millisecond VPC.

### Recommended GCP Taiwan + Vercel Rollout

1. **Provision a Same-Zone Ubuntu 24.04 GCE VM (`asia-east1`)**:
   ```bash
   gcloud compute instances create oxiscope-prod \
     --zone=asia-east1-b \
     --machine-type=e2-medium \
     --image-family=ubuntu-2404-lts-amd64 \
     --image-project=ubuntu-os-cloud \
     --boot-disk-type=pd-ssd \
     --boot-disk-size=50GB \
     --tags=oxiscope-https
   ```
   - Point DNS `oxi.yourdomain.com` to the VM's external static IP for Vercel & `oxi` CLI access.
   - Allow TCP `80`/`443` from Internet (for Let's Encrypt ACME + Vercel `/monitoring` + developer `oxi` CLI) OR restrict `80`/`443` + allow internal VPC subnet for Rails/Sidekiq direct internal HTTPS/HTTP.

2. **Bootstrap with the Reusable Deployment Kit**:
   Copy the Linux release binary (`oxiscope`) and `deploy/` onto the VM and run:
   ```bash
   sudo /root/deploy/provision-ubuntu.sh \
     --binary /tmp/oxiscope \
     --domain oxi.yourdomain.com \
     --letsencrypt-email ops@yourdomain.com
   ```
   This enables `oxiscope.service`, obtains and renews a trusted TLS certificate via Certbot, configures Nginx streaming/keepalive proxying, enables UFW, and schedules daily online `.sqlite.gz` backups at `/var/backups/oxiscope/`.

3. **Connect Rails + Sidekiq (GCP Same-Zone)**:
   - Use the internal VPC IP (e.g., via internal DNS `oxi-internal.yourdomain.com` or VPC firewall rule to internal port `8080`/Nginx TLS) so telemetry stays `$0/GB` egress inside GCP `asia-east1`.
   - Point `SENTRY_DSN` in Rails + Sidekiq directly to your Oxiscope project DSN ([examples/rails_sidekiq](file:///Volumes/DevSSD/oxiscope/oxiscope/examples/rails_sidekiq)).

4. **Connect Next.js on Vercel**:
   - Enable `tunnelRoute: "/monitoring"` in Next.js (`@sentry/nextjs`) forwarding to `https://oxi.yourdomain.com/api/tunnel` with `SENTRY_DSN=https://<ingest_key>@oxi.yourdomain.com/1` ([examples/nextjs_fullstack](file:///Volumes/DevSSD/oxiscope/oxiscope/examples/nextjs_fullstack)). Browser traffic pays Hetzner/GCP ingress (`$0` on GCP).

5. **Operate with `oxi` CLI & Backups**:
   - Store `/var/backups/oxiscope/*.sqlite.gz` off-host nightly via `gsutil rsync` / `rclone` to a `asia-east1` GCS Coldline/Nearline bucket (`~$0.01/GB-mo`).
   - Connect locally or from CI agents with `oxi auth login --url https://oxi.yourdomain.com --token <api_token>` (no `--ca-cert` required when Let's Encrypt is active) and run `oxi diagnose --format md` or `oxi logs patterns --level warn+`.
