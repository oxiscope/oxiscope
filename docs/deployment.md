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
| Kubernetes | `deploy/kubernetes/oxiscope.yaml` | Single replica + PVC + Recreate; not deployed |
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
and packaged by `python3 scripts/package.py aarch64-apple-darwin`.

## Configuration

CLI flags take precedence over environment variables. No config file or external
service is required. `oxiscope --help` lists commands.

| Flag | Environment | Default |
|---|---|---|
| `--data-dir` | `OXISCOPE_DATA_DIR` | `oxiscope-data` relative to working directory |
| `--host` | `OXISCOPE_HOST` | `127.0.0.1` |
| `--port` | `PORT` | `8080` |
| `--base-url` | `OXISCOPE_BASE_URL` | `http://127.0.0.1:<port>` for generated DSN |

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
put the HTTP API behind TLS and operational request/disk quotas. The POC has
bounded concurrent requests and body sizes, but no per-project rate quota or
automatic disk retention. Unsupported items are counted in the ingestion response
and discarded; SDKs may not display that response body. Disable unneeded SDK signals.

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

Stop the server and all CLI/MCP processes, then back up the **whole data directory**,
including any SQLite WAL files. Restore the whole directory before restarting.
Do not copy just a live `.sqlite` file. Backups include credentials and raw SDK
payloads. There is no backup command, automatic retention, token rotation or PII
scrubber yet. Future schema versions are rejected rather than opened blindly.

Cloud Run's writable filesystem is ephemeral, so setting `max-instances=1` does
not make SQLite durable. Putting SQLite WAL on an object-storage FUSE mount is
not a supported substitute. Supporting that platform properly requires another
store, not just another deploy script.

References reviewed 2026-10-15:

- [oximg deployment targets](https://github.com/oximg/oximg/blob/main/docs/deploy-targets.md)
- [Cloud Run container filesystem contract](https://docs.cloud.google.com/run/docs/container-contract#file_system)
- [Cloudflare container architecture](https://developers.cloudflare.com/containers/concepts/architecture/)
