# GKE (`asia-east1`) Production Rollout Runbook

This directory contains ready-to-apply Kubernetes manifests tailored for running a single-writer Oxiscope collector inside an `asia-east1` GKE cluster alongside Rails + Sidekiq.

## 1. Build & Push Container Image

From the Oxiscope repository root:

```bash
export PROJECT_ID=<gcp-project-id>
export IMAGE_TAG=$(git rev-parse --short HEAD)
export IMAGE="asia-east1-docker.pkg.dev/${PROJECT_ID}/containers/oxiscope:${IMAGE_TAG}"

docker buildx build --platform linux/amd64 -t "$IMAGE" --push .
```

The runtime image (`Dockerfile`) includes `ca-certificates` so outbound TLS for `--forward-errors-dsn` (mirroring to Sentry.io) and `--alert-webhook-url` (Sentry-compatible webhook receivers) verifies public roots cleanly.

## 2. Configure Secrets & Manifest Placeholders

Replace `PROJECT_ID` and `IMAGE_TAG` in `service-account.yml` and `deployment.yml` (and set `OXISCOPE_BACKUP_GCS_BUCKET` in `deployment.yml` to an `asia-east1` GCS bucket granted `roles/storage.objectAdmin` to the Workload Identity SA).

Create the optional runtime secret before starting if enabling error forwarding or HMAC-signed Sentry-compatible webhooks:

```bash
kubectl create secret generic oxiscope-secrets \
  --from-literal=OXISCOPE_FORWARD_ERRORS_DSN="https://<old_key>@o0.ingest.sentry.io/<project_id>" \
  --from-literal=OXISCOPE_ALERT_WEBHOOK_URL="https://<worker-url>/webhooks/sentry" \
  --from-literal=OXISCOPE_ALERT_WEBHOOK_SECRET="<webhook-signing-secret>"
```

## 3. Apply Manifests in Order

```bash
kubectl apply -f pvc.yml
kubectl apply -f service-account.yml
kubectl apply -f deployment.yml -f service.yml
kubectl apply -f policies.yml
kubectl apply -f httproute.yml
kubectl rollout status deployment/oxiscope
```

Retrieve the auto-generated project credentials and create dedicated projects (kept private):

```bash
kubectl exec deployment/oxiscope -c oxiscope -- oxiscope --data-dir /data config
```

Because Rails + Sidekiq run in the same cluster, rewrite the DSN origin to the internal ClusterIP service (`$0/GB` egress, `<1 ms` RTT):

```text
http://<ingest_key>@oxiscope.default.svc.cluster.local:8080/<project_id>
```

And trigger a verified online backup manually at any time (via `VACUUM INTO` + `PRAGMA integrity_check`):

```bash
kubectl exec deployment/oxiscope -c oxiscope -- oxiscope --data-dir /data backup /tmp/manual-snap.sqlite
```

## 4. In-Cluster Capacity Verification

Verify `pd-ssd` write headroom inside the cluster before pointing production traffic at it:

```bash
cargo xtask apm-bench --dsn "http://<ingest_key>@127.0.0.1:8080/<project_id>" --rate 200 --duration 60s
```

## 5. Connect Rails + Sidekiq & Deploy Notifications

1. Add `oxiscope-rails` (`gem "oxiscope-rails"`) to your Rails `Gemfile` and point `SENTRY_DSN` (or `OTEL_EXPORTER_OTLP_ENDPOINT`) at the internal ClusterIP service.
2. Raise `SENTRY_TRACES_SAMPLE_RATE` (for example `0.05`) and enable background job tracing in `config/initializers/sentry.rb`.
3. After your deployment pipeline succeeds, notify the Oxiscope deploy timeline:
   ```bash
   curl -sfS -X POST "https://oxi.example.com/api/v1/deploys" \
     -H "X-Oxiscope-Key: ${OXISCOPE_INGEST_KEY}" \
     -H "Content-Type: application/json" \
     -d "{\"environment\":\"production\",\"release\":\"${RELEASE:-web@${COMMIT_SHA}}\",\"git_sha\":\"${COMMIT_SHA}\"}"
   ```
4. Connect `oxi` CLI and MCP agents from your workstation:
   ```bash
   oxi auth login --url https://oxi.example.com --token <api_token> --project <project_id>
   oxi diagnose --format md
   ```
