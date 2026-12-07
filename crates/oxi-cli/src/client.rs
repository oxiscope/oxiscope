//! Dual-mode execution backend (`Backend::Local` SQLite vs `Backend::Remote` HTTP API).

use crate::profile::{load_profiles, normalize_server_url};
use anyhow::{Context, Result};
use oxi_catalog::{
    IssueListQuery, Store,
    apm::{
        AggregateTraceOptions, DeployListQuery, EndpointDetailQuery, EndpointListQuery,
        LatencyTrendsQuery, RecordDeployInput, TraceNodeDetailQuery,
    },
    logs::{DiagnoseQuery, LogListQuery, LogPatternQuery, LogStatsQuery},
};
use oxi_ingest::logs::ExtractedLog;
use reqwest::StatusCode;
use serde_json::{Value, json};
use std::{
    path::{Path, PathBuf},
    time::Duration,
};

#[derive(Debug)]
pub struct CliError {
    pub code: &'static str,
    pub message: String,
}

impl CliError {
    pub fn new(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }
}

impl std::fmt::Display for CliError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for CliError {}

#[derive(Clone, Debug)]
pub enum Backend {
    Local {
        data_dir: PathBuf,
    },
    Remote {
        url: String,
        token: String,
        profile_name: Option<String>,
        ca_cert: Option<String>,
        client: reqwest::Client,
    },
}

pub fn resolve_backend(
    data_dir: Option<&Path>,
    url: Option<&str>,
    token: Option<&str>,
    profile: Option<&str>,
    ca_cert: Option<&Path>,
) -> Result<Backend> {
    if let Some(raw_url) = url.filter(|s| !s.trim().is_empty()) {
        let base = normalize_server_url(raw_url)?;
        let token_opt = token
            .filter(|s| !s.trim().is_empty())
            .map(|s| s.trim().to_owned());
        let matched_profile = if token_opt.is_none() || ca_cert.is_none() {
            load_profiles()?
                .profiles
                .into_values()
                .find(|p| p.url == base)
        } else {
            None
        };
        let tok = if let Some(t) = token_opt {
            t
        } else {
            matched_profile
                .as_ref()
                .map(|p| p.token.clone())
                .ok_or_else(|| {
                    CliError::new(
                        "missing_credentials",
                        "remote --url requires --token (or OXISCOPE_API_TOKEN) or a logged-in profile for that URL",
                    )
                })?
        };
        let effective_ca = ca_cert
            .map(PathBuf::from)
            .or_else(|| matched_profile.and_then(|p| p.ca_cert).map(PathBuf::from));
        let client = build_http_client(&base, effective_ca.as_deref())?;
        return Ok(Backend::Remote {
            url: base,
            token: tok,
            profile_name: None,
            ca_cert: effective_ca.map(|p| p.display().to_string()),
            client,
        });
    }

    if let Some(prof_name) = profile.filter(|s| !s.trim().is_empty()) {
        let store = load_profiles()?;
        let prof = store.profiles.get(prof_name).ok_or_else(|| {
            CliError::new(
                "profile_not_found",
                format!("profile '{prof_name}' not found; run `oxi auth login` first"),
            )
        })?;
        let effective_ca = ca_cert
            .map(PathBuf::from)
            .or_else(|| prof.ca_cert.as_deref().map(PathBuf::from));
        let client = build_http_client(&prof.url, effective_ca.as_deref())?;
        return Ok(Backend::Remote {
            url: prof.url.clone(),
            token: token
                .filter(|s| !s.trim().is_empty())
                .unwrap_or(&prof.token)
                .to_owned(),
            profile_name: Some(prof_name.to_owned()),
            ca_cert: effective_ca.map(|p| p.display().to_string()),
            client,
        });
    }

    if let Some(explicit_dir) = data_dir {
        return Ok(Backend::Local {
            data_dir: explicit_dir.to_path_buf(),
        });
    }

    let default_dir = PathBuf::from("oxiscope-data");
    if default_dir.join("oxiscope.sqlite").is_file() {
        return Ok(Backend::Local {
            data_dir: default_dir,
        });
    }

    if let Ok(store) = load_profiles()
        && let Some(prof) = store.profiles.get(&store.active)
    {
        let effective_ca = ca_cert
            .map(PathBuf::from)
            .or_else(|| prof.ca_cert.as_deref().map(PathBuf::from));
        let client = build_http_client(&prof.url, effective_ca.as_deref())?;
        return Ok(Backend::Remote {
            url: prof.url.clone(),
            token: token
                .filter(|s| !s.trim().is_empty())
                .unwrap_or(&prof.token)
                .to_owned(),
            profile_name: Some(store.active),
            ca_cert: effective_ca.map(|p| p.display().to_string()),
            client,
        });
    }

    Ok(Backend::Local {
        data_dir: default_dir,
    })
}

pub fn build_http_client(base_url: &str, ca_cert: Option<&Path>) -> Result<reqwest::Client> {
    let mut builder = reqwest::Client::builder().timeout(Duration::from_secs(15));
    if let Some(ca_path) = ca_cert {
        anyhow::ensure!(
            base_url.trim_start().starts_with("https://"),
            "--ca-cert requires an https:// --url"
        );
        let pem = std::fs::read(ca_path)
            .with_context(|| format!("read CA cert {}", ca_path.display()))?;
        let certs = reqwest::Certificate::from_pem_bundle(&pem)
            .with_context(|| format!("parse CA cert bundle {}", ca_path.display()))?;
        anyhow::ensure!(
            !certs.is_empty(),
            "CA cert bundle {} contains no certificates",
            ca_path.display()
        );
        for cert in certs {
            builder = builder.add_root_certificate(cert);
        }
    }
    builder.build().context("init http client")
}

impl Backend {
    pub fn mode_label(&self) -> &'static str {
        match self {
            Backend::Local { .. } => "local",
            Backend::Remote { .. } => "remote",
        }
    }

    pub fn open_local_store(&self, require_initialized: bool) -> Result<Store> {
        let Backend::Local { data_dir } = self else {
            return Err(CliError::new(
                "local_only_command",
                "this command requires local --data-dir access",
            )
            .into());
        };
        if require_initialized && !data_dir.join("oxiscope.sqlite").is_file() {
            return Err(CliError::new(
                "storage_not_initialized",
                "storage does not exist; run config or serve with this data directory first",
            )
            .into());
        }
        Store::open(data_dir)
    }

    async fn http_get(&self, path: &str, params: &[(&str, String)]) -> Result<Value> {
        let Backend::Remote {
            url, token, client, ..
        } = self
        else {
            unreachable!();
        };
        let mut req_url = reqwest::Url::parse(&format!("{url}{path}"))?;
        {
            let mut pairs = req_url.query_pairs_mut();
            for (k, v) in params {
                pairs.append_pair(k, v);
            }
        }
        let resp = client.get(req_url).bearer_auth(token).send().await?;
        decode_http_response(resp, None).await
    }

    async fn http_post_json(&self, path: &str, body: &Value) -> Result<Value> {
        let Backend::Remote {
            url, token, client, ..
        } = self
        else {
            unreachable!();
        };
        let resp = client
            .post(format!("{url}{path}"))
            .bearer_auth(token)
            .header("content-type", "application/json")
            .body(serde_json::to_vec(body)?)
            .send()
            .await?;
        decode_http_response(resp, None).await
    }

    async fn http_patch_json(&self, path: &str, body: &Value) -> Result<Value> {
        let Backend::Remote {
            url, token, client, ..
        } = self
        else {
            unreachable!();
        };
        let resp = client
            .patch(format!("{url}{path}"))
            .bearer_auth(token)
            .header("content-type", "application/json")
            .body(serde_json::to_vec(body)?)
            .send()
            .await?;
        decode_http_response(resp, Some(("not_found", "resource not found"))).await
    }

    pub async fn status(&self) -> Result<Value> {
        match self {
            Backend::Local { data_dir } => {
                let store = self.open_local_store(true)?;
                let queue = store.queue_stats()?;
                let projects = store.projects()?;
                Ok(json!({
                    "mode": "local",
                    "data_dir": data_dir,
                    "schema_version": 9,
                    "queue": queue,
                    "projects": projects,
                }))
            }
            Backend::Remote {
                url, profile_name, ..
            } => {
                let caps = self.http_get("/api/v1/capabilities", &[]).await?;
                let queue = self.http_get("/api/v1/queue", &[]).await?;
                let projects = self.http_get("/api/v1/projects", &[]).await?;
                Ok(json!({
                    "mode": "remote",
                    "url": url,
                    "profile": profile_name,
                    "capabilities": caps,
                    "queue": queue,
                    "projects": projects["items"],
                }))
            }
        }
    }

    pub async fn projects(&self) -> Result<Value> {
        match self {
            Backend::Local { .. } => {
                let store = self.open_local_store(true)?;
                Ok(json!({"items": store.projects()?}))
            }
            Backend::Remote { .. } => self.http_get("/api/v1/projects", &[]).await,
        }
    }

    pub async fn create_project(
        &self,
        slug: &str,
        name: &str,
        endpoint_naming: Option<&str>,
        base_url: Option<&str>,
        port: u16,
    ) -> Result<Value> {
        match self {
            Backend::Local { .. } => {
                let mut store = self.open_local_store(false)?;
                let project = store.create_project_with_naming(slug, name, endpoint_naming)?;
                let dsn = format_dsn(base_url, port, &project.ingest_key, project.id)?;
                Ok(json!({ "project": project, "dsn": dsn }))
            }
            Backend::Remote { url, .. } => {
                let mut payload =
                    json!({ "slug": slug, "name": name, "base_url": base_url.unwrap_or(url) });
                if let Some(en) = endpoint_naming {
                    payload["endpoint_naming"] = json!(en);
                }
                self.http_post_json("/api/v1/projects", &payload).await
            }
        }
    }

    pub async fn update_project(
        &self,
        id_or_slug: &str,
        name: Option<&str>,
        endpoint_naming: Option<&str>,
    ) -> Result<Value> {
        match self {
            Backend::Local { .. } => {
                let mut store = self.open_local_store(false)?;
                let project = store
                    .update_project(id_or_slug, name, endpoint_naming)?
                    .ok_or_else(|| CliError::new("not_found", "project not found"))?;
                Ok(json!({ "project": project }))
            }
            Backend::Remote { .. } => {
                let mut payload = json!({});
                if let Some(n) = name {
                    payload["name"] = json!(n);
                }
                if let Some(en) = endpoint_naming {
                    payload["endpoint_naming"] = json!(en);
                }
                self.http_patch_json(&format!("/api/v1/projects/{id_or_slug}"), &payload)
                    .await
            }
        }
    }

    pub async fn queue(&self) -> Result<Value> {
        match self {
            Backend::Local { .. } => self.open_local_store(true)?.queue_stats(),
            Backend::Remote { .. } => self.http_get("/api/v1/queue", &[]).await,
        }
    }

    pub async fn issues(&self, q: &IssueListQuery) -> Result<Value> {
        match self {
            Backend::Local { .. } => self.open_local_store(true)?.issues_filtered(q),
            Backend::Remote { .. } => {
                let mut params = vec![
                    ("limit", q.limit.to_string()),
                    ("offset", q.offset.to_string()),
                ];
                if let Some(pid) = q.project_id {
                    params.push(("project_id", pid.to_string()));
                }
                if let Some(st) = &q.status {
                    params.push(("status", st.clone()));
                }
                if let Some(cat) = &q.category {
                    params.push(("category", cat.clone()));
                }
                self.http_get("/api/v1/issues", &params).await
            }
        }
    }

    pub async fn issue_context(&self, id: &str) -> Result<Value> {
        match self {
            Backend::Local { .. } => self
                .open_local_store(true)?
                .issue_context(id)?
                .ok_or_else(|| CliError::new("issue_not_found", "issue not found").into()),
            Backend::Remote {
                url, token, client, ..
            } => {
                let resp = client
                    .get(format!("{url}/api/v1/issues/{id}/context"))
                    .bearer_auth(token)
                    .send()
                    .await?;
                decode_http_response(resp, Some(("issue_not_found", "issue not found"))).await
            }
        }
    }

    pub async fn issue_get(&self, id: &str) -> Result<Value> {
        match self {
            Backend::Local { .. } => self
                .open_local_store(true)?
                .issue(id)?
                .ok_or_else(|| CliError::new("issue_not_found", "issue not found").into()),
            Backend::Remote {
                url, token, client, ..
            } => {
                let resp = client
                    .get(format!("{url}/api/v1/issues/{id}"))
                    .bearer_auth(token)
                    .send()
                    .await?;
                decode_http_response(resp, Some(("issue_not_found", "issue not found"))).await
            }
        }
    }

    pub async fn issue_set_status(&self, id: &str, status: &str) -> Result<Value> {
        match self {
            Backend::Local { .. } => self
                .open_local_store(true)?
                .update_issue_status(id, status)?
                .ok_or_else(|| CliError::new("issue_not_found", "issue not found").into()),
            Backend::Remote {
                url, token, client, ..
            } => {
                let resp = client
                    .post(format!("{url}/api/v1/issues/{id}/status"))
                    .bearer_auth(token)
                    .header("content-type", "application/json")
                    .body(serde_json::to_vec(&json!({ "status": status }))?)
                    .send()
                    .await?;
                decode_http_response(resp, Some(("issue_not_found", "issue not found"))).await
            }
        }
    }

    pub async fn event(&self, id: &str) -> Result<Value> {
        match self {
            Backend::Local { .. } => self
                .open_local_store(true)?
                .event(id)?
                .ok_or_else(|| CliError::new("event_not_found", "event not found").into()),
            Backend::Remote {
                url, token, client, ..
            } => {
                let resp = client
                    .get(format!("{url}/api/v1/events/{id}"))
                    .bearer_auth(token)
                    .send()
                    .await?;
                decode_http_response(resp, Some(("event_not_found", "event not found"))).await
            }
        }
    }

    pub async fn diagnose(&self, q: &DiagnoseQuery) -> Result<Value> {
        match self {
            Backend::Local { .. } => self.open_local_store(true)?.diagnose(q),
            Backend::Remote { .. } => {
                let mut params = vec![
                    ("project_id", q.project_id.to_string()),
                    ("since_ms", q.since_ms.to_string()),
                    ("until_ms", q.until_ms.to_string()),
                ];
                if let Some(env) = &q.environment {
                    params.push(("environment", env.clone()));
                }
                self.http_get("/api/v1/diagnose", &params).await
            }
        }
    }

    pub async fn endpoints(&self, q: &EndpointListQuery) -> Result<Value> {
        match self {
            Backend::Local { .. } => self.open_local_store(true)?.apm_endpoints(q),
            Backend::Remote { .. } => {
                let mut params = vec![
                    ("project_id", q.project_id.to_string()),
                    ("op_class", q.op_class.clone()),
                    ("since_ms", q.since_ms.to_string()),
                    ("until_ms", q.until_ms.to_string()),
                    ("sort", q.sort.clone()),
                    ("limit", q.limit.to_string()),
                ];
                if let Some(env) = &q.environment {
                    params.push(("environment", env.clone()));
                }
                self.http_get("/api/v1/apm/endpoints", &params).await
            }
        }
    }

    pub async fn endpoint_detail(&self, q: &EndpointDetailQuery) -> Result<Value> {
        self.endpoint_detail_with_options(q, None, &AggregateTraceOptions::default())
            .await
    }

    pub async fn endpoint_detail_with_options(
        &self,
        q: &EndpointDetailQuery,
        segment: Option<&str>,
        opts: &AggregateTraceOptions,
    ) -> Result<Value> {
        match self {
            Backend::Local { .. } => self
                .open_local_store(true)?
                .apm_endpoint_detail_with_options(q, segment, opts)?
                .ok_or_else(|| CliError::new("endpoint_not_found", "endpoint not found").into()),
            Backend::Remote { .. } => {
                let mut params = vec![
                    ("project_id", q.project_id.to_string()),
                    ("transaction", q.transaction_name.clone()),
                    ("since_ms", q.since_ms.to_string()),
                    ("until_ms", q.until_ms.to_string()),
                    ("latency_range", opts.latency_range.clone()),
                    ("depth", opts.depth.to_string()),
                ];
                if let Some(env) = &q.environment {
                    params.push(("environment", env.clone()));
                }
                if let Some(seg) = segment.filter(|s| !s.is_empty()) {
                    params.push(("segment", seg.to_owned()));
                }
                if let Some(nid) = opts.node_id {
                    params.push(("node_id", nid.to_string()));
                }
                self.http_get("/api/v1/apm/endpoints/detail", &params).await
            }
        }
    }

    pub async fn endpoint_trace_node(&self, q: &TraceNodeDetailQuery) -> Result<Value> {
        match self {
            Backend::Local { .. } => self
                .open_local_store(true)?
                .apm_endpoint_trace_node(q)?
                .ok_or_else(|| CliError::new("node_not_found", "trace node not found").into()),
            Backend::Remote { .. } => {
                let mut params = vec![
                    ("project_id", q.project_id.to_string()),
                    ("transaction", q.transaction_name.clone()),
                    ("node_id", q.node_id.to_string()),
                    ("latency_range", q.latency_range.clone()),
                    ("since_ms", q.since_ms.to_string()),
                    ("until_ms", q.until_ms.to_string()),
                ];
                if let Some(env) = &q.environment {
                    params.push(("environment", env.clone()));
                }
                if let Some(seg) = &q.segment {
                    params.push(("segment", seg.clone()));
                }
                self.http_get("/api/v1/apm/endpoints/trace-node", &params)
                    .await
            }
        }
    }

    pub async fn n_plus_one(
        &self,
        project_id: i64,
        environment: Option<&str>,
        since_ms: i64,
        until_ms: i64,
        limit: usize,
    ) -> Result<Value> {
        match self {
            Backend::Local { .. } => self.open_local_store(true)?.apm_n_plus_one(
                project_id,
                environment,
                since_ms,
                until_ms,
                limit,
            ),
            Backend::Remote { .. } => {
                let mut params = vec![
                    ("project_id", project_id.to_string()),
                    ("since_ms", since_ms.to_string()),
                    ("until_ms", until_ms.to_string()),
                    ("limit", limit.to_string()),
                ];
                if let Some(env) = environment {
                    params.push(("environment", env.to_owned()));
                }
                self.http_get("/api/v1/apm/n-plus-one", &params).await
            }
        }
    }

    pub async fn trace(&self, id: &str) -> Result<Value> {
        match self {
            Backend::Local { .. } => self
                .open_local_store(true)?
                .apm_trace(id)?
                .ok_or_else(|| CliError::new("trace_not_found", "trace not found").into()),
            Backend::Remote {
                url, token, client, ..
            } => {
                let resp = client
                    .get(format!("{url}/api/v1/apm/traces/{id}"))
                    .bearer_auth(token)
                    .send()
                    .await?;
                decode_http_response(resp, Some(("trace_not_found", "trace not found"))).await
            }
        }
    }

    pub async fn releases(
        &self,
        project_id: i64,
        environment: Option<&str>,
        since_ms: i64,
        until_ms: i64,
        limit: usize,
    ) -> Result<Value> {
        match self {
            Backend::Local { .. } => self.open_local_store(true)?.release_health(
                project_id,
                environment,
                since_ms,
                until_ms,
                limit,
            ),
            Backend::Remote { .. } => {
                let mut params = vec![
                    ("project_id", project_id.to_string()),
                    ("since_ms", since_ms.to_string()),
                    ("until_ms", until_ms.to_string()),
                    ("limit", limit.to_string()),
                ];
                if let Some(env) = environment {
                    params.push(("environment", env.to_owned()));
                }
                self.http_get("/api/v1/releases", &params).await
            }
        }
    }

    pub async fn monitors(
        &self,
        project_id: i64,
        environment: Option<&str>,
        limit: usize,
    ) -> Result<Value> {
        match self {
            Backend::Local { .. } => {
                self.open_local_store(true)?
                    .cron_monitors(project_id, environment, limit)
            }
            Backend::Remote { .. } => {
                let mut params = vec![
                    ("project_id", project_id.to_string()),
                    ("limit", limit.to_string()),
                ];
                if let Some(env) = environment {
                    params.push(("environment", env.to_owned()));
                }
                self.http_get("/api/v1/monitors", &params).await
            }
        }
    }

    pub async fn deploys(&self, q: &DeployListQuery) -> Result<Value> {
        match self {
            Backend::Local { .. } => self.open_local_store(true)?.list_deploys(q),
            Backend::Remote { .. } => {
                let mut params = vec![
                    ("project_id", q.project_id.to_string()),
                    ("since_ms", q.since_ms.to_string()),
                    ("until_ms", q.until_ms.to_string()),
                    ("limit", q.limit.to_string()),
                ];
                if let Some(env) = &q.environment {
                    params.push(("environment", env.clone()));
                }
                self.http_get("/api/v1/deploys", &params).await
            }
        }
    }

    pub async fn record_deploy(&self, input: &RecordDeployInput) -> Result<Value> {
        match self {
            Backend::Local { .. } => self.open_local_store(false)?.record_deploy(input),
            Backend::Remote { .. } => {
                self.http_post_json(
                    "/api/v1/deploys",
                    &json!({
                        "project_id": input.project_id,
                        "environment": input.environment,
                        "release": input.release_name,
                        "deployed_at_ms": input.deployed_at_ms,
                        "git_sha": input.git_sha,
                        "description": input.description,
                    }),
                )
                .await
            }
        }
    }

    pub async fn trends(&self, q: &LatencyTrendsQuery) -> Result<Value> {
        match self {
            Backend::Local { .. } => self.open_local_store(true)?.apm_latency_trends(q),
            Backend::Remote { .. } => {
                let mut params = vec![
                    ("project_id", q.project_id.to_string()),
                    ("since_ms", q.since_ms.to_string()),
                    ("until_ms", q.until_ms.to_string()),
                ];
                if let Some(env) = &q.environment {
                    params.push(("environment", env.clone()));
                }
                if let Some(tx) = &q.transaction_name {
                    params.push(("transaction", tx.clone()));
                }
                if let Some(seg) = &q.segment {
                    params.push(("segment", seg.clone()));
                }
                if let Some(bm) = q.bucket_minutes {
                    params.push(("bucket_minutes", bm.to_string()));
                }
                self.http_get("/api/v1/apm/trends", &params).await
            }
        }
    }

    pub async fn flush(&self) -> Result<Value> {
        match self {
            Backend::Local { .. } => Ok(json!({"status": "local_noop"})),
            Backend::Remote { .. } => self.http_post_json("/api/v1/apm/flush", &json!({})).await,
        }
    }

    pub async fn logs_query(&self, q: &LogListQuery) -> Result<Value> {
        match self {
            Backend::Local { .. } => self.open_local_store(true)?.query_logs(q),
            Backend::Remote { .. } => {
                let mut params = vec![
                    ("project_id", q.project_id.to_string()),
                    ("since_ms", q.since_ms.to_string()),
                    ("until_ms", q.until_ms.to_string()),
                    ("limit", q.limit.to_string()),
                    ("offset", q.offset.to_string()),
                ];
                if let Some(v) = &q.environment {
                    params.push(("environment", v.clone()));
                }
                if let Some(v) = &q.service_name {
                    params.push(("service", v.clone()));
                }
                if let Some(v) = &q.level {
                    params.push(("level", v.clone()));
                }
                if let Some(v) = &q.trace_id {
                    params.push(("trace_id", v.clone()));
                }
                if let Some(v) = &q.span_id {
                    params.push(("span_id", v.clone()));
                }
                if let Some(v) = &q.pattern_fingerprint {
                    params.push(("pattern", v.clone()));
                }
                if let Some(v) = &q.search {
                    params.push(("search", v.clone()));
                }
                self.http_get("/api/v1/logs", &params).await
            }
        }
    }

    pub async fn logs_patterns(&self, q: &LogPatternQuery) -> Result<Value> {
        match self {
            Backend::Local { .. } => self.open_local_store(true)?.log_patterns(q),
            Backend::Remote { .. } => {
                let mut params = vec![
                    ("project_id", q.project_id.to_string()),
                    ("since_ms", q.since_ms.to_string()),
                    ("until_ms", q.until_ms.to_string()),
                    ("limit", q.limit.to_string()),
                ];
                if let Some(v) = &q.environment {
                    params.push(("environment", v.clone()));
                }
                if let Some(v) = &q.service_name {
                    params.push(("service", v.clone()));
                }
                if let Some(v) = &q.level {
                    params.push(("level", v.clone()));
                }
                self.http_get("/api/v1/logs/patterns", &params).await
            }
        }
    }

    pub async fn logs_stats(&self, q: &LogStatsQuery) -> Result<Value> {
        match self {
            Backend::Local { .. } => self.open_local_store(true)?.log_stats(q),
            Backend::Remote { .. } => {
                let mut params = vec![
                    ("project_id", q.project_id.to_string()),
                    ("since_ms", q.since_ms.to_string()),
                    ("until_ms", q.until_ms.to_string()),
                ];
                if let Some(v) = &q.environment {
                    params.push(("environment", v.clone()));
                }
                if let Some(v) = &q.service_name {
                    params.push(("service", v.clone()));
                }
                self.http_get("/api/v1/logs/stats", &params).await
            }
        }
    }

    pub async fn logs_ingest(&self, project_id: i64, logs: &[ExtractedLog]) -> Result<Value> {
        match self {
            Backend::Local { .. } => self.open_local_store(false)?.ingest_logs(project_id, logs),
            Backend::Remote { .. } => {
                self.http_post_json(
                    "/api/v1/logs/ingest",
                    &json!({
                        "project_id": project_id,
                        "logs": logs,
                    }),
                )
                .await
            }
        }
    }
}

impl oxi_mcp::McpBackend for Backend {
    async fn queue_stats(&self) -> Result<Value> {
        self.queue().await
    }

    async fn list_projects(&self) -> Result<Value> {
        Ok(oxi_mcp::sanitize_projects_value(self.projects().await?))
    }

    async fn diagnose(&self, q: DiagnoseQuery) -> Result<Value> {
        Self::diagnose(self, &q).await
    }

    async fn list_issues(&self, q: IssueListQuery) -> Result<Value> {
        self.issues(&q).await
    }

    async fn issue_context(&self, issue_id: &str) -> Result<Value> {
        Self::issue_context(self, issue_id).await
    }

    async fn update_issue_status(&self, issue_id: &str, status: &str) -> Result<Value> {
        self.issue_set_status(issue_id, status).await
    }

    async fn get_event(&self, event_id: &str) -> Result<Value> {
        self.event(event_id).await
    }

    async fn list_endpoints(&self, q: EndpointListQuery) -> Result<Value> {
        self.endpoints(&q).await
    }

    async fn endpoint_detail(
        &self,
        q: EndpointDetailQuery,
        segment: Option<String>,
        opts: AggregateTraceOptions,
    ) -> Result<Value> {
        self.endpoint_detail_with_options(&q, segment.as_deref(), &opts)
            .await
    }

    async fn trace_node_detail(&self, q: TraceNodeDetailQuery) -> Result<Value> {
        self.endpoint_trace_node(&q).await
    }

    async fn list_n_plus_one(
        &self,
        project_id: i64,
        environment: Option<String>,
        since_ms: i64,
        until_ms: i64,
        limit: usize,
    ) -> Result<Value> {
        self.n_plus_one(
            project_id,
            environment.as_deref(),
            since_ms,
            until_ms,
            limit,
        )
        .await
    }

    async fn get_trace(&self, trace_id: &str) -> Result<Value> {
        self.trace(trace_id).await
    }

    async fn list_releases(
        &self,
        project_id: i64,
        environment: Option<String>,
        since_ms: i64,
        until_ms: i64,
        limit: usize,
    ) -> Result<Value> {
        self.releases(
            project_id,
            environment.as_deref(),
            since_ms,
            until_ms,
            limit,
        )
        .await
    }

    async fn list_deploys(&self, q: DeployListQuery) -> Result<Value> {
        self.deploys(&q).await
    }

    async fn latency_trends(&self, q: LatencyTrendsQuery) -> Result<Value> {
        self.trends(&q).await
    }

    async fn list_monitors(
        &self,
        project_id: i64,
        environment: Option<String>,
        limit: usize,
    ) -> Result<Value> {
        self.monitors(project_id, environment.as_deref(), limit)
            .await
    }

    async fn query_logs(&self, q: LogListQuery) -> Result<Value> {
        self.logs_query(&q).await
    }

    async fn list_log_patterns(&self, q: LogPatternQuery) -> Result<Value> {
        self.logs_patterns(&q).await
    }
}

async fn decode_http_response(
    resp: reqwest::Response,
    not_found_err: Option<(&'static str, &'static str)>,
) -> Result<Value> {
    let status = resp.status();
    let bytes = resp.bytes().await?;
    if status.is_success() {
        return Ok(serde_json::from_slice(&bytes)?);
    }
    if status == StatusCode::UNAUTHORIZED {
        return Err(CliError::new(
            "unauthorized",
            "authentication failed; check token or `oxi auth login`",
        )
        .into());
    }
    if status == StatusCode::NOT_FOUND
        && let Some((code, msg)) = not_found_err
    {
        return Err(CliError::new(code, msg).into());
    }
    let msg = serde_json::from_slice::<Value>(&bytes)
        .ok()
        .and_then(|v| v["error"].as_str().map(str::to_owned))
        .unwrap_or_else(|| format!("server returned HTTP {}", status.as_u16()));
    Err(CliError::new("operation_failed", msg).into())
}

pub fn format_dsn(
    base_url: Option<&str>,
    port: u16,
    ingest_key: &str,
    project_id: i64,
) -> Result<String> {
    let default_url = format!(
        "http://{}",
        std::net::SocketAddr::new("127.0.0.1".parse()?, port)
    );
    let base = base_url.unwrap_or(&default_url);
    let mut dsn = url::Url::parse(base).context("invalid base URL")?;
    anyhow::ensure!(
        matches!(dsn.scheme(), "http" | "https")
            && dsn.host_str().is_some()
            && dsn.path() == "/"
            && dsn.query().is_none()
            && dsn.fragment().is_none()
            && dsn.username().is_empty()
            && dsn.password().is_none(),
        "base URL must be an http(s) origin without path, credentials, query or fragment"
    );
    dsn.set_username(ingest_key)
        .map_err(|_| anyhow::anyhow!("invalid base URL"))?;
    dsn.set_path(&format!("/{project_id}"));
    Ok(dsn.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    const TEST_CA_PEM: &str = "-----BEGIN CERTIFICATE-----\n\
MIIBWDCB/qADAgECAhQncIR8ce5QZxxqLfJ4R8IRHsdBrDAKBggqhkjOPQQDAjAS\n\
MRAwDgYDVQQDDAd0ZXN0LWNhMB4XDTI2MTIwNjAzMjgyOFoXDTM2MTIwMzAzMjgy\n\
OFowEjEQMA4GA1UEAwwHdGVzdC1jYTBZMBMGByqGSM49AgEGCCqGSM49AwEHA0IA\n\
BPEMqBsQ2EjtlwcCqsVLZDp/urtWCrJPESIXzIDdWqacxZG+OCtOJJpOjxYq0wfw\n\
euJOPjpsm8tkrbPJjqhJ9TCjMjAwMB0GA1UdDgQWBBRNcqa1tj6NYm3q3ibKSDoM\n\
w+BskTAPBgNVHRMBAf8EBTADAQH/MAoGCCqGSM49BAMCA0kAMEYCIQCSLQqmrvvz\n\
bomPo0Farqs1mCx+jWAgOpwWoHIpUzm+DAIhAOBe1oTF/edQ7F39Wg3O4FXWMYEU\n\
gLpJ4JKuNpCO/O9V\n\
-----END CERTIFICATE-----\n";

    #[test]
    fn build_http_client_validates_ca_cert_bundle_and_scheme() {
        let dir = tempfile::tempdir().unwrap();
        let pem_path = dir.path().join("ca.crt");
        std::fs::write(&pem_path, TEST_CA_PEM).unwrap();

        assert!(build_http_client("https://127.0.0.1:8443", Some(&pem_path)).is_ok());

        let http_err = build_http_client("http://127.0.0.1:8080", Some(&pem_path)).unwrap_err();
        assert!(http_err.to_string().contains("https://"));

        let missing = dir.path().join("missing.crt");
        assert!(build_http_client("https://127.0.0.1:8443", Some(&missing)).is_err());

        let empty_path = dir.path().join("empty.crt");
        std::fs::write(&empty_path, "not a certificate\n").unwrap();
        assert!(build_http_client("https://127.0.0.1:8443", Some(&empty_path)).is_err());
    }

    #[test]
    fn cli_error_format_dsn_and_resolve_backend_contract() {
        let err = CliError::new("custom_code", "something broke");
        assert_eq!(err.code, "custom_code");
        assert_eq!(err.to_string(), "something broke");

        assert_eq!(
            format_dsn(None, 8080, "ing_key", 2).unwrap(),
            "http://ing_key@127.0.0.1:8080/2"
        );
        assert_eq!(
            format_dsn(Some("https://oxi.example.com"), 8080, "ing_key", 5).unwrap(),
            "https://ing_key@oxi.example.com/5"
        );
        assert!(format_dsn(Some("ftp://oxi.example.com"), 8080, "k", 1).is_err());
        assert!(format_dsn(Some("https://oxi.example.com/sub"), 8080, "k", 1).is_err());
        assert!(format_dsn(Some("https://u@oxi.example.com"), 8080, "k", 1).is_err());

        let dir = tempfile::tempdir().unwrap();
        let backend = resolve_backend(Some(dir.path()), None, None, None, None).unwrap();
        assert_eq!(backend.mode_label(), "local");
        assert!(backend.open_local_store(true).is_err());
        assert!(backend.open_local_store(false).is_ok());

        let remote = resolve_backend(
            None,
            Some("https://oxi.example.com"),
            Some("tok_123"),
            None,
            None,
        )
        .unwrap();
        assert_eq!(remote.mode_label(), "remote");
        assert!(remote.open_local_store(true).is_err());

        let missing_prof =
            resolve_backend(None, None, None, Some("nonexistent_prof_999"), None).unwrap_err();
        assert!(missing_prof.to_string().contains("nonexistent_prof_999"));

        let err = resolve_backend(
            Some(dir.path()),
            Some("https://unconfigured.example.com"),
            None,
            None,
            None,
        )
        .unwrap_err();
        assert!(err.to_string().contains("--token"));
    }
}
