//! Query benchmark suite: the founder's real question shapes, run via
//! DataFusion over the RFC 0002 hive-partitioned segment layout.

use std::sync::Arc;
use std::time::Instant;

use anyhow::{Context, Result};
use clap::Args;
use datafusion::arrow::util::pretty::pretty_format_batches;
use datafusion::datasource::file_format::parquet::ParquetFormat;
use datafusion::datasource::listing::ListingOptions;
use datafusion::arrow::datatypes::DataType;
use datafusion::prelude::*;

#[derive(Args)]
pub struct QueryArgs {
    /// Data directory produced by `oxi-bench gen`
    #[arg(long, default_value = "./bench-data")]
    pub data: String,
    /// Timed iterations per query (first = cold-ish, rest = warm)
    #[arg(long, default_value_t = 3)]
    pub iterations: u32,
    /// Needle IP (must match gen's --visitors; see gen output)
    #[arg(long)]
    pub needle: Option<String>,
    /// Print full result tables instead of first rows
    #[arg(long, default_value_t = false)]
    pub full: bool,
}

pub async fn run(args: QueryArgs) -> Result<()> {
    let needle = args
        .needle
        .clone()
        .unwrap_or_else(|| crate::generate::needle_ip(100_000));
    let data = std::fs::canonicalize(&args.data)
        .with_context(|| format!("data dir {} not found — run `oxi-bench gen` first", args.data))?;

    let tenant = crate::generate::needle_tenant(500);
    let ctx = SessionContext::new();
    for table in ["access_logs", "usage", "tenant_daily"] {
        let options = ListingOptions::new(Arc::new(ParquetFormat::default()))
            .with_file_extension(".parquet")
            .with_table_partition_cols(vec![("date".to_string(), DataType::Utf8)]);
        ctx.register_listing_table(
            table,
            format!("file://{}/{}/", data.display(), table),
            options,
            None,
            None,
        )
        .await?;
    }

    let max_date: String = single_string(&ctx, "SELECT max(date) FROM access_logs").await?;
    let week_ago = format!(
        "{}",
        chrono::NaiveDate::parse_from_str(&max_date, "%Y-%m-%d")?
            .checked_sub_days(chrono::Days::new(6))
            .expect("date in range")
    );

    let queries: Vec<(&str, String)> = vec![
        (
            "daily_traffic (full-range daily requests + GB)",
            "SELECT date, count(*) AS requests, round(sum(response_body_size)/1e9, 2) AS gb \
             FROM access_logs GROUP BY date ORDER BY date"
                .into(),
        ),
        (
            "error_rate (daily 5xx count)",
            "SELECT date, count(*) AS errors_5xx \
             FROM access_logs WHERE http_response_status_code >= 500 \
             GROUP BY date ORDER BY date"
                .into(),
        ),
        (
            "top_paths_7d (top paths, last 7 days)",
            format!(
                "SELECT url_path, count(*) AS hits FROM access_logs \
                 WHERE date >= '{week_ago}' GROUP BY url_path ORDER BY hits DESC LIMIT 10"
            ),
        ),
        (
            "needle_ip (single IP over full range; uses bloom filter)",
            format!(
                "SELECT count(*) AS hits, min(timestamp) AS first_seen, max(timestamp) AS last_seen \
                 FROM access_logs WHERE client_address = '{needle}'"
            ),
        ),
        (
            "p95_latency (daily p95 latency)",
            "SELECT date, round(approx_percentile_cont(duration_ms, 0.95), 1) AS p95_ms \
             FROM access_logs GROUP BY date ORDER BY date"
                .into(),
        ),
        (
            "usage_wow (CloudFront daily GB + WoW growth)",
            "SELECT date, round(value/1e9, 2) AS gb, \
                    round(100 * (value / lag(value, 7) OVER (ORDER BY date) - 1), 1) AS wow_pct \
             FROM usage WHERE metric = 'bytes_downloaded' ORDER BY date"
                .into(),
        ),
        (
            "tenant_adhoc (dynamic condition: parse UUID from url_path at query time, then GROUP BY)",
            "SELECT substr(url_path, 4, 36) AS tenant, round(sum(response_body_size)/1e9, 1) AS gb \
             FROM access_logs WHERE url_path LIKE '/v/%' \
             GROUP BY tenant ORDER BY gb DESC LIMIT 10"
                .into(),
        ),
        (
            "tenant_column (same question via the tenant_id column materialized at ingest)",
            "SELECT tenant_id, round(sum(response_body_size)/1e9, 1) AS gb \
             FROM access_logs WHERE tenant_id IS NOT NULL \
             GROUP BY tenant_id ORDER BY gb DESC LIMIT 10"
                .into(),
        ),
        (
            "tenant_one_daily (one tenant, daily GB over full range; bloom+dict pruning)",
            format!(
                "SELECT date, round(sum(response_body_size)/1e9, 2) AS gb, count(*) AS requests \
                 FROM access_logs WHERE tenant_id = '{tenant}' GROUP BY date ORDER BY date"
            ),
        ),
        (
            "tenant_rollup (same question via the tenant_daily rollup table)",
            format!(
                "SELECT date, round(sum(bytes)/1e9, 2) AS gb, sum(requests) AS requests \
                 FROM tenant_daily WHERE tenant_id = '{tenant}' GROUP BY date ORDER BY date"
            ),
        ),
    ];

    println!("== query suite ({} iterations each; needle = {needle}) ==\n", args.iterations);
    for (name, sql) in &queries {
        let mut times = Vec::new();
        let mut result = None;
        for _ in 0..args.iterations {
            let t = Instant::now();
            let batches = ctx.sql(sql).await?.collect().await?;
            times.push(t.elapsed().as_secs_f64() * 1000.0);
            result = Some(batches);
        }
        let batches = result.expect("at least one iteration");
        let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        let timing = times
            .iter()
            .map(|t| format!("{t:.0}ms"))
            .collect::<Vec<_>>()
            .join(" → ");
        println!("-- {name}");
        println!("   {timing}   ({rows} result rows)");
        let table = pretty_format_batches(&batches)?.to_string();
        let mut lines: Vec<&str> = table.lines().collect();
        if !args.full && lines.len() > 16 {
            lines.truncate(16);
            lines.push("| ... |");
        }
        println!("{}\n", lines.join("\n"));
    }
    Ok(())
}

async fn single_string(ctx: &SessionContext, sql: &str) -> Result<String> {
    let batches = ctx.sql(sql).await?.collect().await?;
    let col = batches[0].column(0);
    let arr = datafusion::arrow::array::AsArray::as_string::<i32>(col.as_ref());
    Ok(arr.value(0).to_string())
}
