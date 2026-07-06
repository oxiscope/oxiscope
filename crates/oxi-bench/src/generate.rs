//! Synthetic access-log generator. Two traffic shapes mixed by --video-share:
//! (a) a ~100k-visitors/day web property (zipf paths/IPs, weighted statuses
//! with a 5xx burst day, lognormal latency/bytes), and (b) a video-CDN
//! (CloudFront-in-front-of-S3) serving HLS: m3u8 playlists + large .ts
//! segments under /v/<tenant-uuid>/hls/..., with tenant_id materialized at
//! ingest the way the CloudFront importer would.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;

use anyhow::Result;
use arrow::array::{
    ArrayRef, Float64Builder, StringBuilder, TimestampNanosecondBuilder, UInt16Builder,
    UInt64Builder,
};
use arrow::record_batch::RecordBatch;
use chrono::{Days, NaiveDate};
use clap::Args;
use rand::distr::weighted::WeightedIndex;
use rand::prelude::*;
use rand_distr::{Distribution, LogNormal, Zipf};

use oxi_store::SegmentWriter;

const BATCH_ROWS: usize = 65_536;
const NS_PER_DAY: i64 = 86_400_000_000_000;

#[derive(Args)]
pub struct GenArgs {
    /// Output data directory
    #[arg(long, default_value = "./bench-data")]
    pub out: String,
    /// Number of days to generate
    #[arg(long, default_value_t = 7)]
    pub days: u32,
    /// Access-log rows per day (~100k visitors ≈ 2M requests)
    #[arg(long, default_value_t = 2_000_000)]
    pub rows_per_day: u64,
    /// Distinct client IPs in the pool
    #[arg(long, default_value_t = 100_000)]
    pub visitors: u32,
    /// Distinct video-CDN tenant UUIDs
    #[arg(long, default_value_t = 500)]
    pub tenants: u32,
    /// Fraction of rows that are video-CDN requests (0.0–1.0)
    #[arg(long, default_value_t = 0.7)]
    pub video_share: f64,
    /// Segment rotation threshold in rows
    #[arg(long, default_value_t = 1_000_000)]
    pub rows_per_segment: usize,
    /// First day (UTC) of generated data
    #[arg(long, default_value = "2026-06-01")]
    pub start_date: String,
}

/// The IP the query suite uses for its needle lookup: a mid-popularity
/// visitor, deterministically derived from the pool the same way `gen` does.
pub fn needle_ip(visitors: u32) -> String {
    ip_for(visitors / 3)
}

/// The tenant UUID the query suite filters on: mid-popularity, deterministic.
pub fn needle_tenant(tenants: u32) -> String {
    tenant_uuid_for(tenants / 3)
}

fn ip_for(i: u32) -> String {
    format!("10.{}.{}.{}", (i >> 16) & 0xff, (i >> 8) & 0xff, i & 0xff)
}

fn tenant_uuid_for(i: u32) -> String {
    // Deterministic v4-shaped UUID from the pool index.
    let mut rng = SmallRng::seed_from_u64(0x7e4a_0000 + i as u64);
    format!(
        "{:08x}-{:04x}-4{:03x}-{:04x}-{:012x}",
        rng.random::<u32>(),
        rng.random::<u16>(),
        rng.random::<u16>() & 0x0fff,
        (rng.random::<u16>() & 0x3fff) | 0x8000,
        rng.random::<u64>() & 0xffff_ffff_ffff
    )
}

struct Pools {
    paths: Vec<String>,
    is_asset: Vec<bool>,
    path_zipf: Zipf<f64>,
    ips: Vec<String>,
    ip_zipf: Zipf<f64>,
    tenants: Vec<String>,
    tenant_zipf: Zipf<f64>,
    user_agents: Vec<&'static str>,
    ua_weights: WeightedIndex<u32>,
    referers: Vec<&'static str>,
    methods: [&'static str; 4],
    method_weights: WeightedIndex<u32>,
    statuses: [u16; 12],
    status_weights: WeightedIndex<u32>,
    status_weights_burst: WeightedIndex<u32>,
    video_statuses: [u16; 5],
    video_status_weights: WeightedIndex<u32>,
    lat_page: LogNormal<f64>,
    lat_asset: LogNormal<f64>,
    lat_video: LogNormal<f64>,
    bytes_page: LogNormal<f64>,
    bytes_asset: LogNormal<f64>,
    bytes_playlist: LogNormal<f64>,
    bytes_ts_segment: LogNormal<f64>,
}

impl Pools {
    fn new(visitors: u32, tenants: u32) -> Result<Self> {
        let mut paths: Vec<String> = [
            "/", "/login", "/logout", "/signup", "/cart", "/checkout", "/search", "/about",
            "/api/v1/session", "/api/v1/me", "/healthz", "/robots.txt", "/favicon.ico",
        ]
        .iter()
        .map(|s| s.to_string())
        .collect();
        for i in 0..800 {
            paths.push(format!("/products/{i}"));
        }
        for i in 0..400 {
            paths.push(format!("/api/v1/orders/{i}"));
        }
        for i in 0..300 {
            paths.push(format!("/images/p{i}.jpg"));
        }
        for i in 0..24 {
            paths.push(format!("/assets/app-{i:08x}.js"));
        }
        let is_asset = paths
            .iter()
            .map(|p| p.starts_with("/images/") || p.starts_with("/assets/") || p.ends_with(".ico"))
            .collect();

        let user_agents = vec![
            "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/137.0.0.0 Safari/537.36",
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/136.0.0.0 Safari/537.36",
            "Mozilla/5.0 (iPhone; CPU iPhone OS 19_0 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/19.0 Mobile/15E148 Safari/604.1",
            "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/19.0 Safari/605.1.15",
            "Mozilla/5.0 (X11; Linux x86_64; rv:139.0) Gecko/20100101 Firefox/139.0",
            "Mozilla/5.0 (Linux; Android 15; Pixel 9) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/137.0.0.0 Mobile Safari/537.36",
            "Mozilla/5.0 (compatible; Googlebot/2.1; +http://www.google.com/bot.html)",
            "Mozilla/5.0 (compatible; bingbot/2.0; +http://www.bing.com/bingbot.htm)",
            "curl/8.7.1",
            "oxiscope-healthcheck/0.1",
        ];
        let ua_weights = WeightedIndex::new([30u32, 22, 18, 8, 6, 9, 3, 2, 1, 1])?;

        let referers = vec![
            "https://www.google.com/",
            "https://duckduckgo.com/",
            "https://x.com/",
            "https://news.ycombinator.com/",
        ];

        // Weighted status mix: ~1.3% 4xx-client-noise, ~0.4% 5xx baseline;
        // the burst variant multiplies 5xx ×12 for one incident day.
        let statuses = [200u16, 206, 301, 302, 304, 404, 403, 422, 429, 500, 502, 503];
        let base = [8200u32, 150, 300, 150, 900, 200, 40, 30, 10, 25, 8, 5];
        let mut burst = base;
        for i in 9..12 {
            burst[i] *= 12;
        }

        Ok(Self {
            path_zipf: Zipf::new(paths.len() as f64, 1.05)?,
            paths,
            is_asset,
            ips: (0..visitors).map(ip_for).collect(),
            ip_zipf: Zipf::new(visitors as f64, 1.1)?,
            tenants: (0..tenants).map(tenant_uuid_for).collect(),
            tenant_zipf: Zipf::new(tenants as f64, 1.2)?,
            user_agents,
            ua_weights,
            referers,
            methods: ["GET", "POST", "PUT", "DELETE"],
            method_weights: WeightedIndex::new([92u32, 6, 1, 1])?,
            statuses,
            status_weights: WeightedIndex::new(base)?,
            status_weights_burst: WeightedIndex::new(burst)?,
            video_statuses: [200u16, 206, 304, 403, 404],
            video_status_weights: WeightedIndex::new([700u32, 260, 10, 15, 15])?,
            lat_page: LogNormal::new(40.0f64.ln(), 0.9)?,
            lat_asset: LogNormal::new(4.0f64.ln(), 0.5)?,
            lat_video: LogNormal::new(15.0f64.ln(), 0.6)?,
            bytes_page: LogNormal::new(14_000.0f64.ln(), 1.0)?,
            bytes_asset: LogNormal::new(60_000.0f64.ln(), 1.2)?,
            bytes_playlist: LogNormal::new(4_000.0f64.ln(), 0.4)?,
            bytes_ts_segment: LogNormal::new(1_800_000.0f64.ln(), 0.6)?,
        })
    }
}

pub fn run(args: GenArgs) -> Result<()> {
    let start_date = NaiveDate::parse_from_str(&args.start_date, "%Y-%m-%d")?;
    let schema = oxi_types::access_logs_schema();
    let pools = Pools::new(args.visitors, args.tenants)?;
    let mut rng = SmallRng::seed_from_u64(42);
    let burst_day = args.days / 2;
    let video_cut = (args.video_share.clamp(0.0, 1.0) * 100.0) as u32;

    let started = Instant::now();
    let mut total_rows: u64 = 0;
    let mut total_parquet: u64 = 0;
    let mut total_raw_est: u64 = 0;
    let mut segments = 0usize;
    // per-day (requests, bytes) for the usage table
    let mut daily_usage: Vec<(NaiveDate, u64, u64)> = Vec::new();

    for day in 0..args.days {
        let date = start_date
            .checked_add_days(Days::new(day as u64))
            .expect("date in range");
        let day_start_ns = date
            .and_hms_opt(0, 0, 0)
            .expect("midnight valid")
            .and_utc()
            .timestamp_nanos_opt()
            .expect("in nanosecond range");
        let dir = format!("{}/access_logs/date={}", args.out, date);
        let mut writer = SegmentWriter::new(
            &dir,
            schema.clone(),
            args.rows_per_segment,
            &["client_address", "tenant_id"],
        )?;

        let status_dist = if day == burst_day {
            &pools.status_weights_burst
        } else {
            &pools.status_weights
        };

        // (requests, bytes) per tenant index, for the tenant_daily rollup
        let mut tenant_day: HashMap<u32, (u64, u64)> = HashMap::new();
        let mut day_bytes: u64 = 0;
        let mut written: u64 = 0;
        while written < args.rows_per_day {
            let n = BATCH_ROWS.min((args.rows_per_day - written) as usize);
            let mut ts = TimestampNanosecondBuilder::new().with_timezone("UTC");
            let mut service = StringBuilder::new();
            let mut method = StringBuilder::new();
            let mut path = StringBuilder::new();
            let mut status = UInt16Builder::new();
            let mut body_size = UInt64Builder::new();
            let mut duration = Float64Builder::new();
            let mut client = StringBuilder::new();
            let mut ua = StringBuilder::new();
            let mut referer = StringBuilder::new();
            let mut tenant = StringBuilder::new();

            for i in 0..n {
                let row = written + i as u64;
                ts.append_value(
                    day_start_ns
                        + (row as i128 * NS_PER_DAY as i128 / args.rows_per_day as i128) as i64,
                );
                let ip = &pools.ips[pools.ip_zipf.sample(&mut rng) as usize - 1];
                let agent = pools.user_agents[pools.ua_weights.sample(&mut rng)];

                let (p_len, bytes) = if rng.random_range(0..100) < video_cut {
                    // --- video-CDN row: /v/<uuid>/hls/s<n>/seg-<n>.ts ---
                    let t_idx = pools.tenant_zipf.sample(&mut rng) as u32 - 1;
                    let uuid = &pools.tenants[t_idx as usize];
                    let st = pools.video_statuses[pools.video_status_weights.sample(&mut rng)];
                    let playlist = rng.random_range(0..7) == 0;
                    let p = if playlist {
                        format!("/v/{uuid}/hls/s{}/index.m3u8", rng.random_range(0..4))
                    } else {
                        format!(
                            "/v/{uuid}/hls/s{}/seg-{:05}.ts",
                            rng.random_range(0..4),
                            rng.random_range(0..3000)
                        )
                    };
                    let bytes = if st == 304 {
                        180
                    } else if playlist {
                        pools.bytes_playlist.sample(&mut rng) as u64
                    } else {
                        pools.bytes_ts_segment.sample(&mut rng) as u64
                    };
                    service.append_value("cdn");
                    method.append_value("GET");
                    status.append_value(st);
                    duration.append_value((pools.lat_video.sample(&mut rng) * 10.0).round() / 10.0);
                    tenant.append_value(uuid);
                    referer.append_null();
                    let p_len = p.len();
                    path.append_value(p);
                    let e = tenant_day.entry(t_idx).or_insert((0, 0));
                    e.0 += 1;
                    e.1 += bytes;
                    (p_len, bytes)
                } else {
                    // --- web row ---
                    let p_idx = pools.path_zipf.sample(&mut rng) as usize - 1;
                    let asset = pools.is_asset[p_idx];
                    let st = pools.statuses[status_dist.sample(&mut rng)];
                    let bytes = if st == 304 {
                        180
                    } else if asset {
                        pools.bytes_asset.sample(&mut rng) as u64
                    } else {
                        pools.bytes_page.sample(&mut rng) as u64
                    };
                    let lat = if asset {
                        pools.lat_asset.sample(&mut rng)
                    } else {
                        pools.lat_page.sample(&mut rng)
                    } * if st >= 500 { 3.0 } else { 1.0 };
                    service.append_value(if p_idx % 7 == 0 { "api" } else { "web" });
                    method.append_value(pools.methods[pools.method_weights.sample(&mut rng)]);
                    status.append_value(st);
                    duration.append_value((lat * 10.0).round() / 10.0);
                    tenant.append_null();
                    if rng.random_range(0..100) < 35 {
                        referer
                            .append_value(pools.referers[rng.random_range(0..pools.referers.len())]);
                    } else {
                        referer.append_null();
                    }
                    path.append_value(&pools.paths[p_idx]);
                    (pools.paths[p_idx].len(), bytes)
                };

                body_size.append_value(bytes);
                client.append_value(ip);
                ua.append_value(agent);
                day_bytes += bytes;
                // Rough CLF-line estimate for the compression-ratio report.
                total_raw_est += (ip.len() + p_len + agent.len() + 26 + 30) as u64;
            }

            let cols: Vec<ArrayRef> = vec![
                Arc::new(ts.finish()),
                Arc::new(service.finish()),
                Arc::new(method.finish()),
                Arc::new(path.finish()),
                Arc::new(status.finish()),
                Arc::new(body_size.finish()),
                Arc::new(duration.finish()),
                Arc::new(client.finish()),
                Arc::new(ua.finish()),
                Arc::new(referer.finish()),
                Arc::new(tenant.finish()),
            ];
            writer.write(&RecordBatch::try_new(schema.clone(), cols)?)?;
            written += n as u64;
        }

        let metas = writer.finish()?;
        segments += metas.len();
        let day_parquet: u64 = metas.iter().map(|m| m.bytes).sum();
        total_parquet += day_parquet;
        total_rows += written;
        daily_usage.push((date, written, day_bytes));
        write_tenant_rollup(&args.out, date, day_start_ns, &pools, &tenant_day)?;
        eprintln!(
            "  {date}: {written} rows, {} segments, {:.1} MB parquet{}",
            metas.len(),
            day_parquet as f64 / 1e6,
            if day == burst_day { "  (5xx burst day)" } else { "" }
        );
    }

    write_usage(&args.out, &daily_usage)?;

    let secs = started.elapsed().as_secs_f64();
    println!("\n== gen summary ==");
    println!("rows:            {total_rows} ({segments} segments)");
    println!("wall time:       {secs:.1}s  ({:.0} rows/s)", total_rows as f64 / secs);
    println!("parquet size:    {:.1} MB", total_parquet as f64 / 1e6);
    println!("raw estimate:    {:.1} MB (CLF-style lines)", total_raw_est as f64 / 1e6);
    println!("compression:     {:.1}x", total_raw_est as f64 / total_parquet as f64);
    println!("bytes/row:       {:.1} B stored", total_parquet as f64 / total_rows as f64);
    println!("\nneedle IP:     {}", needle_ip(args.visitors));
    println!("needle tenant: {}", needle_tenant(args.tenants));
    Ok(())
}

/// Write one day of the tenant_daily rollup (what the compactor derives).
fn write_tenant_rollup(
    out: &str,
    date: NaiveDate,
    day_ns: i64,
    pools: &Pools,
    tenant_day: &HashMap<u32, (u64, u64)>,
) -> Result<()> {
    if tenant_day.is_empty() {
        return Ok(());
    }
    let schema = oxi_types::tenant_daily_schema();
    let mut ts = TimestampNanosecondBuilder::new().with_timezone("UTC");
    let mut tenant = StringBuilder::new();
    let mut requests = UInt64Builder::new();
    let mut bytes = UInt64Builder::new();
    let mut keys: Vec<_> = tenant_day.keys().copied().collect();
    keys.sort_unstable();
    for k in keys {
        let (r, b) = tenant_day[&k];
        ts.append_value(day_ns);
        tenant.append_value(&pools.tenants[k as usize]);
        requests.append_value(r);
        bytes.append_value(b);
    }
    let cols: Vec<ArrayRef> = vec![
        Arc::new(ts.finish()),
        Arc::new(tenant.finish()),
        Arc::new(requests.finish()),
        Arc::new(bytes.finish()),
    ];
    let batch = RecordBatch::try_new(schema.clone(), cols)?;
    let dir = format!("{out}/tenant_daily/date={date}");
    let mut w = SegmentWriter::new(&dir, schema, usize::MAX, &[])?;
    w.write(&batch)?;
    w.finish()?;
    Ok(())
}

/// Write the `usage` table: per-day request count + bytes served, the shape
/// CloudFront CloudWatch metrics / CUR rows normalize into (RFC 0001 §usage).
fn write_usage(out: &str, daily: &[(NaiveDate, u64, u64)]) -> Result<()> {
    let schema = oxi_types::usage_schema();
    for (date, requests, bytes) in daily {
        let day_ns = date
            .and_hms_opt(0, 0, 0)
            .expect("midnight valid")
            .and_utc()
            .timestamp_nanos_opt()
            .expect("in range");
        let mut ts = TimestampNanosecondBuilder::new().with_timezone("UTC");
        let mut provider = StringBuilder::new();
        let mut service = StringBuilder::new();
        let mut resource = StringBuilder::new();
        let mut metric = StringBuilder::new();
        let mut value = Float64Builder::new();
        let mut unit = StringBuilder::new();
        for (m, v, u) in [
            ("requests", *requests as f64, "count"),
            ("bytes_downloaded", *bytes as f64, "bytes"),
        ] {
            ts.append_value(day_ns);
            provider.append_value("aws");
            service.append_value("cloudfront");
            resource.append_value("EDFDVBD6EXAMPLE");
            metric.append_value(m);
            value.append_value(v);
            unit.append_value(u);
        }
        let cols: Vec<ArrayRef> = vec![
            Arc::new(ts.finish()),
            Arc::new(provider.finish()),
            Arc::new(service.finish()),
            Arc::new(resource.finish()),
            Arc::new(metric.finish()),
            Arc::new(value.finish()),
            Arc::new(unit.finish()),
        ];
        let batch = RecordBatch::try_new(schema.clone(), cols)?;
        let dir = format!("{out}/usage/date={date}");
        let mut w = SegmentWriter::new(&dir, schema.clone(), usize::MAX, &[])?;
        w.write(&batch)?;
        w.finish()?;
    }
    Ok(())
}
