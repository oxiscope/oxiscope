//! Cloud usage importers: restatement-aware AWS CUR 2.0 S3-Parquet importer
//! (upsert by billing period + assembly ID — never append-only) and the
//! one-shot `cloudwatch-backfill` (455 days of hourly history → YoY on day one).
//! Steady-state polling stays on the OTel Collector by design.
