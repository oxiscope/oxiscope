//! DataFusion session, per-signal TableProviders (catalog-pruned), growth
//! UDFs (time_bucket/wow/yoy/period_over_period), PromQL planner (built on an
//! existing Apache-2.0 implementation). All query surfaces compile to
//! DataFusion plans — nothing bypasses the TableProvider seam.
