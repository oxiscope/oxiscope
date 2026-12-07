//! Canonical Oxiscope telemetry semantic contract and table-driven framework/SDK dialect normalizer.
//!
//! `oxi-catalog` and downstream query/MCP layers operate solely on the canonical model defined here
//! (`CanonicalCategory`, normalized segments, `oxiscope.allocations`, `code.stacktrace`, `db.query.text`),
//! while framework- or SDK-specific heuristics (`Rack::`, `ActionDispatch::`, `instantiation.active_record`,
//! `ruby_allocations`, `<sk-segment>`, `nextjs.`, `db.prisma`, Sidekiq, ActiveJob, etc.) are isolated at
//! the ingest normalization boundary.

use serde_json::Value;
use std::collections::HashMap;

pub const ATTR_SEGMENT: &str = "oxiscope.segment";
pub const ATTR_CATEGORY: &str = "oxiscope.category";
pub const ATTR_ALLOCATIONS: &str = "oxiscope.allocations";
pub const ATTR_ALLOCATIONS_APPROXIMATE: &str = "oxiscope.allocations_approximate";
pub const ATTR_GC_TIME_MS: &str = "oxiscope.gc_time_ms";
pub const ATTR_STACKTRACE: &str = "code.stacktrace";
pub const ATTR_DB_QUERY: &str = "db.query.text";
pub const ATTR_GRAPHQL_OP_NAME: &str = "graphql.operation.name";
pub const ATTR_GRAPHQL_DOCUMENT: &str = "graphql.document";
pub const ATTR_HTTP_RESPONSE_CONTENT_TYPE: &str = "http.response.content_type";

/// Ordered span/measurement keys checked for runtime GC time in milliseconds.
pub const GC_TIME_MS_KEYS: &[&str] = &[
    ATTR_GC_TIME_MS,
    "oxiscope_gc_time_ms",
    "ruby.gc.time_ms",
    "process.runtime.gc.duration_ms",
];

/// Ordered span attribute keys checked for runtime allocation / object counts.
pub const ALLOCATION_ATTR_KEYS: &[&str] = &[
    ATTR_ALLOCATIONS,
    "code.allocations",
    "process.runtime.gc.allocations",
    "memory.allocated_objects",
    "ruby.allocations",
];

/// Ordered transaction `measurements` keys checked for runtime allocation counts.
pub const ALLOCATION_MEASUREMENT_KEYS: &[&str] = &[
    ATTR_ALLOCATIONS,
    "oxiscope_allocations",
    "allocations",
    "code.allocations",
    "ruby_allocations",
];

/// Canonical span category across all languages, frameworks, and wire protocols.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CanonicalCategory {
    Mw,
    Db,
    Cache,
    Http,
    View,
    App,
}

impl CanonicalCategory {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Mw => "mw",
            Self::Db => "db",
            Self::Cache => "cache",
            Self::Http => "http",
            Self::View => "view",
            Self::App => "app",
        }
    }

    pub fn from_explicit(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "mw" | "middleware" => Some(Self::Mw),
            "db" | "database" => Some(Self::Db),
            "cache" => Some(Self::Cache),
            "http" => Some(Self::Http),
            "view" | "template" | "render" => Some(Self::View),
            "app" | "other" => Some(Self::App),
            _ => None,
        }
    }
}

const DIALECT_OP_PREFIXES: &[(&str, CanonicalCategory)] = &[
    ("instantiation.active_record", CanonicalCategory::Db),
    ("redis", CanonicalCategory::Db),
    ("nextjs.", CanonicalCategory::View),
];

const DIALECT_MW_DESC_PREFIXES: &[&str] = &["Rack::", "ActionDispatch::"];

const DIALECT_JOB_OP_TOKENS: &[&str] = &["sidekiq", "active_job", "celery", "bullmq"];

const DIALECT_API_TX_TOKENS: &[&str] = &["Api::"];

const SQL_OP_EXACT: &[&str] = &["db", "db.query", "db.prisma"];
const SQL_OP_PREFIXES: &[&str] = &["db.sql", "db.sqlalchemy", "db.gorm"];
pub const NON_SQL_DB_SYSTEMS: &[&str] = &[
    "redis",
    "valkey",
    "dragonfly",
    "memcached",
    "mongodb",
    "dynamodb",
    "cassandra",
    "scylladb",
    "elasticsearch",
    "opensearch",
    "cosmosdb",
    "firestore",
    "hbase",
    "neo4j",
    "qdrant",
    "milvus",
    "pinecone",
];

pub fn is_non_sql_db_system(sys: &str) -> bool {
    let sys_low = sys.trim().to_ascii_lowercase();
    !sys_low.is_empty() && NON_SQL_DB_SYSTEMS.contains(&sys_low.as_str())
}

/// Classify a span into its canonical Oxiscope category using explicit metadata,
/// canonical `op` / OTel attributes, and lastly the SDK/framework dialect table.
pub fn classify_span_category(
    explicit_cat: Option<&str>,
    op: &str,
    desc: &str,
    db_system: Option<&str>,
) -> CanonicalCategory {
    if let Some(cat) = explicit_cat.and_then(CanonicalCategory::from_explicit) {
        return cat;
    }

    let op_low = op.trim().to_ascii_lowercase();
    if op_low.starts_with("middleware")
        || op_low.contains(".middleware")
        || op_low == "http.middleware"
    {
        return CanonicalCategory::Mw;
    }
    if op_low.starts_with("cache") {
        return CanonicalCategory::Cache;
    }
    if op_low.starts_with("db") || db_system.is_some() {
        return CanonicalCategory::Db;
    }
    if op_low.starts_with("http.client")
        || op_low.starts_with("fetch")
        || op_low.starts_with("rpc.client")
    {
        return CanonicalCategory::Http;
    }
    if op_low.starts_with("view.process_action") || op_low.starts_with("controller.") {
        return CanonicalCategory::App;
    }
    if op_low.starts_with("template")
        || op_low.starts_with("view")
        || op_low.starts_with("render")
        || op_low.starts_with("ui.render")
        || op_low.starts_with("ui.react")
        || op_low.starts_with("rsc.")
        || op_low.starts_with("browser.paint")
    {
        return CanonicalCategory::View;
    }

    for &(prefix, cat) in DIALECT_OP_PREFIXES {
        if op_low.starts_with(prefix) {
            return cat;
        }
    }
    if DIALECT_MW_DESC_PREFIXES
        .iter()
        .any(|prefix| desc.starts_with(prefix))
        || desc.contains("::Middleware")
    {
        return CanonicalCategory::Mw;
    }

    CanonicalCategory::App
}

/// Determine whether a span represents an executable SQL query suitable for
/// SQL normalization and N+1 attribution (excluding ORM instantiation / cache hits / NoSQL datastores).
pub fn is_sql_query_span(op: &str, db_system: Option<&str>) -> bool {
    if db_system.is_some_and(is_non_sql_db_system) {
        return false;
    }
    let op_low = op.trim().to_ascii_lowercase();
    if op_low.starts_with("cache")
        || op_low.starts_with("db.orm.")
        || op_low == "instantiation.active_record"
        || op_low.strip_prefix("db.").is_some_and(is_non_sql_db_system)
    {
        return false;
    }
    if SQL_OP_EXACT.contains(&op_low.as_str())
        || SQL_OP_PREFIXES.iter().any(|p| op_low.starts_with(p))
    {
        return true;
    }
    db_system.is_some_and(|sys| !sys.trim().is_empty())
}

/// Infer canonical child `op` from OTel span attributes and name.
pub fn infer_otel_child_op(
    explicit_sentry_op: Option<&str>,
    explicit_category: Option<&str>,
    has_db_attr: bool,
    db_system: Option<&str>,
    has_cache_attr: bool,
    is_http_client: bool,
    span_name: &str,
) -> String {
    if let Some(op) = explicit_sentry_op.filter(|s| !s.trim().is_empty()) {
        return op.to_owned();
    }
    let db_op = || -> String {
        if let Some(sys) = db_system.map(str::trim).filter(|s| !s.is_empty())
            && is_non_sql_db_system(sys)
        {
            return format!("db.{}", sys.to_ascii_lowercase());
        }
        "db.sql".to_owned()
    };
    if let Some(cat) = explicit_category.and_then(CanonicalCategory::from_explicit) {
        match cat {
            CanonicalCategory::Mw => return "middleware".to_owned(),
            CanonicalCategory::Cache => return "cache.get".to_owned(),
            CanonicalCategory::Http => return "http.client".to_owned(),
            CanonicalCategory::View => return "template.render".to_owned(),
            CanonicalCategory::Db if has_db_attr => return db_op(),
            CanonicalCategory::Db => return "db.orm.instantiate".to_owned(),
            _ => {}
        }
    }
    if has_db_attr {
        return db_op();
    }
    let lower = span_name.trim().to_ascii_lowercase();
    if has_cache_attr || lower.starts_with("cache") {
        return "cache.get".to_owned();
    }
    if is_http_client {
        return "http.client".to_owned();
    }
    if DIALECT_MW_DESC_PREFIXES
        .iter()
        .any(|p| span_name.starts_with(p))
        || span_name.contains("::Middleware")
        || lower.contains("middleware")
    {
        return "middleware".to_owned();
    }
    if lower.starts_with("render")
        || lower.starts_with("rsc.")
        || lower.starts_with("nextjs.")
        || lower.contains("template")
    {
        return "template.render".to_owned();
    }
    "default".to_owned()
}

pub fn is_job_op(op: &str) -> bool {
    let low = op.trim().to_ascii_lowercase();
    low.starts_with("queue")
        || low.starts_with("job")
        || low.starts_with("messaging.process")
        || low.starts_with("faas")
        || DIALECT_JOB_OP_TOKENS.iter().any(|tok| low.contains(tok))
}

pub fn matches_tx_op_class(op: &str, op_class: &str) -> bool {
    match op_class {
        "web" => op.starts_with("http.server") || op == "default" || op.starts_with("rpc.server"),
        "browser" => {
            op == "pageload"
                || op == "navigation"
                || op.starts_with("ui.")
                || op.starts_with("browser.")
        }
        "job" => is_job_op(op),
        _ => true,
    }
}

pub fn is_api_tx_hint(tx_name: &str) -> bool {
    tx_name.contains("/api/")
        || tx_name.starts_with("api.")
        || DIALECT_API_TX_TOKENS
            .iter()
            .any(|tok| tx_name.contains(tok))
}

/// Clean an inline or tag segment string (`[a-zA-Z0-9_-]`, lowercased, max 24 chars).
pub fn sanitize_segment(raw: &str) -> Option<String> {
    let cleaned: String = raw
        .trim()
        .to_ascii_lowercase()
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-'))
        .take(24)
        .collect();
    (!cleaned.is_empty()).then_some(cleaned)
}

/// Split canonical `<oxiscope-segment>VALUE</oxiscope-segment>` or legacy
/// `<sk-segment>VALUE</sk-segment>` inline suffix from a transaction name.
pub fn split_inline_segment(raw_name: &str) -> (String, Option<String>) {
    const TAG_PAIRS: &[(&str, &str)] = &[
        ("<oxiscope-segment>", "</oxiscope-segment>"),
        ("<sk-segment>", "</sk-segment>"),
    ];
    let trimmed = raw_name.trim();
    for &(open, close) in TAG_PAIRS {
        if let Some(start) = trimmed.find(open)
            && let Some(rel_end) = trimmed[start + open.len()..].find(close)
        {
            let seg_raw = &trimmed[start + open.len()..start + open.len() + rel_end];
            let mut base = String::with_capacity(trimmed.len());
            base.push_str(&trimmed[..start]);
            base.push_str(&trimmed[start + open.len() + rel_end + close.len()..]);
            let clean_base = base.trim();
            return (
                if clean_base.is_empty() {
                    "<unlabeled>".to_owned()
                } else {
                    clean_base.to_owned()
                },
                sanitize_segment(seg_raw),
            );
        }
    }
    (trimmed.to_owned(), None)
}

pub fn value_as_u64(raw: &Value) -> Option<u64> {
    let unwrapped = raw.get("value").unwrap_or(raw);
    match unwrapped {
        Value::Number(n) => n
            .as_u64()
            .or_else(|| n.as_f64().filter(|f| *f >= 0.0).map(|f| f.round() as u64)),
        Value::String(s) => s.trim().parse::<u64>().ok(),
        _ => None,
    }
}

pub fn extract_allocations_from_json_map(map: &serde_json::Map<String, Value>) -> Option<u64> {
    ALLOCATION_ATTR_KEYS
        .iter()
        .find_map(|key| map.get(*key).and_then(value_as_u64))
}

pub fn extract_allocations_from_hashmap<S: std::hash::BuildHasher>(
    map: &HashMap<String, Value, S>,
) -> Option<u64> {
    ALLOCATION_ATTR_KEYS
        .iter()
        .find_map(|key| map.get(*key).and_then(value_as_u64))
}

pub fn value_as_bool(raw: &Value) -> Option<bool> {
    let unwrapped = raw.get("value").unwrap_or(raw);
    match unwrapped {
        Value::Bool(b) => Some(*b),
        Value::Number(n) => Some(n.as_i64().unwrap_or(0) != 0),
        Value::String(s) => match s.trim().to_ascii_lowercase().as_str() {
            "true" | "1" | "yes" => Some(true),
            "false" | "0" | "no" => Some(false),
            _ => None,
        },
        _ => None,
    }
}

pub fn value_ms_as_us(raw: &Value) -> Option<u64> {
    let unwrapped = raw.get("value").unwrap_or(raw);
    let ms = match unwrapped {
        Value::Number(n) => n.as_f64(),
        Value::String(s) => s.trim().parse::<f64>().ok(),
        _ => None,
    }?;
    (ms.is_finite() && ms >= 0.0).then_some((ms * 1000.0).round() as u64)
}

pub fn extract_allocations_approximate_from_json_map(map: &serde_json::Map<String, Value>) -> bool {
    map.get(ATTR_ALLOCATIONS_APPROXIMATE)
        .and_then(value_as_bool)
        .unwrap_or(false)
}

pub fn extract_allocations_approximate_from_hashmap<S: std::hash::BuildHasher>(
    map: &HashMap<String, Value, S>,
) -> bool {
    map.get(ATTR_ALLOCATIONS_APPROXIMATE)
        .and_then(value_as_bool)
        .unwrap_or(false)
}

pub fn extract_gc_us_from_json_map(map: &serde_json::Map<String, Value>) -> Option<u64> {
    GC_TIME_MS_KEYS
        .iter()
        .find_map(|key| map.get(*key).and_then(value_ms_as_us))
}

pub fn extract_gc_us_from_hashmap<S: std::hash::BuildHasher>(
    map: &HashMap<String, Value, S>,
) -> Option<u64> {
    GC_TIME_MS_KEYS
        .iter()
        .find_map(|key| map.get(*key).and_then(value_ms_as_us))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn classifies_canonical_and_dialect_span_categories() {
        assert_eq!(
            classify_span_category(Some("mw"), "default", "custom", None),
            CanonicalCategory::Mw
        );
        assert_eq!(
            classify_span_category(Some("view"), "default", "render", None),
            CanonicalCategory::View
        );
        assert_eq!(
            classify_span_category(None, "middleware.rack", "custom", None),
            CanonicalCategory::Mw
        );
        assert_eq!(
            classify_span_category(None, "default", "Rack::Runtime", None),
            CanonicalCategory::Mw
        );
        assert_eq!(
            classify_span_category(None, "default", "ActionDispatch::RequestId", None),
            CanonicalCategory::Mw
        );
        assert_eq!(
            classify_span_category(None, "template.render_partial", "_item.html.erb", None),
            CanonicalCategory::View
        );
        assert_eq!(
            classify_span_category(None, "template.render_collection", "_row.html.erb", None),
            CanonicalCategory::View
        );
        assert_eq!(
            classify_span_category(None, "template.render_layout", "application.html.erb", None),
            CanonicalCategory::View
        );
        assert_eq!(
            classify_span_category(None, "db.orm.instantiate", "User", None),
            CanonicalCategory::Db
        );
        assert_eq!(
            infer_otel_child_op(None, Some("db"), false, None, false, false, "User"),
            "db.orm.instantiate"
        );
        assert_eq!(
            classify_span_category(None, "instantiation.active_record", "Order", None),
            CanonicalCategory::Db
        );
        assert_eq!(
            classify_span_category(None, "cache.fetch", "products:all", None),
            CanonicalCategory::Cache
        );
        assert_eq!(
            classify_span_category(None, "http.client", "POST https://pay.test", None),
            CanonicalCategory::Http
        );
        assert_eq!(
            classify_span_category(None, "rsc.render", "ProductGrid", None),
            CanonicalCategory::View
        );
        assert_eq!(
            classify_span_category(None, "nextjs.render", "Route", None),
            CanonicalCategory::View
        );
        assert_eq!(
            classify_span_category(None, "view.process_action.action_controller", "show", None),
            CanonicalCategory::App
        );
    }

    #[test]
    fn detects_sql_spans_and_excludes_orm_instantiation() {
        assert!(is_sql_query_span("db.sql.active_record", None));
        assert!(is_sql_query_span("db.prisma", Some("postgresql")));
        assert!(is_sql_query_span("db.sqlalchemy", Some("postgresql")));
        assert!(is_sql_query_span("default", Some("sqlite")));
        assert!(!is_sql_query_span("db.orm.instantiate", Some("sqlite")));
        assert!(!is_sql_query_span(
            "instantiation.active_record",
            Some("postgresql")
        ));
        assert!(!is_sql_query_span("cache.get", Some("redis")));
    }

    #[test]
    fn splits_canonical_and_legacy_inline_segments() {
        assert_eq!(
            split_inline_segment("GET /api/orders<oxiscope-segment>json</oxiscope-segment>"),
            ("GET /api/orders".to_owned(), Some("json".to_owned()))
        );
        assert_eq!(
            split_inline_segment("OrdersController#show<sk-segment>HTML!</sk-segment>"),
            ("OrdersController#show".to_owned(), Some("html".to_owned()))
        );
        assert_eq!(
            split_inline_segment("<oxiscope-segment>job</oxiscope-segment>"),
            ("<unlabeled>".to_owned(), Some("job".to_owned()))
        );
    }

    #[test]
    fn extracts_allocations_across_canonical_and_legacy_keys() {
        let mut map = serde_json::Map::new();
        map.insert("ruby.allocations".into(), json!(120));
        assert_eq!(extract_allocations_from_json_map(&map), Some(120));

        map.insert(
            ATTR_ALLOCATIONS.into(),
            json!({"value": 980, "type": "integer"}),
        );
        assert_eq!(extract_allocations_from_json_map(&map), Some(980));

        let mut h = HashMap::new();
        h.insert("process.runtime.gc.allocations".to_owned(), json!("412"));
        assert_eq!(extract_allocations_from_hashmap(&h), Some(412));
    }

    #[test]
    fn matches_op_classes_and_infers_otel_child_ops() {
        assert!(matches_tx_op_class("http.server", "web"));
        assert!(matches_tx_op_class("pageload", "browser"));
        assert!(matches_tx_op_class("queue.sidekiq", "job"));
        assert!(matches_tx_op_class("messaging.process", "job"));
        assert!(!matches_tx_op_class("http.server", "job"));
        assert!(is_api_tx_hint("GET /api/v1/orders"));
        assert!(is_api_tx_hint("Api::OrdersController#index"));

        assert_eq!(
            infer_otel_child_op(None, Some("mw"), false, None, false, false, "AuthFilter"),
            "middleware"
        );
        assert_eq!(
            infer_otel_child_op(
                None,
                None,
                true,
                Some("postgresql"),
                false,
                false,
                "SELECT orders"
            ),
            "db.sql"
        );
        assert_eq!(
            infer_otel_child_op(None, None, true, Some("redis"), false, false, "GET key"),
            "db.redis"
        );
        assert!(!is_sql_query_span("db.sql", Some("redis")));
        assert!(!is_sql_query_span("db.mongodb", Some("mongodb")));
        assert!(!is_sql_query_span("db.redis", None));
        assert_eq!(
            infer_otel_child_op(
                None,
                None,
                false,
                None,
                false,
                false,
                "rsc.render ProductCard"
            ),
            "template.render"
        );
    }
}
