use sentry::{Breadcrumb, ClientOptions, Level};
use std::time::Duration;
fn main() {
    let dsn = std::env::var("SENTRY_DSN").expect("SENTRY_DSN required");
    let mut options = ClientOptions::default();
    options.release = Some("sdk-harness@1".into());
    options.environment = Some("test".into());
    options.attach_stacktrace = true;
    let panic_scenario = std::env::var("HARNESS_SCENARIO").as_deref() == Ok("panic");
    if panic_scenario {
        options.before_send = Some(std::sync::Arc::new(|event| {
            println!(
                "{}",
                serde_json::json!({"sdk":"rust","version":"0.49.3","scenario":"panic","panic_strategy":"unwind","shutdown":"guard_drop","id":event.event_id.simple().to_string()})
            );
            Some(event)
        }));
    }
    let guard = sentry::init((dsn, options));
    if panic_scenario {
        sentry::configure_scope(|scope| scope.set_tag("harness_scenario", "panic"));
        // The SDK panic hook captures the event; guard Drop flushes while unwinding.
        panic!("harness unhandled Rust panic");
    }
    sentry::configure_scope(|scope| {
        scope.set_tag("harness", "rust");
        scope.set_context(
            "harness",
            sentry::protocol::Context::Other(
                [
                    ("runtime".into(), "rust".into()),
                    ("unicode".into(), "部署測試".into()),
                ]
                .into_iter()
                .collect(),
            ),
        );
    });
    sentry::add_breadcrumb(Breadcrumb {
        category: Some("harness".into()),
        message: Some("before capture".into()),
        level: Level::Info,
        ..Default::default()
    });
    let mut ids = Vec::new();
    sentry::with_scope(
        |scope| scope.set_fingerprint(Some(&["harness-rust-error"])),
        || {
            for i in 0..2 {
                let err = std::io::Error::other(format!("rust failure {i}"));
                ids.push(sentry::capture_error(&err).simple().to_string());
            }
        },
    );
    ids.push(
        sentry::capture_message("rust harness message", Level::Warning)
            .simple()
            .to_string(),
    );
    assert!(
        guard.flush(Some(Duration::from_secs(10))),
        "SDK flush timed out"
    );
    println!(
        "{}",
        serde_json::json!({"sdk":"rust","version":"0.49.3","ids":ids,"runtime":std::env::consts::ARCH})
    );
}
