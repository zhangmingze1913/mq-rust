//! Observability facade. Keep the public API stable while the exporter and
//! tracing backends evolve.
//! 可观测性门面：保持公共 API 稳定，同时允许 exporter 与 tracing 后端演进。
//!
//! The log filter is wrapped in a `reload` layer so operators can change the
//! runtime log level through the admin gRPC/HTTP surface without a restart.
//! 日志过滤器使用 `reload` 层，运维可通过 admin gRPC/HTTP 在运行时调整日志级别，
//! 无需重启进程。

use std::sync::OnceLock;

use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::reload;
use tracing_subscriber::util::SubscriberInitExt;
use tracing_subscriber::EnvFilter;
use tracing_subscriber::Registry;

type ReloadHandle = reload::Handle<EnvFilter, Registry>;

static RELOAD_HANDLE: OnceLock<ReloadHandle> = OnceLock::new();
static CURRENT_FILTER: OnceLock<std::sync::Mutex<String>> = OnceLock::new();

fn current_filter() -> &'static std::sync::Mutex<String> {
    CURRENT_FILTER.get_or_init(|| std::sync::Mutex::new(String::new()))
}

pub fn init_tracing(json: bool) {
    let filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new("warn,mq_broker=info,mq_namesrv=info"));
    *current_filter().lock().unwrap() = filter.to_string();
    let (filter, handle) = reload::Layer::new(filter);
    let _ = RELOAD_HANDLE.set(handle);
    if json {
        let _ = Registry::default()
            .with(filter)
            .with(tracing_subscriber::fmt::layer().json())
            .try_init();
    } else {
        let _ = Registry::default()
            .with(filter)
            .with(tracing_subscriber::fmt::layer())
            .try_init();
    }
}

/// Replace the active log filter, e.g. `"debug"` or `"warn,mq_broker=debug"`.
pub fn set_log_filter(filter: &str) -> std::result::Result<(), String> {
    let parsed = EnvFilter::try_new(filter).map_err(|err| err.to_string())?;
    let handle = RELOAD_HANDLE
        .get()
        .ok_or_else(|| "tracing is not initialized".to_string())?;
    handle.reload(parsed).map_err(|err| err.to_string())?;
    *current_filter().lock().unwrap() = filter.to_string();
    Ok(())
}

/// Simplest form used by the admin RPCs: set a single global level.
pub fn set_log_level(level: &str) -> std::result::Result<(), String> {
    set_log_filter(level)
}

/// Current filter expression (empty when tracing is not initialized).
pub fn log_filter() -> String {
    current_filter().lock().unwrap().clone()
}
