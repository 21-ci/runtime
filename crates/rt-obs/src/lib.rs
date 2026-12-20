//! rt-obs (L1): guest/system logs, Prometheus metrics, per-service HDR stats, scheduler
//! trace formatting, tracing setup.

pub mod attribution;
pub mod hostinfo;
pub mod log;
pub mod metrics;
pub mod schedtrace;
pub mod stats;
pub mod streams;
pub mod tracing_init;

use thiserror::Error;

pub use hostinfo::{HostPoint, HostSampler, HostSources, HostStatus, SeriesRange};
pub use log::{
    parse_log_fields, FileLogStore, LogCursor, LogFieldsError, LogKind, LogLevel, LogPage, LogQuery, LogRecord,
    LogSink, LogStore, LogStoreConfig, LogStream, MemoryLogSink, NullLogSink, SweepReport, MAX_LOG_FIELDS,
    MAX_LOG_FIELDS_BYTES, MAX_MSG_CHARS,
};
pub use metrics::{names as metric_names, Metrics, MetricsOptions, NODE_METRIC_NAMES};
pub use schedtrace::{format_schedtrace, format_schedtrace_detail};
pub use stats::{
    HdrStatsStore, Percentiles, RingFootprint, SeriesPoint, SeriesStep, ServiceCounts, ServiceStats, StatsStore, Window,
};
pub use streams::{active_streams, track_stream, ActiveStreamGuard};
pub use tracing_init::{init_tracing, TracingOptions};

thread_local! {
    static LAST_DISPATCH_RUNTIME: std::cell::Cell<Option<&'static str>> = const { std::cell::Cell::new(None) };
}

/// Record executor-entry order on the current Machine thread, not global HTTP request order.
pub fn observe_dispatch(metrics: Option<&Metrics>, runtime: &'static str) {
    LAST_DISPATCH_RUNTIME.with(|last| {
        if let Some(from) = last.replace(Some(runtime)) {
            if from != runtime {
                if let Some(m) = metrics {
                    m.dispatch_runtime_switch_total
                        .with_label_values(&[from, runtime])
                        .inc();
                }
            }
        }
    });
}

#[derive(Debug, Error)]
pub enum ObsError {
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("metrics registration failed: {0}")]
    Metrics(#[from] prometheus::Error),
    #[error("tracing init failed: {0}")]
    Tracing(String),
}
