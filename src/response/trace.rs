//! The `trace` part of a `POST /run` response.

use serde::Serialize;
use utoipa::ToSchema;

/// Timing and per-unit details of one run.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct RunTrace {
    /// OpenTelemetry trace id of this run, for finding it in your tracing
    /// backend. Present only when trace export is on.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub trace_id: Option<String>,
    /// Wall-clock start of the run, in milliseconds since the Unix epoch.
    pub started_at_unix_ms: u64,
    pub duration_ms: f64,
    pub steps: Vec<StepTrace>,
}

impl RunTrace {
    /// Ids of the units that ran, in order.
    pub fn units(&self) -> Vec<&str> {
        self.steps.iter().map(|s| s.unit.as_str()).collect()
    }
}

/// What happened in one unit.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct StepTrace {
    /// Unit id in the config.
    pub unit: String,
    /// Unit type (`type:` in the config).
    #[serde(rename = "type")]
    pub kind: String,
    pub status: StepStatus,
    /// Milliseconds from the start of the run to the start of this unit.
    pub start_ms: f64,
    /// Time spent in this unit's `run` and `next`, in milliseconds.
    pub duration_ms: f64,
    /// `goto`, `default`, `output` or `end`; absent if the unit failed.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<String>, example = "goto")]
    pub transition: Option<&'static str>,
    /// Label the unit returned with `goto`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub route: Option<String>,
    /// Unit that ran after this one.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next: Option<String>,
    /// Messages the unit wrote with `ctx.info(..)`, `ctx.error(..)`, ...
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub logs: Vec<LogEntry>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum StepStatus {
    Ok,
    Failed,
}

/// A message a unit wrote with [`Context::log`](crate::Context::log) (or
/// `info`, `warn`, ...). It is returned in the response under that unit's step.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct LogEntry {
    pub level: LogLevel,
    pub message: String,
    /// Milliseconds since the run started.
    pub at_ms: f64,
}

/// Severity of a [`LogEntry`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, ToSchema)]
#[serde(rename_all = "lowercase")]
pub enum LogLevel {
    Debug,
    Info,
    Warn,
    Error,
}
