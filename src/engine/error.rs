//! Errors from loading a config ([`ConfigError`]) and from a run ([`EngineError`]).

use thiserror::Error;

/// Problems found while turning the config into an [`Engine`](super::Engine).
#[derive(Debug, Error)]
pub enum ConfigError {
    #[error("workflow `{workflow}`: start unit `{start}` is not defined")]
    MissingStart { workflow: String, start: String },
    #[error("workflow `{workflow}`, unit `{unit}`: unknown unit type `{kind}`")]
    UnknownType {
        workflow: String,
        unit: String,
        kind: String,
    },
    #[error("workflow `{workflow}`, unit `{unit}`: invalid params: {source}")]
    BadParams {
        workflow: String,
        unit: String,
        #[source]
        source: anyhow::Error,
    },
    #[error("workflow `{workflow}`, unit `{unit}`: {field} points to undefined unit `{target}`")]
    DanglingTarget {
        workflow: String,
        unit: String,
        field: String,
        target: String,
    },
    #[error("workflow `{workflow}`: max_steps must be at least 1")]
    ZeroMaxSteps { workflow: String },
    #[error("workflow `{workflow}`: timeout_ms must be at least 1")]
    ZeroTimeout { workflow: String },
}

/// Why a run stopped without finishing.
#[derive(Debug, Error)]
pub enum EngineError {
    #[error("unknown workflow `{0}`")]
    UnknownWorkflow(String),
    #[error("unit `{unit}` failed: {source:#}")]
    UnitFailed {
        unit: String,
        #[source]
        source: anyhow::Error,
    },
    #[error("unit `{unit}` returned route `{label}`, which is not in its routes ({available:?})")]
    UnknownRoute {
        unit: String,
        label: String,
        available: Vec<String>,
    },
    #[error("workflow did not finish within {max_steps} steps")]
    MaxStepsExceeded { max_steps: usize },
    #[error("workflow timed out after {timeout_ms} ms{}", while_running(.unit))]
    TimedOut {
        timeout_ms: u64,
        /// The unit that was running when time ran out.
        unit: Option<String>,
    },
    #[error("unit `{unit}` panicked: {message}")]
    UnitPanicked { unit: String, message: String },
}

fn while_running(unit: &Option<String>) -> String {
    unit.as_ref()
        .map(|u| format!(" while running unit `{u}`"))
        .unwrap_or_default()
}
