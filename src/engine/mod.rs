//! Loads the config into an executable graph and runs workflows.
//!
//! | File          | What                                                  |
//! |---------------|-------------------------------------------------------|
//! | `runner.rs`   | [`Engine`]: runs a workflow, enforces the timeout     |
//! | `live.rs`     | [`LiveEngine`]: the current engine, reloadable        |
//! | `workflow.rs` | Builds and checks one workflow from the config        |
//! | `registry.rs` | [`Registry`]: config `type:` names -> unit constructors |
//! | `error.rs`    | [`ConfigError`], [`EngineError`]                      |
//! | `metrics.rs`  | OpenTelemetry metrics                                 |

mod error;
mod live;
mod metrics;
mod registry;
mod runner;
mod workflow;

use std::time::{Duration, SystemTime, UNIX_EPOCH};

pub use error::{ConfigError, EngineError};
pub use live::{
    validate_workflow_name, EditError, LiveEngine, ReloadError, ReloadReport, SaveReport,
    StoredWorkflow,
};
pub use registry::{Registry, UnitCategory, UnitDoc, UnitTypeInfo};
pub use runner::Engine;

pub(crate) fn millis(d: Duration) -> f64 {
    // Rounded to microseconds to keep the JSON readable.
    (d.as_secs_f64() * 1_000_000.0).round() / 1000.0
}

pub(crate) fn unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

pub(crate) fn duration_ms_u64(d: Duration) -> u64 {
    u64::try_from(d.as_millis()).unwrap_or(u64::MAX)
}
