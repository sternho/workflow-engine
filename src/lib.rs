//! A config-driven workflow engine.
//!
//! * [`workflow_unit`]: [`WorkflowUnit`] is the "parent class" every step implements,
//!   plus [`Context`], [`Transition`] and the built-in units such as [`Validate`].
//! * [`request`]: what the HTTP API accepts ([`RunRequest`]).
//! * [`response`]: what the HTTP API returns ([`RunResult`], [`RunFailure`], ...).
//! * The graph (which unit can follow which) lives in a YAML config file or
//!   in MongoDB, see [`config`]. [`LiveEngine`] reloads it while serving.
//! * At runtime each unit decides where to go next by returning a
//!   [`Transition`]; the engine resolves it against the config.
//! * [`server`] exposes the engine as an HTTP service.

pub mod config;
pub mod engine;
pub mod kafka;
pub mod request;
pub mod response;
pub mod server;
pub mod telemetry;
pub mod workflow_unit;

pub use config::EngineConfig;
pub use engine::{
    ConfigError, Engine, EngineError, LiveEngine, Registry, ReloadError, ReloadReport,
};
pub use request::RunRequest;
pub use response::{
    Edge, EdgeKind, ErrorBody, Health, LogEntry, LogLevel, RunFailure, RunOutcome, RunResult,
    RunTrace, StepStatus, StepTrace, WorkflowDefinition, WorkflowInfo, WorkflowList,
};
pub use workflow_unit::{Context, Transition, Validate, ValidationError, WorkflowUnit};
