//! A config-driven workflow engine.
//!
//! * [`WorkflowUnit`] is the "parent class" every step implements.
//! * The graph (which unit can follow which) lives in a YAML config file,
//!   see [`config::EngineConfig`].
//! * At runtime each unit decides where to go next by returning a
//!   [`Transition`]; the engine resolves it against the config.
//! * [`server`] exposes the engine as an HTTP service.

pub mod config;
pub mod engine;
pub mod registry;
pub mod server;
pub mod unit;
pub mod units;

pub use config::EngineConfig;
pub use engine::{Engine, EngineError, RunOutcome, RunResult};
pub use registry::Registry;
pub use unit::{Context, Transition, WorkflowUnit};
