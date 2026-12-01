//! Helpers shared by the integration tests.
#![allow(dead_code)]

use workflow_engine::{
    config::{UnitConfig, WorkflowConfig},
    EngineConfig,
};

/// Id of the start unit [`with_trigger`] adds.
pub const TRIGGER: &str = "trigger";

/// Puts an `http_trigger` start unit in front of a workflow written without
/// one, so tests can describe just the units they are about.
pub fn with_trigger(mut wf: WorkflowConfig) -> WorkflowConfig {
    if wf.units.values().any(|u| u.kind.ends_with("_trigger")) {
        return wf;
    }
    let trigger = UnitConfig {
        kind: "http_trigger".into(),
        params: serde_json::json!({}),
        routes: Default::default(),
        next: Some(wf.start.clone()),
    };
    wf.units.shift_insert(0, TRIGGER.into(), trigger);
    wf.start = TRIGGER.into();
    wf
}

/// [`with_trigger`] for every workflow of a config.
pub fn triggered(mut cfg: EngineConfig) -> EngineConfig {
    cfg.workflows = cfg
        .workflows
        .into_iter()
        .map(|(name, wf)| (name, with_trigger(wf)))
        .collect();
    cfg
}

/// A YAML config, with [`triggered`] applied.
pub fn yaml(text: &str) -> EngineConfig {
    triggered(EngineConfig::from_yaml_str(text).unwrap())
}

/// [`yaml`], written back as YAML text (for tests that write config files).
pub fn yaml_text(text: &str) -> String {
    serde_yaml::to_string(&yaml(text)).unwrap()
}
