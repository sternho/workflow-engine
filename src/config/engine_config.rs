//! The workflow definition file.
//!
//! ```yaml
//! default_timeout_ms: 30000    # optional, for workflows with no timeout_ms
//! workflows:
//!   order_approval:
//!     start: validate          # first unit to run
//!     max_steps: 100           # optional loop guard (default 100)
//!     timeout_ms: 5000         # optional, kill the run after this long
//!     units:
//!       validate:
//!         type: validate       # name the unit was registered under
//!         params:              # passed to the unit's constructor
//!           required: [amount]
//!         routes:              # label returned by the unit -> next unit id
//!           ok: approve
//!           invalid: reject
//!       approve:
//!         type: set_values
//!         params: { values: { status: approved } }
//!         next: respond        # used when the unit returns Transition::Default
//! ```

use std::path::Path;

use indexmap::IndexMap;

use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Clone, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct EngineConfig {
    /// Timeout for workflows that do not set `timeout_ms`.
    #[serde(default = "default_timeout_ms")]
    pub default_timeout_ms: u64,
    pub workflows: IndexMap<String, WorkflowConfig>,
}

#[derive(Debug, Clone, PartialEq, Deserialize, Serialize, utoipa::ToSchema)]
#[serde(deny_unknown_fields)]
pub struct WorkflowConfig {
    pub start: String,
    #[serde(default = "default_max_steps")]
    pub max_steps: usize,
    /// How long one run may take before it is stopped. Defaults to the
    /// config's `default_timeout_ms`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_ms: Option<u64>,
    pub units: IndexMap<String, UnitConfig>,
    /// Where each unit sits in the workflow editor's canvas. Not used by the
    /// engine; kept so a hand-arranged graph looks the same next time.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub layout: Option<IndexMap<String, Position>>,
}

/// A point on the editor's canvas.
#[derive(Debug, Clone, Copy, PartialEq, Deserialize, Serialize, utoipa::ToSchema)]
#[serde(deny_unknown_fields)]
pub struct Position {
    pub x: f64,
    pub y: f64,
}

#[derive(Debug, Clone, PartialEq, Deserialize, Serialize, utoipa::ToSchema)]
#[serde(deny_unknown_fields)]
pub struct UnitConfig {
    /// Registered unit type, see [`crate::Registry`].
    #[serde(rename = "type")]
    pub kind: String,
    #[serde(default = "empty_object")]
    #[schema(value_type = Object)]
    pub params: Value,
    /// Branch label -> unit id.
    #[serde(default, skip_serializing_if = "IndexMap::is_empty")]
    pub routes: IndexMap<String, String>,
    /// Unit id to go to on [`crate::Transition::Default`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next: Option<String>,
}

fn default_max_steps() -> usize {
    100
}

/// 30 seconds.
pub const DEFAULT_TIMEOUT_MS: u64 = 30_000;

fn default_timeout_ms() -> u64 {
    DEFAULT_TIMEOUT_MS
}

fn empty_object() -> Value {
    Value::Object(Default::default())
}

impl EngineConfig {
    pub fn from_yaml_str(s: &str) -> anyhow::Result<Self> {
        Ok(serde_yaml::from_str(s)?)
    }

    pub fn from_file(path: impl AsRef<Path>) -> anyhow::Result<Self> {
        let path = path.as_ref();
        let text = std::fs::read_to_string(path)
            .map_err(|e| anyhow::anyhow!("cannot read {}: {e}", path.display()))?;
        Self::from_yaml_str(&text)
    }
}
