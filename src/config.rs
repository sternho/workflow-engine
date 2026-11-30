//! The workflow definition file.
//!
//! ```yaml
//! workflows:
//!   order_approval:
//!     start: validate          # first unit to run
//!     max_steps: 100           # optional loop guard (default 100)
//!     units:
//!       validate:
//!         type: require_fields # name the unit was registered under
//!         params:              # passed to the unit's constructor
//!           fields: [amount]
//!         routes:              # label returned by the unit -> next unit id
//!           ok: approve
//!           missing: reject
//!       approve:
//!         type: set_values
//!         params: { values: { status: approved } }
//!         next: respond        # used when the unit returns Transition::Default
//! ```

use std::{collections::BTreeMap, path::Path};

use serde::Deserialize;
use serde_json::Value;

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EngineConfig {
    pub workflows: BTreeMap<String, WorkflowConfig>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkflowConfig {
    pub start: String,
    #[serde(default = "default_max_steps")]
    pub max_steps: usize,
    pub units: BTreeMap<String, UnitConfig>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UnitConfig {
    /// Registered unit type, see [`crate::Registry`].
    #[serde(rename = "type")]
    pub kind: String,
    #[serde(default = "empty_object")]
    pub params: Value,
    /// Branch label -> unit id.
    #[serde(default)]
    pub routes: BTreeMap<String, String>,
    /// Unit id to go to on [`crate::Transition::Default`].
    #[serde(default)]
    pub next: Option<String>,
}

fn default_max_steps() -> usize {
    100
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
