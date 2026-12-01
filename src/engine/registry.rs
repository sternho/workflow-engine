//! Maps the `type:` names used in the config file to unit constructors.

use std::{collections::HashMap, sync::Arc};

use serde::{de::DeserializeOwned, Serialize};
use serde_json::Value;
use utoipa::ToSchema;

use crate::workflow_unit::WorkflowUnit;

type Factory = dyn Fn(&Value) -> anyhow::Result<Arc<dyn WorkflowUnit>> + Send + Sync;

/// Where a unit type can sit in a workflow.
///
/// * `start`: how a run begins (an HTTP call, a Kafka message...). Each
///   workflow has exactly one, as its `start`, and nothing leads back to it.
/// * `process`: does work and picks the next unit.
/// * `end`: finishes the run (an HTTP answer, a Kafka message...). It has no
///   `routes` or `next`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum UnitCategory {
    Start,
    #[default]
    Process,
    End,
}

/// What a UI needs to offer a unit type: shown in the palette of the
/// workflow editor and returned by `GET /unit-types`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, ToSchema)]
pub struct UnitTypeInfo {
    /// The `type:` name used in the config.
    #[schema(example = "threshold")]
    pub name: String,
    #[schema(example = "Compares a number with a threshold.")]
    pub description: String,
    /// `start`, `process` or `end`.
    pub category: UnitCategory,
    /// Route labels the unit returns with `goto`, e.g. `["high", "low"]`.
    pub routes: Vec<String>,
    /// Whether the unit can end the workflow (with or without output).
    pub ends: bool,
    /// Params to start from when adding this unit.
    #[schema(value_type = Object)]
    pub params_example: Value,
}

/// Documentation for a unit type, given to [`Registry::describe`].
#[derive(Debug, Clone, Default)]
pub struct UnitDoc {
    pub description: &'static str,
    /// Undocumented types are `process` units.
    pub category: UnitCategory,
    pub routes: &'static [&'static str],
    pub ends: bool,
    pub params_example: Value,
}

#[derive(Default, Clone)]
pub struct Registry {
    factories: HashMap<String, Arc<Factory>>,
    docs: HashMap<String, UnitDoc>,
}

impl Registry {
    /// An empty registry.
    pub fn new() -> Self {
        Self::default()
    }

    /// A registry with the units in [`crate::workflow_unit::builtin`] already registered.
    pub fn with_builtins() -> Self {
        let mut r = Self::new();
        crate::workflow_unit::builtin::register_builtins(&mut r);
        r
    }

    /// Registers a unit whose struct is built straight from the config's
    /// `params` by serde. This is the usual way to add a unit.
    pub fn register<T>(&mut self, kind: impl Into<String>) -> &mut Self
    where
        T: WorkflowUnit + DeserializeOwned + 'static,
    {
        self.register_factory(kind, |params| {
            let unit: T = serde_json::from_value(params.clone())?;
            Ok(Arc::new(unit) as Arc<dyn WorkflowUnit>)
        })
    }

    /// Registers a unit with a hand-written constructor, for units that need
    /// more than their params (a DB pool, an HTTP client, ...).
    pub fn register_factory<F>(&mut self, kind: impl Into<String>, factory: F) -> &mut Self
    where
        F: Fn(&Value) -> anyhow::Result<Arc<dyn WorkflowUnit>> + Send + Sync + 'static,
    {
        self.factories.insert(kind.into(), Arc::new(factory));
        self
    }

    /// Documents a registered unit type for `GET /unit-types` and the editor.
    /// Optional: undocumented types are listed with empty fields.
    pub fn describe(&mut self, kind: impl Into<String>, doc: UnitDoc) -> &mut Self {
        self.docs.insert(kind.into(), doc);
        self
    }

    /// Every registered unit type, by name.
    pub fn unit_types(&self) -> Vec<UnitTypeInfo> {
        let mut names: Vec<&String> = self.factories.keys().collect();
        names.sort();
        names
            .into_iter()
            .map(|name| {
                let doc = self.docs.get(name).cloned().unwrap_or_default();
                UnitTypeInfo {
                    name: name.clone(),
                    description: doc.description.to_string(),
                    category: doc.category,
                    routes: doc.routes.iter().map(|r| r.to_string()).collect(),
                    ends: doc.ends,
                    params_example: if doc.params_example.is_null() {
                        Value::Object(Default::default())
                    } else {
                        doc.params_example
                    },
                }
            })
            .collect()
    }

    /// The category of a unit type: `process` unless documented otherwise.
    pub fn category(&self, kind: &str) -> UnitCategory {
        self.docs.get(kind).map(|d| d.category).unwrap_or_default()
    }

    pub fn contains(&self, kind: &str) -> bool {
        self.factories.contains_key(kind)
    }

    pub(crate) fn build(
        &self,
        kind: &str,
        params: &Value,
    ) -> Option<anyhow::Result<Arc<dyn WorkflowUnit>>> {
        self.factories.get(kind).map(|f| f(params))
    }
}
