//! Maps the `type:` names used in the config file to unit constructors.

use std::{collections::HashMap, sync::Arc};

use serde::de::DeserializeOwned;
use serde_json::Value;

use crate::workflow_unit::WorkflowUnit;

type Factory = dyn Fn(&Value) -> anyhow::Result<Arc<dyn WorkflowUnit>> + Send + Sync;

#[derive(Default, Clone)]
pub struct Registry {
    factories: HashMap<String, Arc<Factory>>,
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
