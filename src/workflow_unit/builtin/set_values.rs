use async_trait::async_trait;
use serde::Deserialize;
use serde_json::{Map, Value};

use crate::workflow_unit::{Context, WorkflowUnit};

/// Writes fixed values into `data`, then follows `next`.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SetValues {
    pub values: Map<String, Value>,
}

#[async_trait]
impl WorkflowUnit for SetValues {
    async fn run(&self, ctx: &mut Context) -> anyhow::Result<()> {
        for (k, v) in &self.values {
            ctx.set(k.clone(), v.clone());
        }
        Ok(())
    }
}
