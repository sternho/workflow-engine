use anyhow::{anyhow, Context as _};
use async_trait::async_trait;
use serde::Deserialize;

use crate::workflow_unit::{Context, Transition, WorkflowUnit};

/// Compares the number in `field` to `threshold`.
///
/// Routes: `high` (value >= threshold), `low` (value < threshold).
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Threshold {
    pub field: String,
    pub threshold: f64,
}

#[async_trait]
impl WorkflowUnit for Threshold {
    async fn next(&self, ctx: &Context) -> anyhow::Result<Transition> {
        let value = ctx
            .get(&self.field)
            .with_context(|| format!("field `{}` is missing", self.field))?
            .as_f64()
            .ok_or_else(|| anyhow!("field `{}` is not a number", self.field))?;
        let label = if value >= self.threshold {
            "high"
        } else {
            "low"
        };
        ctx.info(format!(
            "{} = {value}, threshold {} -> {label}",
            self.field, self.threshold
        ));
        Ok(Transition::goto(label))
    }
}
