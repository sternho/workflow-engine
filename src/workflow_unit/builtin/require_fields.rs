use async_trait::async_trait;
use serde::Deserialize;
use serde_json::Value;

use crate::workflow_unit::{Context, Transition, WorkflowUnit};

/// Checks that every field in `fields` is present (in `data` or `request`).
///
/// Routes: `ok`, `missing`. On `missing`, the absent names are stored in
/// `data.missing_fields`. For type and range checks as well, use
/// [`Validate`](super::Validate).
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RequireFields {
    pub fields: Vec<String>,
}

#[async_trait]
impl WorkflowUnit for RequireFields {
    async fn run(&self, ctx: &mut Context) -> anyhow::Result<()> {
        let missing: Vec<Value> = self
            .fields
            .iter()
            .filter(|f| ctx.get(f).is_none_or(Value::is_null))
            .map(|f| Value::String(f.clone()))
            .collect();
        if !missing.is_empty() {
            ctx.warn(format!("missing fields: {}", Value::Array(missing.clone())));
            ctx.set("missing_fields", missing);
        }
        Ok(())
    }

    async fn next(&self, ctx: &Context) -> anyhow::Result<Transition> {
        Ok(if ctx.data.contains_key("missing_fields") {
            Transition::goto("missing")
        } else {
            Transition::goto("ok")
        })
    }
}
