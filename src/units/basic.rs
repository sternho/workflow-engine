use anyhow::{anyhow, Context as _};
use async_trait::async_trait;
use serde::Deserialize;
use serde_json::{Map, Value};

use crate::unit::{Context, Transition, WorkflowUnit};

/// Checks that every field in `fields` is present (in `data` or `input`).
///
/// Routes: `ok`, `missing`. On `missing`, the absent names are stored in
/// `data.missing_fields`.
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
        Ok(Transition::goto(if value >= self.threshold {
            "high"
        } else {
            "low"
        }))
    }
}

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

/// Ends the workflow with an output.
///
/// * no params: outputs the whole `data` object.
/// * `body`: outputs `body`.
/// * `body` + `include_data: true`: `body` (must be an object) plus a `data` key.
#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Respond {
    #[serde(default)]
    pub body: Option<Value>,
    #[serde(default)]
    pub include_data: bool,
}

#[async_trait]
impl WorkflowUnit for Respond {
    async fn next(&self, ctx: &Context) -> anyhow::Result<Transition> {
        let data = Value::Object(ctx.data.clone());
        let output = match (&self.body, self.include_data) {
            (None, _) => data,
            (Some(body), false) => body.clone(),
            (Some(Value::Object(body)), true) => {
                let mut body = body.clone();
                body.insert("data".into(), data);
                Value::Object(body)
            }
            (Some(_), true) => anyhow::bail!("`include_data` needs `body` to be an object"),
        };
        Ok(Transition::Output(output))
    }
}

/// Ends the workflow without output.
#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct End {}

#[async_trait]
impl WorkflowUnit for End {
    async fn next(&self, _ctx: &Context) -> anyhow::Result<Transition> {
        Ok(Transition::End)
    }
}
