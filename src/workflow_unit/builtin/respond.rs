use async_trait::async_trait;
use serde::Deserialize;
use serde_json::Value;

use crate::workflow_unit::{Context, Transition, WorkflowUnit};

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
