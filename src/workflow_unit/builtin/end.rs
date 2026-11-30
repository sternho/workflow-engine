use async_trait::async_trait;
use serde::Deserialize;

use crate::workflow_unit::{Context, Transition, WorkflowUnit};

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
