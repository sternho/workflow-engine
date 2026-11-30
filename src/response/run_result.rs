//! Response of a `POST /run` that finished.

use serde::Serialize;
use serde_json::Value;
use utoipa::ToSchema;

use super::RunTrace;

/// Body of a 200 from `POST /run`.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct RunResult {
    pub workflow: String,
    pub outcome: RunOutcome,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<Object>)]
    pub output: Option<Value>,
    pub trace: RunTrace,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum RunOutcome {
    /// A unit returned [`Transition::Output`](crate::Transition::Output).
    Output,
    /// The run finished without output.
    Ended,
}
