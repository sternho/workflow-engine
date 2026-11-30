use serde::Deserialize;
use utoipa::{IntoParams, ToSchema};

use crate::config::WorkflowConfig;

/// Body of `PUT /workflows/{name}`.
#[derive(Debug, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct SaveWorkflowRequest {
    /// The whole workflow, in the same format as one entry of the YAML file.
    pub config: WorkflowConfig,
    /// The version from `GET /workflows/{name}/config`, to change an existing
    /// workflow. Leave out to create a new one.
    #[serde(default)]
    pub version: Option<i64>,
}

/// Query of `PUT /workflows/{name}`.
#[derive(Debug, Default, Deserialize, IntoParams)]
pub struct SaveQuery {
    /// Only check the workflow; do not save it. Needs no admin token.
    #[serde(default)]
    pub dry_run: bool,
}

/// Query of `DELETE /workflows/{name}`.
#[derive(Debug, Deserialize, IntoParams)]
pub struct DeleteQuery {
    /// The version from `GET /workflows/{name}/config`.
    pub version: i64,
}
