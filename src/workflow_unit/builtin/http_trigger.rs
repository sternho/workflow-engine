use async_trait::async_trait;
use serde::Deserialize;

use crate::workflow_unit::WorkflowUnit;

/// Start unit: the workflow is run by `POST /run`, and the posted `request`
/// is the run's `request`. Follows `next`.
///
/// ```yaml
/// start: trigger
/// units:
///   trigger:
///     type: http_trigger
///     next: validate
/// ```
#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HttpTrigger {}

#[async_trait]
impl WorkflowUnit for HttpTrigger {}
