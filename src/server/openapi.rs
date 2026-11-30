//! The OpenAPI document, generated from the handlers and the request and
//! response types.

use utoipa::OpenApi;

use super::handlers;
use crate::{
    config::UnitConfig,
    request::RunRequest,
    response::{
        Edge, EdgeKind, ErrorBody, Health, LogEntry, LogLevel, RunFailure, RunOutcome, RunResult,
        RunTrace, StepStatus, StepTrace, WorkflowDefinition, WorkflowInfo, WorkflowList,
    },
};

/// Where the OpenAPI document is served.
pub const OPENAPI_PATH: &str = "/api-docs/openapi.json";
/// Where Swagger UI is served.
pub const SWAGGER_UI_PATH: &str = "/swagger-ui";

#[derive(OpenApi)]
#[openapi(
    info(
        title = "workflow-engine",
        description = "Runs config-defined workflows of units. See the README for how \
                       workflows and units are defined."
    ),
    paths(
        handlers::health,
        handlers::list_workflows,
        handlers::get_workflow,
        handlers::run_workflow
    ),
    components(schemas(
        RunRequest, RunResult, RunFailure, RunOutcome, RunTrace, StepTrace, StepStatus,
        LogEntry, LogLevel, WorkflowList, WorkflowInfo, WorkflowDefinition, UnitConfig, Edge,
        EdgeKind, ErrorBody, Health,
    )),
    tags(
        (name = "workflows", description = "Inspect and run workflows"),
        (name = "service", description = "Service status"),
    )
)]
pub struct ApiDoc;
