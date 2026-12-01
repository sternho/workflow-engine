//! The OpenAPI document, generated from the handlers and the request and
//! response types.

use utoipa::{
    openapi::security::{HttpAuthScheme, HttpBuilder, SecurityScheme},
    Modify, OpenApi,
};

use super::handlers;
use crate::{
    config::{Position, UnitConfig, WorkflowConfig},
    engine::{ReloadReport, SaveReport, StoredWorkflow, UnitCategory, UnitTypeInfo},
    request::RunRequest,
    request::SaveWorkflowRequest,
    response::{
        CheckResult, Edge, EdgeKind, ErrorBody, Health, LogEntry, LogLevel, RunFailure, RunOutcome,
        RunResult, RunTrace, StepStatus, StepTrace, TriggerInfo, UnitTypeList, WorkflowDefinition,
        WorkflowInfo, WorkflowList,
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
        handlers::run_workflow,
        handlers::reload,
        handlers::list_unit_types,
        handlers::get_workflow_config,
        handlers::save_workflow,
        handlers::delete_workflow
    ),
    components(schemas(
        RunRequest, RunResult, RunFailure, RunOutcome, RunTrace, StepTrace, StepStatus,
        LogEntry, LogLevel, WorkflowList, WorkflowInfo, WorkflowDefinition, UnitConfig, Edge,
        EdgeKind, ErrorBody, Health, ReloadReport, UnitTypeList, UnitTypeInfo, StoredWorkflow,
        SaveReport, SaveWorkflowRequest, CheckResult, WorkflowConfig, Position, TriggerInfo,
        UnitCategory,
    )),
    modifiers(&AdminToken),
    tags(
        (name = "workflows", description = "Inspect and run workflows"),
        (name = "service", description = "Service status"),
        (name = "editing", description = "Create, change and delete workflows (MongoDB config only)"),
        (name = "admin", description = "Operate the server"),
    )
)]
pub struct ApiDoc;

/// Documents the optional `ADMIN_TOKEN` bearer token.
struct AdminToken;

impl Modify for AdminToken {
    fn modify(&self, openapi: &mut utoipa::openapi::OpenApi) {
        if let Some(components) = openapi.components.as_mut() {
            components.add_security_scheme(
                "admin_token",
                SecurityScheme::Http(
                    HttpBuilder::new()
                        .scheme(HttpAuthScheme::Bearer)
                        .description(Some("The server's ADMIN_TOKEN, when it has one"))
                        .build(),
                ),
            );
        }
    }
}
