//! The HTTP handlers, one per endpoint.

use std::sync::Arc;

use axum::{
    extract::{rejection::JsonRejection, Path, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    Json,
};

use crate::{
    engine::{Engine, EngineError},
    request::RunRequest,
    response::{ErrorBody, Health, RunFailure, RunResult, WorkflowDefinition, WorkflowList},
};

/// Service health.
#[utoipa::path(
    get,
    path = "/health",
    tag = "service",
    responses((status = 200, description = "The service is up", body = Health))
)]
pub(super) async fn health() -> Json<Health> {
    Json(Health { status: "ok" })
}

/// List the loaded workflows.
#[utoipa::path(
    get,
    path = "/workflows",
    tag = "workflows",
    responses((status = 200, description = "Workflows in config-file order", body = WorkflowList))
)]
pub(super) async fn list_workflows(State(engine): State<Arc<Engine>>) -> Json<WorkflowList> {
    Json(WorkflowList {
        workflows: engine.workflows(),
    })
}

/// Get the whole flow of one workflow.
///
/// Returns every unit as written in the config, every edge between units, a
/// breadth-first order from `start`, and any unreachable units.
#[utoipa::path(
    get,
    path = "/workflows/{name}",
    tag = "workflows",
    params(("name" = String, Path, description = "Workflow name", example = "order_approval")),
    responses(
        (status = 200, description = "The workflow definition", body = WorkflowDefinition),
        (status = 404, description = "No workflow with this name", body = ErrorBody),
    )
)]
pub(super) async fn get_workflow(
    State(engine): State<Arc<Engine>>,
    Path(name): Path<String>,
) -> Response {
    match engine.workflow(&name) {
        Some(definition) => Json(definition).into_response(),
        None => error(StatusCode::NOT_FOUND, format!("unknown workflow `{name}`")),
    }
}

/// Run a workflow.
///
/// The response carries the output (if any) and a `trace` with every unit
/// that ran, how long each took, the branch it chose and the messages it
/// logged.
#[utoipa::path(
    post,
    path = "/run",
    tag = "workflows",
    request_body = RunRequest,
    responses(
        (status = 200, description = "The workflow finished", body = RunResult),
        (status = 400, description = "The run request is malformed", body = ErrorBody),
        (status = 404, description = "No workflow with this name", body = RunFailure),
        (status = 500, description = "A unit failed or panicked, returned an unknown \
                                       route, or the workflow ran too many steps", body = RunFailure),
        (status = 504, description = "The workflow ran longer than its `timeout_ms` \
                                       and was stopped", body = RunFailure),
    )
)]
pub(super) async fn run_workflow(
    State(engine): State<Arc<Engine>>,
    body: Result<Json<RunRequest>, JsonRejection>,
) -> Response {
    let RunRequest { workflow, request } = match body {
        Ok(Json(body)) => body,
        Err(rejection) => {
            return error(
                StatusCode::BAD_REQUEST,
                format!("invalid run request: {}", rejection.body_text()),
            )
        }
    };

    match engine.run(&workflow, request).await {
        Ok(result) => Json(result).into_response(),
        Err(failure) => {
            let status = match failure.error {
                EngineError::UnknownWorkflow(_) => StatusCode::NOT_FOUND,
                EngineError::TimedOut { .. } => StatusCode::GATEWAY_TIMEOUT,
                _ => StatusCode::INTERNAL_SERVER_ERROR,
            };
            tracing::warn!(%workflow, error = %failure.error, "workflow run failed");
            (status, Json(failure)).into_response()
        }
    }
}

fn error(status: StatusCode, message: String) -> Response {
    (status, Json(ErrorBody { error: message })).into_response()
}
