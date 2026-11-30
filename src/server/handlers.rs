//! The HTTP handlers, one per endpoint.

use axum::{
    extract::{rejection::JsonRejection, Path, State},
    http::{header, HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    Json,
};

use super::AppState;
use crate::{
    engine::{EngineError, ReloadError, ReloadReport},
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
pub(super) async fn list_workflows(State(state): State<AppState>) -> Json<WorkflowList> {
    Json(WorkflowList {
        workflows: state.engine.current().workflows(),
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
    State(state): State<AppState>,
    Path(name): Path<String>,
) -> Response {
    match state.engine.current().workflow(&name) {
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
    State(state): State<AppState>,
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

    // A reload while this runs does not affect it: it keeps this engine.
    let engine = state.engine.current();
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

/// Reload the workflow config from its source (YAML file or MongoDB).
///
/// The new config is checked first; if it cannot be read or is invalid, the
/// current config stays in use. Runs already in progress finish on the config
/// they started with. When the server has an `ADMIN_TOKEN`, send it as
/// `Authorization: Bearer <token>`.
#[utoipa::path(
    post,
    path = "/admin/reload",
    tag = "admin",
    security((), ("admin_token" = [])),
    responses(
        (status = 200, description = "Reloaded", body = ReloadReport),
        (status = 401, description = "Missing or wrong admin token", body = ErrorBody),
        (status = 422, description = "The new config is invalid; the current one is kept", body = ErrorBody),
        (status = 501, description = "This server has no config source to reload from", body = ErrorBody),
        (status = 503, description = "The config source could not be read; the current config is kept", body = ErrorBody),
    )
)]
pub(super) async fn reload(State(state): State<AppState>, headers: HeaderMap) -> Response {
    if let Some(expected) = &state.admin_token {
        let given = headers
            .get(header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.strip_prefix("Bearer "))
            .unwrap_or("");
        if !constant_time_eq(given.as_bytes(), expected.as_bytes()) {
            return error(
                StatusCode::UNAUTHORIZED,
                "missing or wrong admin token".into(),
            );
        }
    }
    match state.engine.reload().await {
        Ok(report) => Json(report).into_response(),
        Err(e) => {
            let status = match e {
                ReloadError::NotSupported => StatusCode::NOT_IMPLEMENTED,
                ReloadError::Unavailable(_) => StatusCode::SERVICE_UNAVAILABLE,
                ReloadError::Invalid(_) => StatusCode::UNPROCESSABLE_ENTITY,
            };
            tracing::warn!(error = %e, "config reload failed");
            error(status, e.to_string())
        }
    }
}

/// Compares without stopping at the first difference, so response timing
/// does not reveal how much of a guessed token was right.
fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

fn error(status: StatusCode, message: String) -> Response {
    (status, Json(ErrorBody { error: message })).into_response()
}
