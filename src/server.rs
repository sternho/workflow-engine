//! HTTP interface.
//!
//! | Method | Path                       | Body             |
//! |--------|----------------------------|------------------|
//! | GET    | `/health`                  |                  |
//! | GET    | `/workflows`               |                  |
//! | POST   | `/workflows/{name}/run`    | any JSON (input) |

use std::sync::Arc;

use axum::{
    extract::{Path, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use serde_json::{json, Value};

use crate::engine::{Engine, EngineError};

pub fn router(engine: Arc<Engine>) -> Router {
    Router::new()
        .route("/health", get(|| async { Json(json!({ "status": "ok" })) }))
        .route("/workflows", get(list_workflows))
        .route("/workflows/{name}/run", post(run_workflow))
        .with_state(engine)
}

async fn list_workflows(State(engine): State<Arc<Engine>>) -> impl IntoResponse {
    Json(json!({ "workflows": engine.workflows() }))
}

async fn run_workflow(
    State(engine): State<Arc<Engine>>,
    Path(name): Path<String>,
    body: Option<Json<Value>>,
) -> Response {
    let input = body.map(|Json(v)| v).unwrap_or(Value::Null);
    match engine.run(&name, input).await {
        Ok(result) => Json(result).into_response(),
        Err(err) => {
            let status = match err {
                EngineError::UnknownWorkflow(_) => StatusCode::NOT_FOUND,
                _ => StatusCode::INTERNAL_SERVER_ERROR,
            };
            tracing::warn!(workflow = %name, error = %err, "workflow run failed");
            let body = json!({
                "workflow": name,
                "error": err.to_string(),
                "trace": err.trace(),
            });
            (status, Json(body)).into_response()
        }
    }
}
