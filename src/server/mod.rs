//! HTTP interface.
//!
//! | Method | Path                       | Body / result                               |
//! |--------|----------------------------|---------------------------------------------|
//! | GET    | `/health`                  |                                             |
//! | GET    | `/workflows`               | list of workflows                           |
//! | GET    | `/workflows/{name}`        | full definition of one workflow             |
//! | POST   | `/run`                     | `{ "workflow": "<name>", "request": {..} }` |
//! | GET    | `/unit-types`              | unit types, for the editor's palette        |
//! | GET    | `/workflows/{name}/config` | stored config + version, to edit            |
//! | PUT    | `/workflows/{name}`        | create / change (`?dry_run=true` to check)  |
//! | DELETE | `/workflows/{name}`        | delete (`?version=`)                        |
//! | POST   | `/admin/reload`            | reload the config (see [`ServerOptions`])   |
//! | GET    | `/swagger-ui`              | Swagger UI                                  |
//! | GET    | `/api-docs/openapi.json`   | OpenAPI document                            |
//!
//! Set `CORS_ALLOW_ORIGINS` (see [`cors_layer`]) to let a UI on another
//! origin call the API from the browser.
//!
//! Every request gets a tracing span (exported to OpenTelemetry when that is
//! on). A W3C `traceparent` header on the request makes it part of the
//! caller's trace.

//! | File            | What                                     |
//! |-----------------|------------------------------------------|
//! | `handlers.rs`   | One handler per endpoint                 |
//! | `openapi.rs`    | The OpenAPI document and Swagger UI path |
//! | `cors.rs`       | CORS for UIs on other origins            |
//! | `http_trace.rs` | A tracing span per request               |

mod cors;
mod handlers;
mod http_trace;
mod openapi;

use axum::{
    routing::{get, post},
    Router,
};
use tower_http::trace::TraceLayer;
use utoipa::OpenApi as _;
use utoipa_swagger_ui::SwaggerUi;

pub use cors::cors_layer;
pub use openapi::{ApiDoc, OPENAPI_PATH, SWAGGER_UI_PATH};

use crate::engine::LiveEngine;
use handlers::{
    delete_workflow, get_workflow, get_workflow_config, health, list_unit_types, list_workflows,
    reload, run_workflow, save_workflow,
};
use http_trace::{make_request_span, record_response};

/// Settings for [`router_with`].
#[derive(Debug, Clone, Default)]
pub struct ServerOptions {
    /// If set, `POST /admin/reload` requires `Authorization: Bearer <token>`.
    pub admin_token: Option<String>,
}

#[derive(Clone)]
pub(crate) struct AppState {
    engine: LiveEngine,
    admin_token: Option<String>,
}

/// The HTTP API with default options. Accepts an [`Engine`](crate::Engine)
/// (no reload) or a [`LiveEngine`].
pub fn router(engine: impl Into<LiveEngine>) -> Router {
    router_with(engine, ServerOptions::default())
}

pub fn router_with(engine: impl Into<LiveEngine>, options: ServerOptions) -> Router {
    let state = AppState {
        engine: engine.into(),
        admin_token: options.admin_token.filter(|t| !t.is_empty()),
    };
    Router::new()
        .route("/health", get(health))
        .route("/workflows", get(list_workflows))
        .route(
            "/workflows/{name}",
            get(get_workflow).put(save_workflow).delete(delete_workflow),
        )
        .route("/workflows/{name}/config", get(get_workflow_config))
        .route("/unit-types", get(list_unit_types))
        .route("/run", post(run_workflow))
        .route("/admin/reload", post(reload))
        .with_state(state)
        .merge(SwaggerUi::new(SWAGGER_UI_PATH).url(OPENAPI_PATH, ApiDoc::openapi()))
        .layer(
            TraceLayer::new_for_http()
                .make_span_with(make_request_span)
                .on_response(record_response),
        )
}
