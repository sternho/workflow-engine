use std::sync::Arc;

use axum::{body::Body, http::Request};
use http_body_util::BodyExt;
use serde_json::{json, Value};
use tower::ServiceExt;
use workflow_engine::{server, Engine, EngineConfig, Registry};

fn app() -> axum::Router {
    let cfg = EngineConfig::from_file("config/workflows.yaml").unwrap();
    server::router(Arc::new(
        Engine::new(&cfg, &Registry::with_builtins()).unwrap(),
    ))
}

async fn call(req: Request<Body>) -> (u16, Value) {
    let res = app().oneshot(req).await.unwrap();
    let status = res.status().as_u16();
    let bytes = res.into_body().collect().await.unwrap().to_bytes();
    (status, serde_json::from_slice(&bytes).unwrap())
}

fn post(uri: &str, body: Value) -> Request<Body> {
    Request::post(uri)
        .header("content-type", "application/json")
        .body(Body::from(body.to_string()))
        .unwrap()
}

#[tokio::test]
async fn run_returns_output_and_trace() {
    let (status, body) = call(post(
        "/workflows/order_approval/run",
        json!({"customer_id": "c", "amount": 10}),
    ))
    .await;
    assert_eq!(status, 200);
    assert_eq!(body["outcome"], "output");
    assert_eq!(body["output"], json!({"status": "approved"}));
    assert_eq!(
        body["trace"],
        json!(["validate", "check_amount", "approve", "respond"])
    );
}

#[tokio::test]
async fn run_without_body_and_without_output() {
    let req = Request::post("/workflows/audit_log/run")
        .body(Body::empty())
        .unwrap();
    let (status, body) = call(req).await;
    assert_eq!(status, 200);
    assert_eq!(body["outcome"], "ended");
    assert!(body.get("output").is_none());
}

#[tokio::test]
async fn unknown_workflow_is_404() {
    let (status, body) = call(post("/workflows/nope/run", json!({}))).await;
    assert_eq!(status, 404);
    assert_eq!(body["error"], "unknown workflow `nope`");
}

#[tokio::test]
async fn failing_unit_is_500_with_trace() {
    let (status, body) = call(post(
        "/workflows/order_approval/run",
        json!({"customer_id": "c", "amount": "x"}),
    ))
    .await;
    assert_eq!(status, 500);
    assert_eq!(body["trace"], json!(["validate", "check_amount"]));
}

#[tokio::test]
async fn lists_workflows() {
    let (status, body) = call(Request::get("/workflows").body(Body::empty()).unwrap()).await;
    assert_eq!(status, 200);
    let names: Vec<_> = body["workflows"]
        .as_array()
        .unwrap()
        .iter()
        .map(|w| w["name"].clone())
        .collect();
    assert_eq!(names, [json!("audit_log"), json!("order_approval")]);
}
