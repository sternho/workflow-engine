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

fn units(body: &Value) -> Vec<&str> {
    body["trace"]["steps"]
        .as_array()
        .unwrap()
        .iter()
        .map(|s| s["unit"].as_str().unwrap())
        .collect()
}

fn run(workflow: &str, request: Value) -> Request<Body> {
    post("/run", json!({ "workflow": workflow, "request": request }))
}

fn post(uri: &str, body: Value) -> Request<Body> {
    Request::post(uri)
        .header("content-type", "application/json")
        .body(Body::from(body.to_string()))
        .unwrap()
}

#[tokio::test]
async fn run_returns_output_and_trace() {
    let (status, body) = call(run(
        "order_approval",
        json!({"customer_id": "c", "amount": 10}),
    ))
    .await;
    assert_eq!(status, 200);
    assert_eq!(body["outcome"], "output");
    assert_eq!(body["output"], json!({"status": "approved"}));
    assert_eq!(
        units(&body),
        ["trigger", "validate", "check_amount", "approve", "respond"]
    );
    assert!(body["trace"]["duration_ms"].is_number());
    assert!(body["trace"]["started_at_unix_ms"].is_u64());

    let step = &body["trace"]["steps"][2];
    assert_eq!(step["type"], "threshold");
    assert_eq!(step["status"], "ok");
    assert_eq!(step["transition"], "goto");
    assert_eq!(step["route"], "low");
    assert_eq!(step["next"], "approve");
    assert!(step["start_ms"].is_number());
    assert!(step["duration_ms"].is_number());
    assert_eq!(step["logs"][0]["level"], "info");
    assert!(step["logs"][0]["at_ms"].is_number());
    // Empty / absent fields are left out.
    assert!(body["trace"]["steps"][1].get("logs").is_none());
    assert!(body["trace"]["steps"][1].get("error").is_none());
}

#[tokio::test]
async fn run_without_request_and_without_output() {
    // `request` is optional.
    let (status, body) = call(post("/run", json!({"workflow": "audit_log"}))).await;
    assert_eq!(status, 200);
    assert_eq!(body["outcome"], "ended");
    assert!(body.get("output").is_none());
}

#[tokio::test]
async fn unknown_workflow_is_404() {
    let (status, body) = call(run("nope", json!({}))).await;
    assert_eq!(status, 404);
    assert_eq!(body["error"], "unknown workflow `nope`");
    assert_eq!(body["trace"]["steps"], json!([]));
}

#[tokio::test]
async fn failing_unit_is_500_with_trace() {
    let (status, body) = call(run(
        "order_approval",
        json!({"customer_id": "c", "amount": "x"}),
    ))
    .await;
    assert_eq!(status, 500);
    assert_eq!(
        body["error"],
        "unit `check_amount` failed: field `amount` is not a number"
    );
    assert_eq!(units(&body), ["trigger", "validate", "check_amount"]);
    let failed = &body["trace"]["steps"][2];
    assert_eq!(failed["status"], "failed");
    assert_eq!(failed["error"], body["error"]);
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
    assert_eq!(names, [json!("order_approval"), json!("audit_log")]);
}

#[tokio::test]
async fn bad_run_requests_are_400() {
    for body in [
        json!({"request": {}}),                        // no workflow
        json!({"workflow": 1}),                        // wrong type
        json!({"workflow": "audit_log", "input": {}}), // unknown field
    ] {
        let (status, resp) = call(post("/run", body.clone())).await;
        assert_eq!(status, 400, "{body}");
        assert!(
            resp["error"]
                .as_str()
                .unwrap()
                .starts_with("invalid run request"),
            "{resp}"
        );
    }

    let req = Request::post("/run")
        .header("content-type", "application/json")
        .body(Body::from("not json"))
        .unwrap();
    assert_eq!(call(req).await.0, 400);
}

#[tokio::test]
async fn units_read_the_request_object() {
    let (_, body) = call(run("order_approval", json!({"amount": 1}))).await;
    assert_eq!(
        body["output"]["data"]["validation_errors"],
        json!([{"field": "customer_id", "message": "is required"}])
    );
}

#[tokio::test]
async fn returns_full_workflow_definition() {
    let req = Request::get("/workflows/order_approval")
        .body(Body::empty())
        .unwrap();
    let (status, body) = call(req).await;
    assert_eq!(status, 200);
    assert_eq!(body["name"], "order_approval");
    assert_eq!(body["start"], "trigger");
    assert_eq!(body["max_steps"], 100);
    assert_eq!(
        body["order"],
        json!([
            "trigger",
            "validate",
            "check_amount",
            "reject",
            "manual_review",
            "approve",
            "respond"
        ])
    );
    assert!(body.get("unreachable").is_none());

    assert_eq!(
        body["units"]["check_amount"],
        json!({
            "type": "threshold",
            "params": { "field": "amount", "threshold": 1000 },
            "routes": { "high": "manual_review", "low": "approve" }
        })
    );
    assert_eq!(
        body["units"]["approve"],
        json!({ "type": "set_values", "params": { "values": { "status": "approved" } }, "next": "respond" })
    );
    // A unit with no params gets an empty object.
    assert_eq!(
        body["units"]["respond"],
        json!({ "type": "respond", "params": {} })
    );

    let edges = body["edges"].as_array().unwrap();
    assert_eq!(edges.len(), 7);
    assert!(edges.contains(
        &json!({"from": "validate", "to": "reject", "via": "route", "label": "invalid"})
    ));
    assert!(edges.contains(&json!({"from": "approve", "to": "respond", "via": "next"})));
}

#[tokio::test]
async fn unknown_workflow_definition_is_404() {
    let req = Request::get("/workflows/nope").body(Body::empty()).unwrap();
    let (status, body) = call(req).await;
    assert_eq!(status, 404);
    assert_eq!(body["error"], "unknown workflow `nope`");
}

#[tokio::test]
async fn serves_openapi_document() {
    let req = Request::get("/api-docs/openapi.json")
        .body(Body::empty())
        .unwrap();
    let (status, doc) = call(req).await;
    assert_eq!(status, 200);
    assert_eq!(doc["info"]["title"], "workflow-engine");
    let paths: Vec<_> = doc["paths"].as_object().unwrap().keys().cloned().collect();
    assert_eq!(
        paths,
        [
            "/admin/reload",
            "/health",
            "/run",
            "/unit-types",
            "/workflows",
            "/workflows/{name}",
            "/workflows/{name}/config"
        ]
    );
    assert_eq!(
        doc["paths"]["/run"]["post"]["requestBody"]["content"]["application/json"]["schema"]
            ["$ref"],
        "#/components/schemas/RunRequest"
    );
    let schemas = doc["components"]["schemas"].as_object().unwrap();
    for name in [
        "RunRequest",
        "RunResult",
        "RunFailure",
        "StepTrace",
        "WorkflowDefinition",
    ] {
        assert!(schemas.contains_key(name), "{name}");
    }
}

#[tokio::test]
async fn serves_swagger_ui() {
    let res = app()
        .oneshot(Request::get("/swagger-ui/").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(res.status(), 200);
    let html = res.into_body().collect().await.unwrap().to_bytes();
    assert!(String::from_utf8_lossy(&html).contains("swagger"));
}

#[tokio::test]
async fn trace_id_is_absent_without_opentelemetry() {
    let (_, body) = call(run("audit_log", Value::Null)).await;
    assert!(body["trace"].get("trace_id").is_none());
}

#[tokio::test]
async fn cors_allows_only_configured_origins() {
    assert!(server::cors_layer("").unwrap().is_none());
    assert!(server::cors_layer(" , ").unwrap().is_none());
    assert!(server::cors_layer("bad\norigin").is_err());

    let cors = server::cors_layer("http://localhost:5173, https://ui.example.com")
        .unwrap()
        .unwrap();
    let app = app().layer(cors);
    for (origin, allowed) in [
        ("http://localhost:5173", true),
        ("https://ui.example.com", true),
        ("https://evil.example.com", false),
    ] {
        let req = Request::get("/workflows")
            .header("origin", origin)
            .body(Body::empty())
            .unwrap();
        let res = app.clone().oneshot(req).await.unwrap();
        assert_eq!(
            res.headers()
                .get("access-control-allow-origin")
                .map(|v| v.to_str().unwrap()),
            allowed.then_some(origin),
            "{origin}"
        );
    }

    // Preflight for the JSON POST the UI sends.
    let req = Request::builder()
        .method("OPTIONS")
        .uri("/run")
        .header("origin", "http://localhost:5173")
        .header("access-control-request-method", "POST")
        .header("access-control-request-headers", "content-type")
        .body(Body::empty())
        .unwrap();
    let res = app.oneshot(req).await.unwrap();
    assert_eq!(res.status(), 200);
    assert!(res.headers().contains_key("access-control-allow-methods"));

    let any = server::cors_layer("*").unwrap().unwrap();
    let req = Request::get("/health")
        .header("origin", "https://x.example")
        .body(Body::empty())
        .unwrap();
    let res = app_with(any).oneshot(req).await.unwrap();
    assert_eq!(res.headers()["access-control-allow-origin"], "*");
}

fn app_with(cors: tower_http::cors::CorsLayer) -> axum::Router {
    app().layer(cors)
}
