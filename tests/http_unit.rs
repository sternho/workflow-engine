//! The `http_request` unit against a real local HTTP server.

mod common;

use std::{
    sync::{
        atomic::{AtomicU32, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};

use axum::{
    body::Bytes,
    extract::{Path, State},
    http::{HeaderMap, Method, StatusCode, Uri},
    response::{IntoResponse, Redirect},
    routing::{any, get},
    Json, Router,
};
use serde_json::{json, Value};
use workflow_engine::{
    workflow_unit::builtin::{register_http_request, HttpPolicy},
    Engine, EngineConfig, EngineError, Registry, RunResult, StepStatus,
};

#[derive(Default)]
struct Seen {
    requests: Mutex<Vec<Value>>,
    flaky_failures_left: AtomicU32,
}

async fn record(
    State(seen): State<Arc<Seen>>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    body: Bytes,
) -> Json<Value> {
    let header = |n: &str| headers.get(n).map(|v| v.to_str().unwrap().to_string());
    let req = json!({
        "method": method.as_str(),
        "path": uri.path(),
        "query": uri.query(),
        "content_type": header("content-type"),
        "api_key": header("x-api-key"),
        "traceparent": header("traceparent"),
        "body": serde_json::from_slice::<Value>(&body).unwrap_or(Value::Null),
    });
    seen.requests.lock().unwrap().push(req.clone());
    Json(json!({ "received": req, "reply": "thanks" }))
}

/// Starts the test server and returns its base URL.
async fn server() -> (String, Arc<Seen>) {
    let seen = Arc::new(Seen::default());
    let app = Router::new()
        .route("/echo/{*rest}", any(record))
        .route("/text", get(|| async { "plain text, not JSON" }))
        .route(
            "/status/{code}",
            any(|Path(code): Path<u16>| async move {
                (
                    StatusCode::from_u16(code).unwrap(),
                    Json(json!({ "code": code })),
                )
            }),
        )
        .route(
            "/slow",
            any(|| async {
                tokio::time::sleep(Duration::from_secs(3)).await;
                "late"
            }),
        )
        .route("/big", get(|| async { "x".repeat(2 * 1024 * 1024) }))
        .route(
            "/flaky",
            any(|State(seen): State<Arc<Seen>>| async move {
                let left = seen.flaky_failures_left.load(Ordering::SeqCst);
                if left > 0 {
                    seen.flaky_failures_left.store(left - 1, Ordering::SeqCst);
                    StatusCode::SERVICE_UNAVAILABLE.into_response()
                } else {
                    Json(json!({ "finally": true })).into_response()
                }
            }),
        )
        .route(
            "/redirect-away",
            get(|| async { Redirect::temporary("http://not-allowed.invalid/x") }),
        )
        .route(
            "/redirect-home",
            get(|| async { Redirect::temporary("/echo/after-redirect") }),
        )
        .with_state(seen.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (format!("http://{addr}"), seen)
}

fn registry(policy: HttpPolicy) -> Registry {
    let mut r = Registry::with_builtins();
    register_http_request(&mut r, policy);
    r
}

/// A workflow: call -> respond(data) on ok, -> failed(data) on error.
fn engine_for(params: Value, policy: HttpPolicy, timeout_ms: u64) -> Result<Engine, String> {
    let cfg = json!({
        "default_timeout_ms": timeout_ms,
        "workflows": { "w": {
            "start": "call",
            "units": {
                "call": { "type": "http_request", "params": params, "routes": { "ok": "done", "error": "failed" } },
                "done": { "type": "respond" },
                "failed": { "type": "respond", "params": { "body": { "failed": true }, "include_data": true } }
            }
        } }
    });
    let cfg: EngineConfig = common::triggered(serde_json::from_value(cfg).unwrap());
    Engine::new(&cfg, &registry(policy)).map_err(|e| e.to_string())
}

async fn run(params: Value, request: Value) -> RunResult {
    engine_for(params, HttpPolicy::default(), 10_000)
        .unwrap()
        .run("w", request)
        .await
        .unwrap()
}

#[tokio::test]
async fn posts_templated_json_and_routes_ok() {
    let (base, seen) = server().await;
    std::env::set_var("WORKFLOW_SECRET_HTTP_TEST_KEY", "k-123");
    let r = run(
        json!({
            "url": format!("{base}/echo/orders/{{{{request.order.id}}}}?token=hidden"),
            "headers": { "x-api-key": "{{env.WORKFLOW_SECRET_HTTP_TEST_KEY}}" },
            "body": { "id": "{{request.order.id}}", "amount": "{{request.amount}}", "note": "order {{request.order.id}}" },
            "save_as": "partner"
        }),
        json!({ "order": { "id": "A1" }, "amount": 12.5 }),
    )
    .await;

    let sent = &seen.requests.lock().unwrap()[0];
    assert_eq!(sent["method"], "POST");
    assert_eq!(sent["path"], "/echo/orders/A1");
    assert_eq!(sent["content_type"], "application/json");
    assert_eq!(sent["api_key"], "k-123");
    assert_eq!(
        sent["body"],
        json!({ "id": "A1", "amount": 12.5, "note": "order A1" })
    );

    assert_eq!(r.trace.units(), ["trigger", "call", "done"]);
    let step = &r.trace.steps[1];
    assert_eq!(step.route.as_deref(), Some("ok"));
    let partner = &r.output.as_ref().unwrap()["partner"];
    assert_eq!(partner["ok"], true);
    assert_eq!(partner["status"], 200);
    assert_eq!(partner["attempts"], 1);
    assert_eq!(partner["body"]["reply"], "thanks");
    // The log names the call without its query string or headers.
    let log = &step.logs[0].message;
    assert!(
        log.starts_with(&format!("POST {base}/echo/orders/A1 -> 200 in ")),
        "{log}"
    );
    assert!(!log.contains("hidden") && !log.contains("k-123"), "{log}");
}

#[tokio::test]
async fn other_methods_and_text_answers() {
    let (base, seen) = server().await;
    let r = run(
        json!({ "url": format!("{base}/echo/x"), "method": "get" }),
        Value::Null,
    )
    .await;
    assert_eq!(seen.requests.lock().unwrap()[0]["method"], "GET");
    assert_eq!(
        seen.requests.lock().unwrap()[0]["content_type"],
        Value::Null
    );
    assert_eq!(r.output.unwrap()["http_response"]["ok"], true);

    let r = run(
        json!({ "url": format!("{base}/text"), "method": "GET" }),
        Value::Null,
    )
    .await;
    assert_eq!(
        r.output.unwrap()["http_response"]["body"],
        "plain text, not JSON"
    );

    let r = run(
        json!({ "url": format!("{base}/redirect-home"), "method": "GET" }),
        Value::Null,
    )
    .await;
    assert_eq!(
        r.output.unwrap()["http_response"]["body"]["received"]["path"],
        "/echo/after-redirect"
    );
}

#[tokio::test]
async fn error_statuses_route_to_error_with_the_answer() {
    let (base, _) = server().await;
    for code in [404, 422, 500] {
        let r = run(
            json!({ "url": format!("{base}/status/{code}") }),
            Value::Null,
        )
        .await;
        assert_eq!(r.trace.units(), ["trigger", "call", "failed"], "{code}");
        let out = r.output.unwrap();
        assert_eq!(out["failed"], true);
        let resp = &out["data"]["http_response"];
        assert_eq!(resp["ok"], false);
        assert_eq!(resp["status"], code);
        assert_eq!(resp["body"]["code"], code);
        assert!(resp.get("error").is_none());
    }
}

#[tokio::test]
async fn connection_errors_and_timeouts_route_to_error() {
    let (base, _) = server().await;
    // Nothing listens on port 1.
    let r = run(json!({ "url": "http://127.0.0.1:1/x" }), Value::Null).await;
    let resp = &r.output.unwrap()["data"]["http_response"];
    assert_eq!(resp["ok"], false);
    assert_eq!(resp["status"], Value::Null);
    assert!(
        resp["error"]
            .as_str()
            .unwrap()
            .starts_with("could not connect"),
        "{resp}"
    );

    let started = std::time::Instant::now();
    let r = run(
        json!({ "url": format!("{base}/slow"), "timeout_ms": 200 }),
        Value::Null,
    )
    .await;
    assert!(started.elapsed() < Duration::from_secs(2));
    let resp = &r.output.unwrap()["data"]["http_response"];
    assert!(
        resp["error"].as_str().unwrap().starts_with("timed out"),
        "{resp}"
    );
}

#[tokio::test]
async fn the_workflow_timeout_caps_the_call() {
    let (base, _) = server().await;
    let engine = engine_for(
        json!({ "url": format!("{base}/slow"), "timeout_ms": 60000 }),
        HttpPolicy::default(),
        300,
    )
    .unwrap();
    let started = std::time::Instant::now();
    let err = engine.run("w", Value::Null).await.unwrap_err();
    assert!(started.elapsed() < Duration::from_secs(2));
    assert!(
        matches!(err.error, EngineError::TimedOut { .. }),
        "{}",
        err.error
    );
}

#[tokio::test]
async fn retries_connection_errors_and_5xx() {
    let (base, seen) = server().await;
    seen.flaky_failures_left.store(2, Ordering::SeqCst);
    let r = run(
        json!({ "url": format!("{base}/flaky"), "retries": 2, "retry_backoff_ms": 10 }),
        Value::Null,
    )
    .await;
    let out = r.output.unwrap();
    assert_eq!(out["http_response"]["ok"], true);
    assert_eq!(out["http_response"]["attempts"], 3);
    let logs: Vec<_> = r.trace.steps[1]
        .logs
        .iter()
        .map(|l| l.message.clone())
        .collect();
    assert_eq!(logs.len(), 3, "{logs:?}");
    assert!(
        logs[0].contains("status 503; retrying in 10 ms"),
        "{logs:?}"
    );
    assert!(logs[1].contains("retrying in 20 ms"), "{logs:?}");

    // 4xx is not retried.
    let r = run(
        json!({ "url": format!("{base}/status/400"), "retries": 3, "retry_backoff_ms": 10 }),
        Value::Null,
    )
    .await;
    assert_eq!(r.output.unwrap()["data"]["http_response"]["attempts"], 1);
}

#[tokio::test]
async fn oversized_answers_are_errors() {
    let (base, _) = server().await;
    let r = run(
        json!({ "url": format!("{base}/big"), "method": "GET" }),
        Value::Null,
    )
    .await;
    let resp = &r.output.unwrap()["data"]["http_response"];
    assert_eq!(resp["error"], "response larger than 1048576 bytes");
}

#[tokio::test]
async fn allowed_hosts_are_enforced_including_redirects() {
    let (base, _) = server().await;
    let only_local = || HttpPolicy {
        allowed_hosts: Some(vec!["127.0.0.1".into()]),
        ..HttpPolicy::default()
    };

    // A fixed URL is checked when the config is loaded.
    let err = engine_for(
        json!({ "url": "https://evil.example/x" }),
        only_local(),
        5000,
    )
    .err()
    .unwrap();
    assert!(
        err.contains("host `evil.example` is not in HTTP_UNIT_ALLOWED_HOSTS"),
        "{err}"
    );

    // A templated URL is checked when it is built: the run fails.
    let engine = engine_for(json!({ "url": "{{request.url}}" }), only_local(), 5000).unwrap();
    let err = engine
        .run("w", json!({ "url": "https://evil.example/x" }))
        .await
        .unwrap_err();
    assert!(err
        .error
        .to_string()
        .contains("is not in HTTP_UNIT_ALLOWED_HOSTS"));
    assert_eq!(err.trace.steps[1].status, StepStatus::Failed);

    // Redirects to other hosts are refused.
    let engine = engine_for(
        json!({ "url": format!("{base}/redirect-away"), "method": "GET" }),
        only_local(),
        5000,
    )
    .unwrap();
    let r = engine.run("w", Value::Null).await.unwrap();
    let resp = &r.output.unwrap()["data"]["http_response"];
    assert!(
        resp["error"]
            .as_str()
            .unwrap()
            .starts_with("redirect refused"),
        "{resp}"
    );

    // Wildcards.
    let p = HttpPolicy {
        allowed_hosts: Some(vec!["*.example.com".into()]),
        ..HttpPolicy::default()
    };
    for (url, ok) in [
        ("https://example.com/", true),
        ("https://api.example.com/", true),
        ("https://badexample.com/", false),
        ("https://example.com.evil.io/", false),
    ] {
        assert_eq!(p.allows(&url.parse().unwrap()), ok, "{url}");
    }
}

#[tokio::test]
async fn bad_params_are_rejected_at_load() {
    for (params, msg) in [
        (json!({}), "missing field `url`"),
        (json!({ "url": "not a url" }), "invalid url"),
        (json!({ "url": "ftp://x/y" }), "must be http or https"),
        (
            json!({ "url": "http://x/", "method": "TRACE" }),
            "method must be",
        ),
        (
            json!({ "url": "http://x/", "retries": 9 }),
            "retries must be at most 5",
        ),
        (
            json!({ "url": "http://x/", "timeout_ms": 0 }),
            "timeout_ms must be between",
        ),
        (
            json!({ "url": "http://x/", "headers": { "bad header": "v" } }),
            "invalid header name",
        ),
        (
            json!({ "url": "http://x/", "bodyy": {} }),
            "unknown field `bodyy`",
        ),
    ] {
        let err = engine_for(params.clone(), HttpPolicy::default(), 5000)
            .err()
            .unwrap();
        assert!(err.contains(msg), "{params}: {err}");
    }
}

#[tokio::test]
async fn missing_placeholders_fail_the_run_before_calling() {
    let (base, seen) = server().await;
    let engine = engine_for(
        json!({ "url": format!("{base}/echo/x"), "body": { "id": "{{request.nope}}" } }),
        HttpPolicy::default(),
        5000,
    )
    .unwrap();
    let err = engine.run("w", json!({})).await.unwrap_err();
    assert!(
        err.error
            .to_string()
            .contains("placeholder `{{request.nope}}` has no value"),
        "{}",
        err.error
    );
    assert!(seen.requests.lock().unwrap().is_empty());
}

#[tokio::test]
async fn is_listed_in_the_unit_types() {
    let types = Registry::with_builtins().unit_types();
    let t = types.iter().find(|t| t.name == "http_request").unwrap();
    assert_eq!(t.routes, ["ok", "error"]);
    assert_eq!(t.params_example["method"], "POST");
}
