//! Checks the spans sent to OpenTelemetry, using an in-memory exporter
//! instead of a collector.
//!
//! Keep only tests that install the tracing subscriber in this file: `tracing`
//! caches per-callsite interest, so a test in the same binary that runs
//! without a subscriber can switch these spans off.

mod common;

use std::sync::Arc;

use axum::{body::Body, http::Request};
use http_body_util::BodyExt;
use opentelemetry::{global, trace::TracerProvider as _, Value as OtelValue};
use opentelemetry_sdk::{
    propagation::TraceContextPropagator,
    trace::{InMemorySpanExporter, SdkTracerProvider, SpanData},
};
use serde_json::{json, Value};
use tower::ServiceExt;
use tracing_subscriber::layer::SubscriberExt as _;
use workflow_engine::{server, Engine, EngineConfig, Registry};

const TRACE_ID: &str = "4bf92f3577b34da6a3ce929d0e0e4736";

fn engine() -> Arc<Engine> {
    let cfg = EngineConfig::from_file("config/workflows.yaml").unwrap();
    Arc::new(Engine::new(&cfg, &Registry::with_builtins()).unwrap())
}

async fn post_run(app: axum::Router, body: Value) -> Value {
    let req = Request::post("/run")
        .header("content-type", "application/json")
        .header("traceparent", format!("00-{TRACE_ID}-00f067aa0ba902b7-01"))
        .body(Body::from(body.to_string()))
        .unwrap();
    let res = app.oneshot(req).await.unwrap();
    let bytes = res.into_body().collect().await.unwrap().to_bytes();
    serde_json::from_slice(&bytes).unwrap()
}

fn attr<'a>(span: &'a SpanData, key: &str) -> Option<&'a OtelValue> {
    span.attributes
        .iter()
        .find(|kv| kv.key.as_str() == key)
        .map(|kv| &kv.value)
}

fn by_name<'a>(spans: &'a [SpanData], name: &str) -> &'a SpanData {
    spans
        .iter()
        .find(|s| s.name == name)
        .unwrap_or_else(|| panic!("no span named {name}"))
}

#[tokio::test]
async fn spans_follow_the_request_and_join_the_callers_trace() {
    global::set_text_map_propagator(TraceContextPropagator::new());
    let exporter = InMemorySpanExporter::default();
    let provider = SdkTracerProvider::builder()
        .with_simple_exporter(exporter.clone())
        .build();
    let subscriber = tracing_subscriber::registry()
        .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("test")));
    let _guard = tracing::subscriber::set_default(subscriber);

    let app = server::router(engine());
    let body = post_run(
        app.clone(),
        json!({"workflow": "order_approval", "request": {"customer_id": "c", "amount": 5000}}),
    )
    .await;
    // The response points at the same trace as the caller's `traceparent`.
    assert_eq!(body["trace"]["trace_id"], TRACE_ID);

    let failed = post_run(
        app,
        json!({"workflow": "order_approval", "request": {"customer_id": "c", "amount": "x"}}),
    )
    .await;
    assert_eq!(failed["trace"]["trace_id"], TRACE_ID);

    provider.force_flush().unwrap();
    let spans = exporter.get_finished_spans().unwrap();
    assert!(spans
        .iter()
        .all(|s| s.span_context.trace_id().to_string() == TRACE_ID));

    // First run: POST /run -> workflow -> one span per unit.
    let ok_spans: Vec<_> = spans.iter().take(7).cloned().collect();
    let http = by_name(&ok_spans, "POST /run");
    let run = by_name(&ok_spans, "workflow order_approval");
    assert_eq!(http.parent_span_id.to_string(), "00f067aa0ba902b7");
    assert!(http.parent_span_is_remote);
    assert_eq!(run.parent_span_id, http.span_context.span_id());
    assert_eq!(
        attr(http, "http.response.status_code"),
        Some(&OtelValue::I64(200))
    );
    assert_eq!(attr(run, "workflow.outcome"), Some(&"output".into()));

    let units = [
        "trigger",
        "validate",
        "check_amount",
        "manual_review",
        "respond",
    ];
    for unit in units {
        let span = by_name(&ok_spans, &format!("unit {unit}"));
        assert_eq!(span.parent_span_id, run.span_context.span_id(), "{unit}");
    }
    let check = by_name(&ok_spans, "unit check_amount");
    assert_eq!(attr(check, "workflow.unit.type"), Some(&"threshold".into()));
    assert_eq!(attr(check, "workflow.unit.route"), Some(&"high".into()));
    assert_eq!(
        attr(check, "workflow.unit.next"),
        Some(&"manual_review".into())
    );
    // The unit's ctx.info(..) shows up as an event on its span.
    assert!(check
        .events
        .iter()
        .any(|e| e.name == "amount = 5000, threshold 1000 -> high"));

    // Second run: the failing unit and the run are marked as errors.
    let failed_spans: Vec<_> = spans.iter().skip(7).cloned().collect();
    let failed_unit = by_name(&failed_spans, "unit check_amount");
    assert!(matches!(
        failed_unit.status,
        opentelemetry::trace::Status::Error { .. }
    ));
    let failed_run = by_name(&failed_spans, "workflow order_approval");
    assert_eq!(attr(failed_run, "workflow.outcome"), Some(&"error".into()));
    let failed_http = by_name(&failed_spans, "POST /run");
    assert_eq!(
        attr(failed_http, "http.response.status_code"),
        Some(&OtelValue::I64(500))
    );
}

#[tokio::test]
async fn http_request_unit_passes_the_trace_on() {
    global::set_text_map_propagator(TraceContextPropagator::new());
    let provider = SdkTracerProvider::builder()
        .with_simple_exporter(InMemorySpanExporter::default())
        .build();
    let subscriber = tracing_subscriber::registry()
        .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("test")));
    let _guard = tracing::subscriber::set_default(subscriber);

    // A service that records the traceparent it receives.
    let received = Arc::new(std::sync::Mutex::new(None::<String>));
    let app = axum::Router::new().route(
        "/hook",
        axum::routing::post({
            let received = received.clone();
            move |headers: axum::http::HeaderMap| async move {
                *received.lock().unwrap() = headers
                    .get("traceparent")
                    .map(|v| v.to_str().unwrap().to_string());
                "ok"
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let cfg: EngineConfig = common::triggered(serde_json::from_value(json!({ "workflows": { "w": {
        "start": "call",
        "units": { "call": { "type": "http_request", "params": { "url": format!("http://{addr}/hook") } } }
    } } }))
    .unwrap());
    let engine = Engine::new(&cfg, &Registry::with_builtins()).unwrap();
    // `call` routes to ok/error with no routes configured: the run fails
    // after the call, which is enough here.
    let run_trace_id = match engine.run("w", Value::Null).await {
        Ok(r) => r.trace.trace_id,
        Err(f) => f.trace.trace_id,
    }
    .expect("the run has a trace id");

    let header = received
        .lock()
        .unwrap()
        .clone()
        .expect("no traceparent sent");
    let parts: Vec<_> = header.split('-').collect();
    assert_eq!(parts.len(), 4, "{header}");
    // The called service sees the run's own trace.
    assert_eq!(parts[1], run_trace_id);
}
