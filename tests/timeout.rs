//! Workflow timeouts: every way a run can take too long gets stopped.

use std::{
    sync::Arc,
    time::{Duration, Instant},
};

use async_trait::async_trait;
use axum::{body::Body, http::Request};
use http_body_util::BodyExt;
use serde::Deserialize;
use serde_json::{json, Value};
use tower::ServiceExt;
use workflow_engine::{
    server, Context, Engine, EngineConfig, EngineError, Registry, StepStatus, Transition,
    WorkflowUnit,
};

/// Logs, then sleeps (awaiting) for `ms`.
#[derive(Deserialize)]
struct Sleep {
    ms: u64,
}

#[async_trait]
impl WorkflowUnit for Sleep {
    async fn run(&self, ctx: &mut Context) -> anyhow::Result<()> {
        ctx.info("going to sleep");
        tokio::time::sleep(Duration::from_millis(self.ms)).await;
        Ok(())
    }
}

/// Blocks its thread without ever awaiting.
#[derive(Deserialize)]
struct Block {
    ms: u64,
}

#[async_trait]
impl WorkflowUnit for Block {
    async fn run(&self, _ctx: &mut Context) -> anyhow::Result<()> {
        std::thread::sleep(Duration::from_millis(self.ms));
        Ok(())
    }
}

/// Spins forever, but checks the deadline like a well-behaved unit should.
#[derive(Deserialize)]
struct Spin {}

#[async_trait]
impl WorkflowUnit for Spin {
    async fn run(&self, ctx: &mut Context) -> anyhow::Result<()> {
        loop {
            ctx.check_deadline()?;
            std::hint::spin_loop();
        }
    }
}

#[derive(Deserialize)]
struct Panic {}

#[async_trait]
impl WorkflowUnit for Panic {
    async fn run(&self, _ctx: &mut Context) -> anyhow::Result<()> {
        panic!("boom");
    }
}

#[derive(Deserialize)]
struct Noop {}
impl WorkflowUnit for Noop {}

/// Returns `Output(remaining ms)`.
#[derive(Deserialize)]
struct Remaining {}

#[async_trait]
impl WorkflowUnit for Remaining {
    async fn next(&self, ctx: &Context) -> anyhow::Result<Transition> {
        let left = ctx.remaining().unwrap().as_millis() as u64;
        Ok(Transition::Output(json!(left)))
    }
}

const CONFIG: &str = r#"
default_timeout_ms: 5000
workflows:
  slow:
    start: first
    timeout_ms: 100
    units:
      first: { type: noop, next: nap }
      nap: { type: sleep, params: { ms: 10000 }, next: never }
      never: { type: noop }
  blocking:
    start: block
    timeout_ms: 100
    units:
      block: { type: block, params: { ms: 1500 } }
  spinning:
    start: spin
    timeout_ms: 100
    units:
      spin: { type: spin }
  looping:
    start: a
    timeout_ms: 100
    max_steps: 1000000000
    units:
      a: { type: noop, next: b }
      b: { type: noop, next: a }
  panicking:
    start: p
    units:
      p: { type: panic }
  defaulted:
    start: r
    units:
      r: { type: remaining }
"#;

fn engine() -> Engine {
    let mut r = Registry::with_builtins();
    r.register::<Sleep>("sleep")
        .register::<Block>("block")
        .register::<Spin>("spin")
        .register::<Panic>("panic")
        .register::<Noop>("noop")
        .register::<Remaining>("remaining");
    Engine::new(&EngineConfig::from_yaml_str(CONFIG).unwrap(), &r).unwrap()
}

#[tokio::test]
async fn awaiting_unit_is_cancelled_with_partial_trace() {
    let started = Instant::now();
    let err = engine().run("slow", Value::Null).await.unwrap_err();
    assert!(started.elapsed() < Duration::from_secs(2));

    assert!(matches!(
        err.error,
        EngineError::TimedOut { timeout_ms: 100, unit: Some(ref u) } if u == "nap"
    ));
    assert_eq!(
        err.error.to_string(),
        "workflow timed out after 100 ms while running unit `nap`"
    );
    assert_eq!(err.trace.units(), ["first", "nap"]);
    assert_eq!(err.trace.steps[0].status, StepStatus::Ok);

    let nap = &err.trace.steps[1];
    assert_eq!(nap.status, StepStatus::Failed);
    assert_eq!(nap.kind, "sleep");
    assert!(nap.duration_ms >= 90.0, "{}", nap.duration_ms);
    // Logs written before the timeout are kept.
    assert_eq!(nap.logs[0].message, "going to sleep");
    assert_eq!(nap.error.as_deref(), Some(err.error.to_string().as_str()));
}

/// A unit that blocks its thread cannot be stopped, but with a spare worker
/// thread the request is still answered on time.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn blocking_unit_does_not_hold_up_the_reply() {
    let started = Instant::now();
    let err = engine().run("blocking", Value::Null).await.unwrap_err();
    assert!(started.elapsed() < Duration::from_millis(1000));
    assert!(matches!(err.error, EngineError::TimedOut { unit: Some(ref u), .. } if u == "block"));
}

#[tokio::test]
async fn unit_checking_the_deadline_stops_itself() {
    let err = engine().run("spinning", Value::Null).await.unwrap_err();
    assert!(matches!(err.error, EngineError::TimedOut { unit: Some(ref u), .. } if u == "spin"));
    assert_eq!(err.trace.steps[0].status, StepStatus::Failed);
}

#[tokio::test]
async fn config_loop_of_quick_units_is_stopped() {
    let started = Instant::now();
    let err = engine().run("looping", Value::Null).await.unwrap_err();
    assert!(started.elapsed() < Duration::from_secs(2));
    assert!(matches!(
        err.error,
        EngineError::TimedOut {
            timeout_ms: 100,
            ..
        }
    ));
    assert!(err.trace.steps.len() > 2);
}

#[tokio::test]
async fn panicking_unit_fails_only_its_run() {
    let err = engine().run("panicking", Value::Null).await.unwrap_err();
    assert_eq!(err.error.to_string(), "unit `p` panicked: boom");
    assert_eq!(err.trace.units(), ["p"]);
    assert_eq!(err.trace.steps[0].status, StepStatus::Failed);
}

#[tokio::test]
async fn default_timeout_applies_and_units_can_read_it() {
    let r = engine().run("defaulted", Value::Null).await.unwrap();
    let left = r.output.unwrap().as_u64().unwrap();
    assert!(left > 4000 && left <= 5000, "{left}");
}

#[test]
fn timeouts_are_listed_and_validated() {
    let e = engine();
    assert_eq!(e.workflow("slow").unwrap().timeout_ms, 100);
    assert_eq!(e.workflow("defaulted").unwrap().timeout_ms, 5000);
    let info = e.workflows();
    assert_eq!(
        info.iter()
            .find(|w| w.name == "panicking")
            .unwrap()
            .timeout_ms,
        5000
    );

    // Without default_timeout_ms the default is 30 s.
    let cfg =
        EngineConfig::from_yaml_str("workflows: { w: { start: a, units: { a: { type: end } } } }")
            .unwrap();
    let e = Engine::new(&cfg, &Registry::with_builtins()).unwrap();
    assert_eq!(e.workflow("w").unwrap().timeout_ms, 30_000);

    let cfg = EngineConfig::from_yaml_str(
        "workflows: { w: { start: a, timeout_ms: 0, units: { a: { type: end } } } }",
    )
    .unwrap();
    let msg = Engine::new(&cfg, &Registry::with_builtins())
        .err()
        .unwrap()
        .to_string();
    assert_eq!(msg, "workflow `w`: timeout_ms must be at least 1");
}

#[tokio::test]
async fn http_timeout_is_504_and_panic_is_500() {
    let app = server::router(Arc::new(engine()));
    for (workflow, status) in [("slow", 504), ("panicking", 500)] {
        let req = Request::post("/run")
            .header("content-type", "application/json")
            .body(Body::from(json!({ "workflow": workflow }).to_string()))
            .unwrap();
        let res = app.clone().oneshot(req).await.unwrap();
        assert_eq!(res.status().as_u16(), status, "{workflow}");
        let body: Value =
            serde_json::from_slice(&res.into_body().collect().await.unwrap().to_bytes()).unwrap();
        assert!(body["error"].is_string());
        assert!(!body["trace"]["steps"].as_array().unwrap().is_empty());
    }
}
