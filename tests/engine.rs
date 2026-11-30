use async_trait::async_trait;
use serde::Deserialize;
use serde_json::{json, Value};
use workflow_engine::{
    Context, Engine, EngineConfig, EngineError, Registry, RunOutcome, Transition, WorkflowUnit,
};

fn engine(yaml: &str, registry: &Registry) -> Engine {
    Engine::new(&EngineConfig::from_yaml_str(yaml).unwrap(), registry).unwrap()
}

fn config_error(yaml: &str) -> String {
    let cfg = EngineConfig::from_yaml_str(yaml).unwrap();
    Engine::new(&cfg, &Registry::with_builtins())
        .err()
        .unwrap()
        .to_string()
}

fn sample() -> Engine {
    let yaml = std::fs::read_to_string("config/workflows.yaml").unwrap();
    engine(&yaml, &Registry::with_builtins())
}

#[tokio::test]
async fn low_amount_is_approved() {
    let r = sample()
        .run("order_approval", json!({"customer_id": "c1", "amount": 50}))
        .await
        .unwrap();
    assert_eq!(r.outcome, RunOutcome::Output);
    assert_eq!(r.output, Some(json!({"status": "approved"})));
    assert_eq!(r.trace, ["validate", "check_amount", "approve", "respond"]);
}

#[tokio::test]
async fn high_amount_goes_to_review() {
    let r = sample()
        .run(
            "order_approval",
            json!({"customer_id": "c1", "amount": 5000}),
        )
        .await
        .unwrap();
    assert_eq!(r.output, Some(json!({"status": "pending_review"})));
    assert_eq!(
        r.trace,
        ["validate", "check_amount", "manual_review", "respond"]
    );
}

#[tokio::test]
async fn missing_fields_are_rejected() {
    let r = sample()
        .run("order_approval", json!({"amount": 5}))
        .await
        .unwrap();
    assert_eq!(
        r.output,
        Some(json!({"status": "rejected", "data": {"missing_fields": ["customer_id"]}}))
    );
    assert_eq!(r.trace, ["validate", "reject"]);
}

#[tokio::test]
async fn end_returns_no_output() {
    let r = sample().run("audit_log", Value::Null).await.unwrap();
    assert_eq!(r.outcome, RunOutcome::Ended);
    assert_eq!(r.output, None);
    assert_eq!(r.trace, ["mark", "done"]);
}

#[tokio::test]
async fn unknown_workflow() {
    let err = sample().run("nope", Value::Null).await.unwrap_err();
    assert!(matches!(err, EngineError::UnknownWorkflow(_)));
}

#[tokio::test]
async fn unit_error_is_reported_with_trace() {
    let err = sample()
        .run(
            "order_approval",
            json!({"customer_id": "c1", "amount": "lots"}),
        )
        .await
        .unwrap_err();
    assert!(matches!(err, EngineError::UnitFailed { ref unit, .. } if unit == "check_amount"));
    assert_eq!(err.trace(), ["validate", "check_amount"]);
}

/// A unit that overrides only `next`, picking a branch from the input.
#[derive(Deserialize)]
struct Pick {}

#[async_trait]
impl WorkflowUnit for Pick {
    async fn next(&self, ctx: &Context) -> anyhow::Result<Transition> {
        Ok(Transition::goto(ctx.input["go"].as_str().unwrap_or("")))
    }
}

/// A unit that overrides nothing: runs, then follows `next` or ends.
#[derive(Deserialize)]
struct Noop {}
impl WorkflowUnit for Noop {}

fn custom_registry() -> Registry {
    let mut r = Registry::with_builtins();
    r.register::<Pick>("pick").register::<Noop>("noop");
    r
}

const BRANCHING: &str = r#"
workflows:
  w:
    start: a
    units:
      a: { type: pick, routes: { left: b, right: c } }
      b: { type: respond, params: { body: "went b" } }
      c: { type: noop }
"#;

#[tokio::test]
async fn custom_unit_chooses_branch() {
    let e = engine(BRANCHING, &custom_registry());

    let r = e.run("w", json!({"go": "left"})).await.unwrap();
    assert_eq!(r.output, Some(json!("went b")));

    // `noop` has no `next`, so the run ends with no output.
    let r = e.run("w", json!({"go": "right"})).await.unwrap();
    assert_eq!(r.outcome, RunOutcome::Ended);
    assert_eq!(r.trace, ["a", "c"]);

    let err = e.run("w", json!({"go": "up"})).await.unwrap_err();
    assert!(matches!(err, EngineError::UnknownRoute { ref label, .. } if label == "up"));
}

#[tokio::test]
async fn loops_are_capped() {
    let yaml = r#"
workflows:
  w:
    start: a
    max_steps: 5
    units:
      a: { type: noop, next: b }
      b: { type: noop, next: a }
"#;
    let err = engine(yaml, &custom_registry())
        .run("w", Value::Null)
        .await
        .unwrap_err();
    assert!(matches!(
        err,
        EngineError::MaxStepsExceeded { max_steps: 5, .. }
    ));
    assert_eq!(err.trace().len(), 5);
}

#[test]
fn config_is_validated() {
    let msg = config_error("workflows: { w: { start: x, units: { a: { type: end } } } }");
    assert!(msg.contains("start unit `x`"), "{msg}");

    let msg = config_error("workflows: { w: { start: a, units: { a: { type: end, next: z } } } }");
    assert!(msg.contains("undefined unit `z`"), "{msg}");

    let msg = config_error(
        "workflows: { w: { start: a, units: { a: { type: end, routes: { y: z } } } } }",
    );
    assert!(msg.contains("routes.y"), "{msg}");

    let msg = config_error("workflows: { w: { start: a, units: { a: { type: magic } } } }");
    assert!(msg.contains("unknown unit type `magic`"), "{msg}");

    let msg = config_error(
        "workflows: { w: { start: a, units: { a: { type: threshold, params: { field: x } } } } }",
    );
    assert!(msg.contains("invalid params"), "{msg}");
}
