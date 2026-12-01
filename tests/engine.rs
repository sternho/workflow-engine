mod common;

use async_trait::async_trait;
use serde::Deserialize;
use serde_json::{json, Value};
use workflow_engine::{
    Context, Engine, EngineConfig, EngineError, LogLevel, Registry, RunOutcome, StepStatus,
    Transition, WorkflowUnit,
};

fn engine(yaml: &str, registry: &Registry) -> Engine {
    Engine::new(&common::yaml(yaml), registry).unwrap()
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
    assert_eq!(
        r.trace.units(),
        ["trigger", "validate", "check_amount", "approve", "respond"]
    );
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
        r.trace.units(),
        [
            "trigger",
            "validate",
            "check_amount",
            "manual_review",
            "respond"
        ]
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
        Some(json!({"status": "rejected", "data": {"validation_errors": [
            {"field": "customer_id", "message": "is required"}
        ]}}))
    );
    assert_eq!(r.trace.units(), ["trigger", "validate", "reject"]);
}

#[tokio::test]
async fn invalid_fields_are_rejected() {
    let r = sample()
        .run("order_approval", json!({"customer_id": "", "amount": 5}))
        .await
        .unwrap();
    assert_eq!(
        r.output,
        Some(json!({"status": "rejected", "data": {"validation_errors": [
            {"field": "customer_id", "message": "must have at least 1 characters or items"}
        ]}}))
    );
}

const VALIDATE: &str = r#"
workflows:
  v:
    start: check
    units:
      check:
        type: validate
        params:
          required: [name]
          rules:
            name:  { type: string, min_length: 2, max_length: 5 }
            age:   { type: integer, min: 0, max: 150 }
            tags:  { type: array, max_length: 2 }
            plan:  { one_of: [free, pro] }
        routes: { ok: ok, invalid: bad }
      ok: { type: respond, params: { body: ok } }
      bad: { type: respond }
"#;

async fn validate(request: Value) -> Value {
    engine(VALIDATE, &Registry::with_builtins())
        .run("v", request)
        .await
        .unwrap()
        .output
        .unwrap()
}

#[tokio::test]
async fn validate_passes_a_valid_request() {
    let out = validate(json!({"name": "ann", "age": 30, "tags": ["a"], "plan": "pro"})).await;
    assert_eq!(out, json!("ok"));
    // Optional fields may be left out or null.
    let out = validate(json!({"name": "ann", "age": null})).await;
    assert_eq!(out, json!("ok"));
}

#[tokio::test]
async fn validate_reports_every_failing_field() {
    let out = validate(json!({"age": 1.5, "tags": [1, 2, 3], "plan": "gold"})).await;
    assert_eq!(
        out["validation_errors"],
        json!([
            {"field": "name", "message": "is required"},
            {"field": "age", "message": "must be an integer"},
            {"field": "tags", "message": "must have at most 2 characters or items"},
            {"field": "plan", "message": "must be one of [\"free\",\"pro\"]"},
        ])
    );
}

#[tokio::test]
async fn validate_checks_type_range_and_length() {
    for (request, error) in [
        (
            json!({"name": 7}),
            json!({"field": "name", "message": "must be a string"}),
        ),
        (
            json!({"name": "a"}),
            json!({"field": "name", "message": "must have at least 2 characters or items"}),
        ),
        (
            json!({"name": "abcdef"}),
            json!({"field": "name", "message": "must have at most 5 characters or items"}),
        ),
        (
            json!({"name": "ann", "age": 151}),
            json!({"field": "age", "message": "must be at most 150"}),
        ),
    ] {
        let out = validate(request.clone()).await;
        assert_eq!(out["validation_errors"], json!([error]), "{request}");
    }
}

#[test]
fn validate_rejects_unknown_rule_params() {
    let err = config_error(
        r#"
workflows:
  v:
    start: check
    units:
      check:
        type: validate
        params: { rules: { name: { kind: string } } }
"#,
    );
    assert!(err.contains("invalid params"), "{err}");
}

#[tokio::test]
async fn require_fields_still_works() {
    let yaml = r#"
workflows:
  r:
    start: check
    units:
      check:
        type: require_fields
        params: { fields: [a, b] }
        routes: { ok: done, missing: done }
      done: { type: respond }
"#;
    let r = engine(yaml, &Registry::with_builtins())
        .run("r", json!({"a": 1}))
        .await
        .unwrap();
    assert_eq!(r.output, Some(json!({"missing_fields": ["b"]})));
    assert_eq!(r.trace.steps[1].route.as_deref(), Some("missing"));
}

#[tokio::test]
async fn end_returns_no_output() {
    let r = sample().run("audit_log", Value::Null).await.unwrap();
    assert_eq!(r.outcome, RunOutcome::Ended);
    assert_eq!(r.output, None);
    assert_eq!(r.trace.units(), ["trigger", "mark", "done"]);
}

#[tokio::test]
async fn unknown_workflow() {
    let err = sample().run("nope", Value::Null).await.unwrap_err();
    assert!(matches!(err.error, EngineError::UnknownWorkflow(_)));
    assert!(err.trace.steps.is_empty());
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
    assert!(
        matches!(err.error, EngineError::UnitFailed { ref unit, .. } if unit == "check_amount")
    );
    assert_eq!(err.trace.units(), ["trigger", "validate", "check_amount"]);
}

/// A unit that overrides only `next`, picking a branch from the request.
#[derive(Deserialize)]
struct Pick {}

#[async_trait]
impl WorkflowUnit for Pick {
    async fn next(&self, ctx: &Context) -> anyhow::Result<Transition> {
        Ok(Transition::goto(ctx.request["go"].as_str().unwrap_or("")))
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
    assert_eq!(r.trace.units(), ["trigger", "a", "c"]);

    let err = e.run("w", json!({"go": "up"})).await.unwrap_err();
    assert!(matches!(err.error, EngineError::UnknownRoute { ref label, .. } if label == "up"));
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
        err.error,
        EngineError::MaxStepsExceeded { max_steps: 5 }
    ));
    assert_eq!(err.trace.steps.len(), 5);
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

#[tokio::test]
async fn trace_has_timing_transitions_and_logs() {
    let r = sample()
        .run(
            "order_approval",
            json!({"customer_id": "c1", "amount": 5000}),
        )
        .await
        .unwrap();
    let t = &r.trace;
    assert!(t.started_at_unix_ms > 0);
    assert!(t.duration_ms >= t.steps.iter().map(|s| s.duration_ms).sum::<f64>());

    let check = &t.steps[2];
    assert_eq!(check.unit, "check_amount");
    assert_eq!(check.kind, "threshold");
    assert_eq!(check.status, StepStatus::Ok);
    assert_eq!(check.transition, Some("goto"));
    assert_eq!(check.route.as_deref(), Some("high"));
    assert_eq!(check.next.as_deref(), Some("manual_review"));
    assert!(check.start_ms >= t.steps[1].start_ms);
    assert_eq!(check.logs.len(), 1);
    assert_eq!(check.logs[0].level, LogLevel::Info);
    assert_eq!(
        check.logs[0].message,
        "amount = 5000, threshold 1000 -> high"
    );

    let last = t.steps.last().unwrap();
    assert_eq!(last.transition, Some("output"));
    assert_eq!(last.next, None);
}

/// Logs from `run` and `next`, then fails.
#[derive(Deserialize)]
struct Noisy {}

#[async_trait]
impl WorkflowUnit for Noisy {
    async fn run(&self, ctx: &mut Context) -> anyhow::Result<()> {
        ctx.info(format!("hello from {}", ctx.unit()));
        ctx.error("something looks wrong, carrying on");
        Ok(())
    }

    async fn next(&self, ctx: &Context) -> anyhow::Result<Transition> {
        ctx.debug("deciding");
        anyhow::bail!("cannot decide")
    }
}

#[tokio::test]
async fn failed_step_keeps_logs_and_error() {
    let yaml =
        "workflows: { w: { start: a, units: { a: { type: noop, next: n }, n: { type: noisy } } } }";
    let mut registry = custom_registry();
    registry.register::<Noisy>("noisy");
    let err = engine(yaml, &registry)
        .run("w", Value::Null)
        .await
        .unwrap_err();

    assert_eq!(err.trace.units(), ["trigger", "a", "n"]);
    let step = &err.trace.steps[2];
    assert_eq!(step.status, StepStatus::Failed);
    assert_eq!(step.transition, None);
    assert_eq!(
        step.error.as_deref(),
        Some("unit `n` failed: cannot decide")
    );
    let logs: Vec<_> = step
        .logs
        .iter()
        .map(|l| (l.level, l.message.as_str()))
        .collect();
    assert_eq!(
        logs,
        [
            (LogLevel::Info, "hello from n"),
            (LogLevel::Error, "something looks wrong, carrying on"),
            (LogLevel::Debug, "deciding"),
        ]
    );
    // Logs belong to the unit that wrote them.
    assert!(err.trace.steps[1].logs.is_empty());
}

#[tokio::test]
async fn unknown_route_is_recorded_on_the_step() {
    let err = engine(BRANCHING, &custom_registry())
        .run("w", json!({"go": "up"}))
        .await
        .unwrap_err();
    let step = &err.trace.steps[1];
    assert_eq!(step.status, StepStatus::Failed);
    assert_eq!(step.transition, Some("goto"));
    assert_eq!(step.route.as_deref(), Some("up"));
    assert_eq!(step.next, None);
}

#[test]
fn definition_lists_unreachable_units() {
    let yaml = r#"
workflows:
  w:
    start: a
    units:
      a: { type: noop, next: b }
      b: { type: end }
      orphan: { type: noop, next: b }
"#;
    let def = engine(yaml, &custom_registry()).workflow("w").unwrap();
    assert_eq!(def.order, ["trigger", "a", "b", "orphan"]);
    assert_eq!(def.unreachable, ["orphan"]);
    assert_eq!(def.edges.len(), 3);
    assert!(engine(yaml, &custom_registry()).workflow("nope").is_none());
}
