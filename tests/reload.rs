//! POST /admin/reload with a YAML file as the config source.

mod common;

use std::{path::Path, time::Duration};

use async_trait::async_trait;
use axum::{body::Body, http::Request, Router};
use http_body_util::BodyExt;
use serde::Deserialize;
use serde_json::{json, Value};
use tower::ServiceExt;
use workflow_engine::{
    config::ConfigSource,
    server::{self, ServerOptions},
    Context, Engine, LiveEngine, Registry, WorkflowUnit,
};

const V1: &str = r#"
workflows:
  keep:
    start: a
    units:
      a: { type: respond, params: { body: "v1" } }
  change:
    start: a
    units:
      a: { type: respond, params: { body: "old" } }
  drop:
    start: a
    units:
      a: { type: end }
  slow:
    start: nap
    units:
      nap: { type: sleep, next: done }
      done: { type: respond, params: { body: "finished on v1" } }
"#;

const V2: &str = r#"
workflows:
  keep:
    start: a
    units:
      a: { type: respond, params: { body: "v1" } }
  change:
    start: a
    units:
      a: { type: respond, params: { body: "new" } }
  fresh:
    start: a
    units:
      a: { type: end }
"#;

/// Sleeps 300 ms, to have a run in progress during a reload.
#[derive(Deserialize)]
struct Sleep {}

#[async_trait]
impl WorkflowUnit for Sleep {
    async fn run(&self, _ctx: &mut Context) -> anyhow::Result<()> {
        tokio::time::sleep(Duration::from_millis(300)).await;
        Ok(())
    }
}

fn registry() -> Registry {
    let mut r = Registry::with_builtins();
    r.register::<Sleep>("sleep");
    r
}

async fn app(path: &Path, token: Option<&str>) -> Router {
    let live = LiveEngine::load(ConfigSource::File(path.to_owned()), registry())
        .await
        .unwrap();
    server::router_with(
        live,
        ServerOptions {
            admin_token: token.map(String::from),
        },
    )
}

async fn call(app: &Router, req: Request<Body>) -> (u16, Value) {
    let res = app.clone().oneshot(req).await.unwrap();
    let status = res.status().as_u16();
    let bytes = res.into_body().collect().await.unwrap().to_bytes();
    (status, serde_json::from_slice(&bytes).unwrap())
}

fn reload_req(token: Option<&str>) -> Request<Body> {
    let mut req = Request::post("/admin/reload");
    if let Some(t) = token {
        req = req.header("authorization", format!("Bearer {t}"));
    }
    req.body(Body::empty()).unwrap()
}

async fn names(app: &Router) -> Vec<String> {
    let (_, body) = call(app, Request::get("/workflows").body(Body::empty()).unwrap()).await;
    body["workflows"]
        .as_array()
        .unwrap()
        .iter()
        .map(|w| w["name"].as_str().unwrap().to_string())
        .collect()
}

async fn run(app: &Router, workflow: &str) -> (u16, Value) {
    let req = Request::post("/run")
        .header("content-type", "application/json")
        .body(Body::from(json!({ "workflow": workflow }).to_string()))
        .unwrap();
    call(app, req).await
}

#[tokio::test]
async fn reload_reports_and_applies_changes() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("workflows.yaml");
    std::fs::write(&path, common::yaml_text(V1)).unwrap();
    let app = app(&path, None).await;

    // Nothing changed yet.
    let (status, body) = call(&app, reload_req(None)).await;
    assert_eq!(status, 200);
    assert_eq!(body["source"], format!("file {}", path.display()));
    assert_eq!(body["added"], json!([]));
    assert_eq!(body["removed"], json!([]));
    assert_eq!(body["changed"], json!([]));

    std::fs::write(&path, common::yaml_text(V2)).unwrap();
    let (status, body) = call(&app, reload_req(None)).await;
    assert_eq!(status, 200);
    assert_eq!(body["workflows"], json!(["keep", "change", "fresh"]));
    assert_eq!(body["added"], json!(["fresh"]));
    assert_eq!(body["removed"], json!(["drop", "slow"]));
    assert_eq!(body["changed"], json!(["change"]));

    assert_eq!(names(&app).await, ["keep", "change", "fresh"]);
    assert_eq!(run(&app, "change").await.1["output"], "new");
    assert_eq!(run(&app, "drop").await.0, 404);
}

#[tokio::test]
async fn bad_config_keeps_the_current_one() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("workflows.yaml");
    std::fs::write(&path, common::yaml_text(V1)).unwrap();
    let app = app(&path, None).await;

    // Valid YAML, invalid workflow.
    std::fs::write(
        &path,
        "workflows: { w: { start: a, units: { a: { type: end, next: nowhere } } } }",
    )
    .unwrap();
    let (status, body) = call(&app, reload_req(None)).await;
    assert_eq!(status, 422);
    assert_eq!(
        body["error"],
        "new config rejected, keeping the current one: workflow `w`, unit `a`: next points to undefined unit `nowhere`"
    );

    // Not YAML at all.
    std::fs::write(&path, "workflows: [").unwrap();
    let (status, body) = call(&app, reload_req(None)).await;
    assert_eq!(status, 422);
    assert!(
        body["error"]
            .as_str()
            .unwrap()
            .contains("invalid config file"),
        "{body}"
    );

    // Unknown unit type.
    std::fs::write(
        &path,
        "workflows: { w: { start: a, units: { a: { type: nope } } } }",
    )
    .unwrap();
    assert_eq!(call(&app, reload_req(None)).await.0, 422);

    // File gone.
    std::fs::remove_file(&path).unwrap();
    let (status, body) = call(&app, reload_req(None)).await;
    assert_eq!(status, 503);
    assert!(body["error"]
        .as_str()
        .unwrap()
        .starts_with("cannot load config: cannot read"));

    assert_eq!(names(&app).await, ["keep", "change", "drop", "slow"]);
}

#[tokio::test]
async fn admin_token_is_required_when_set() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("workflows.yaml");
    std::fs::write(&path, common::yaml_text(V1)).unwrap();
    let app = app(&path, Some("s3cret")).await;

    for token in [None, Some("wrong"), Some("s3cre"), Some("s3cret!")] {
        let (status, body) = call(&app, reload_req(token)).await;
        assert_eq!(status, 401, "{token:?}");
        assert_eq!(body["error"], "missing or wrong admin token");
    }
    assert_eq!(call(&app, reload_req(Some("s3cret"))).await.0, 200);

    // Other endpoints need no token.
    assert_eq!(run(&app, "keep").await.0, 200);
}

#[tokio::test]
async fn runs_in_progress_finish_on_their_config() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("workflows.yaml");
    std::fs::write(&path, common::yaml_text(V1)).unwrap();
    let app = app(&path, None).await;

    let in_flight = tokio::spawn({
        let app = app.clone();
        async move { run(&app, "slow").await }
    });
    tokio::time::sleep(Duration::from_millis(50)).await;

    // V2 removes `slow` while it is running.
    std::fs::write(&path, common::yaml_text(V2)).unwrap();
    assert_eq!(call(&app, reload_req(None)).await.0, 200);
    assert_eq!(run(&app, "slow").await.0, 404);

    let (status, body) = in_flight.await.unwrap();
    assert_eq!(status, 200);
    assert_eq!(body["output"], "finished on v1");
}

#[tokio::test]
async fn reload_without_a_source_is_501() {
    let cfg = common::yaml(V2);
    let app = server::router(Engine::new(&cfg, &registry()).unwrap());
    let (status, body) = call(&app, reload_req(None)).await;
    assert_eq!(status, 501);
    assert!(body["error"].as_str().unwrap().contains("cannot reload"));
}

#[tokio::test]
async fn concurrent_reloads_all_succeed() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("workflows.yaml");
    std::fs::write(&path, common::yaml_text(V1)).unwrap();
    let app = app(&path, None).await;
    std::fs::write(&path, common::yaml_text(V2)).unwrap();

    let results =
        futures_util::future::join_all((0..8).map(|_| call(&app, reload_req(None)))).await;
    assert!(results.iter().all(|(status, _)| *status == 200));
    // Reloads run one at a time: exactly one of them saw the change.
    let saw_change = results
        .iter()
        .filter(|(_, b)| b["added"] == json!(["fresh"]))
        .count();
    assert_eq!(saw_change, 1);
}
