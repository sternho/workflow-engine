//! Creating, changing and deleting workflows through the API.
//!
//! The MongoDB tests are skipped unless `MONGODB_TEST_URI` is set (see
//! tests/mongo.rs).

use std::sync::atomic::{AtomicU32, Ordering};

use axum::{body::Body, http::Request, Router};
use http_body_util::BodyExt;
use mongodb::{bson::doc, Client, Database};
use serde_json::{json, Value};
use tower::ServiceExt;
use workflow_engine::{
    config::{ConfigSource, ImportMode, MongoConfigStore},
    server::{self, ServerOptions},
    EngineConfig, LiveEngine, Registry,
};

async fn send(
    app: &Router,
    method: &str,
    uri: &str,
    body: Option<Value>,
    token: Option<&str>,
) -> (u16, Value) {
    let mut req = Request::builder().method(method).uri(uri);
    if let Some(t) = token {
        req = req.header("authorization", format!("Bearer {t}"));
    }
    let req = match body {
        Some(b) => req
            .header("content-type", "application/json")
            .body(Body::from(b.to_string())),
        None => req.body(Body::empty()),
    }
    .unwrap();
    let res = app.clone().oneshot(req).await.unwrap();
    let status = res.status().as_u16();
    let bytes = res.into_body().collect().await.unwrap().to_bytes();
    let body = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes).unwrap()
    };
    (status, body)
}

fn hello(body: &str) -> Value {
    json!({
        "start": "in",
        "timeout_ms": 2000,
        "units": {
            "in": { "type": "http_trigger", "next": "a" },
            "a": { "type": "set_values", "params": { "values": { "seen": true } }, "next": "b" },
            "b": { "type": "respond", "params": { "body": body } }
        },
        "layout": { "a": { "x": 10.0, "y": 20.0 }, "b": { "x": 10.0, "y": 140.0 }, "gone": { "x": 0.0, "y": 0.0 } }
    })
}

// ---------- YAML file source: read-only, but checks and the palette work ----------

async fn file_app() -> Router {
    let live = LiveEngine::load(
        ConfigSource::File("config/workflows.yaml".into()),
        Registry::with_builtins(),
    )
    .await
    .unwrap();
    server::router(live)
}

#[tokio::test]
async fn unit_types_are_listed_with_their_docs() {
    let (status, body) = send(&file_app().await, "GET", "/unit-types", None, None).await;
    assert_eq!(status, 200);
    let types = body["unit_types"].as_array().unwrap();
    let names: Vec<_> = types.iter().map(|t| t["name"].as_str().unwrap()).collect();
    assert_eq!(
        names,
        [
            "end",
            "http_request",
            "http_trigger",
            "kafka_publish",
            "kafka_trigger",
            "require_fields",
            "respond",
            "set_values",
            "threshold",
            "validate"
        ]
    );
    let category =
        |name: &str| types.iter().find(|t| t["name"] == name).unwrap()["category"].clone();
    for (name, expected) in [
        ("http_trigger", "start"),
        ("kafka_trigger", "start"),
        ("validate", "process"),
        ("http_request", "process"),
        ("respond", "end"),
        ("end", "end"),
        ("kafka_publish", "end"),
    ] {
        assert_eq!(category(name), expected, "{name}");
    }
    let threshold = types.iter().find(|t| t["name"] == "threshold").unwrap();
    assert_eq!(threshold["routes"], json!(["high", "low"]));
    assert_eq!(threshold["ends"], false);
    assert_eq!(threshold["params_example"]["field"], "amount");
    assert!(!threshold["description"].as_str().unwrap().is_empty());
    let respond = types.iter().find(|t| t["name"] == "respond").unwrap();
    assert_eq!(respond["ends"], true);
}

#[tokio::test]
async fn file_source_is_read_only_but_can_check() {
    let app = file_app().await;
    let (_, list) = send(&app, "GET", "/workflows", None, None).await;
    assert_eq!(list["editable"], false);
    assert_eq!(list["source"], "file config/workflows.yaml");

    let (status, stored) = send(&app, "GET", "/workflows/audit_log/config", None, None).await;
    assert_eq!(status, 200);
    assert!(stored.get("version").is_none());
    assert_eq!(stored["config"]["start"], "trigger");

    let (status, body) = send(
        &app,
        "PUT",
        "/workflows/hello?dry_run=true",
        Some(json!({ "config": hello("hi") })),
        None,
    )
    .await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["valid"], true);
    assert_eq!(body["definition"]["order"], json!(["in", "a", "b"]));

    let (status, body) = send(
        &app,
        "PUT",
        "/workflows/hello",
        Some(json!({ "config": hello("hi") })),
        None,
    )
    .await;
    assert_eq!(status, 501);
    assert!(
        body["error"]
            .as_str()
            .unwrap()
            .contains("WORKFLOW_CONFIG_SOURCE=mongodb"),
        "{body}"
    );
    assert_eq!(
        send(&app, "DELETE", "/workflows/audit_log?version=0", None, None)
            .await
            .0,
        501
    );
}

#[tokio::test]
async fn invalid_workflows_are_rejected_with_the_reason() {
    let app = file_app().await;
    let cases = [
        // (name, config, expected error fragment)
        (
            "w",
            json!({ "start": "zz", "units": { "a": { "type": "end" } } }),
            "start unit `zz` is not defined",
        ),
        (
            "w",
            json!({ "start": "a", "units": { "a": { "type": "nope" } } }),
            "unknown unit type `nope`",
        ),
        (
            "w",
            json!({ "start": "a", "units": { "a": { "type": "end", "next": "b" } } }),
            "undefined unit `b`",
        ),
        (
            "w",
            json!({ "start": "a", "units": { "a": { "type": "threshold", "params": {} } } }),
            "invalid params",
        ),
        (
            "w",
            json!({ "start": "a", "unitz": {} }),
            "unknown field `unitz`",
        ),
        (
            "w",
            json!({ "start": "a", "units": { "a": { "type": "set_values", "params": { "values": {} } } } }),
            "is not a start unit",
        ),
        (
            "w",
            json!({ "start": "a", "units": {
                "a": { "type": "http_trigger", "next": "b" },
                "b": { "type": "http_trigger" }
            } }),
            "a workflow has one start unit",
        ),
        (
            "w",
            json!({ "start": "a", "units": {
                "a": { "type": "http_trigger", "next": "b" },
                "b": { "type": "set_values", "params": { "values": {} }, "next": "a" }
            } }),
            "points to start unit `a`",
        ),
        (
            "w",
            json!({ "start": "a", "units": {
                "a": { "type": "http_trigger", "next": "b" },
                "b": { "type": "respond", "next": "c" },
                "c": { "type": "end" }
            } }),
            "end unit (type `respond`) cannot have routes or next",
        ),
        (
            "bad name",
            json!({ "start": "a", "units": { "a": { "type": "end" } } }),
            "invalid workflow name",
        ),
    ];
    for (name, config, fragment) in cases {
        let uri = format!("/workflows/{}?dry_run=true", name.replace(' ', "%20"));
        let (status, body) = send(&app, "PUT", &uri, Some(json!({ "config": config })), None).await;
        assert_eq!(status, 422, "{config}");
        assert!(
            body["error"].as_str().unwrap().contains(fragment),
            "{fragment}: {body}"
        );
    }
    let (status, _) = send(
        &app,
        "PUT",
        "/workflows/w?dry_run=true",
        Some(json!("not an object")),
        None,
    )
    .await;
    assert_eq!(status, 422);
}

// ---------- MongoDB source ----------

struct TestDb {
    db: Database,
}

impl TestDb {
    async fn new() -> Option<Self> {
        let uri = std::env::var("MONGODB_TEST_URI").ok()?;
        static N: AtomicU32 = AtomicU32::new(0);
        let name = format!(
            "wf_edit_{}_{}",
            std::process::id(),
            N.fetch_add(1, Ordering::Relaxed)
        );
        Some(Self {
            db: Client::with_uri_str(&uri).await.unwrap().database(&name),
        })
    }

    async fn app(&self, token: Option<&str>) -> Router {
        let store = MongoConfigStore::new(self.db.clone());
        store
            .import(
                &EngineConfig::from_file("config/workflows.yaml").unwrap(),
                ImportMode::Merge,
            )
            .await
            .unwrap();
        let live = LiveEngine::load(ConfigSource::MongoDb(store), Registry::with_builtins())
            .await
            .unwrap();
        server::router_with(
            live,
            ServerOptions {
                admin_token: token.map(String::from),
            },
        )
    }
}

#[tokio::test]
async fn create_change_and_delete_a_workflow() {
    let Some(t) = TestDb::new().await else { return };
    let app = t.app(None).await;

    let (_, list) = send(&app, "GET", "/workflows", None, None).await;
    assert_eq!(list["editable"], true);

    // Create.
    let (status, body) = send(
        &app,
        "PUT",
        "/workflows/hello",
        Some(json!({ "config": hello("v1") })),
        None,
    )
    .await;
    assert_eq!(status, 201, "{body}");
    assert_eq!(body["created"], true);
    assert_eq!(body["version"], 1);
    assert_eq!(body["definition"]["timeout_ms"], 2000);
    assert!(body.get("reload_error").is_none());
    // Live at once.
    let (_, run) = send(
        &app,
        "POST",
        "/run",
        Some(json!({ "workflow": "hello" })),
        None,
    )
    .await;
    assert_eq!(run["output"], "v1");

    // Creating it again is a conflict.
    let (status, body) = send(
        &app,
        "PUT",
        "/workflows/hello",
        Some(json!({ "config": hello("x") })),
        None,
    )
    .await;
    assert_eq!(status, 409);
    assert_eq!(body["error"], "workflow `hello` already exists");

    // Read back for editing: layout kept, positions of missing units dropped.
    let (_, stored) = send(&app, "GET", "/workflows/hello/config", None, None).await;
    assert_eq!(stored["version"], 1);
    assert_eq!(
        stored["config"]["layout"],
        json!({ "a": { "x": 10.0, "y": 20.0 }, "b": { "x": 10.0, "y": 140.0 } })
    );
    assert_eq!(stored["config"]["units"]["a"]["next"], "b");
    // The viewer's definition carries the layout too.
    let (_, def) = send(&app, "GET", "/workflows/hello", None, None).await;
    assert_eq!(def["layout"]["b"], json!({ "x": 10.0, "y": 140.0 }));

    // Change.
    let (status, body) = send(
        &app,
        "PUT",
        "/workflows/hello",
        Some(json!({ "config": hello("v2"), "version": 1 })),
        None,
    )
    .await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["version"], 2);
    let (_, run) = send(
        &app,
        "POST",
        "/run",
        Some(json!({ "workflow": "hello" })),
        None,
    )
    .await;
    assert_eq!(run["output"], "v2");

    // A save based on the old version loses to the newer one.
    let (status, body) = send(
        &app,
        "PUT",
        "/workflows/hello",
        Some(json!({ "config": hello("stale"), "version": 1 })),
        None,
    )
    .await;
    assert_eq!(status, 409);
    assert!(body["error"]
        .as_str()
        .unwrap()
        .contains("changed or deleted by someone else"));
    // Invalid saves change nothing.
    let (status, _) = send(
        &app,
        "PUT",
        "/workflows/hello",
        Some(json!({ "config": { "start": "nope", "units": {} }, "version": 2 })),
        None,
    )
    .await;
    assert_eq!(status, 422);
    let (_, stored) = send(&app, "GET", "/workflows/hello/config", None, None).await;
    assert_eq!(stored["version"], 2);

    // Delete.
    assert_eq!(
        send(&app, "DELETE", "/workflows/hello?version=1", None, None)
            .await
            .0,
        409
    );
    assert_eq!(
        send(&app, "DELETE", "/workflows/hello", None, None).await.0,
        400
    );
    let (status, _) = send(&app, "DELETE", "/workflows/hello?version=2", None, None).await;
    assert_eq!(status, 204);
    assert_eq!(
        send(
            &app,
            "POST",
            "/run",
            Some(json!({ "workflow": "hello" })),
            None
        )
        .await
        .0,
        404
    );
    assert_eq!(
        send(&app, "GET", "/workflows/hello/config", None, None)
            .await
            .0,
        404
    );

    t.db.drop().await.unwrap();
}

#[tokio::test]
async fn imported_and_hand_written_documents_can_be_edited() {
    let Some(t) = TestDb::new().await else { return };
    let app = t.app(None).await;

    // Imported: version 1.
    let (_, stored) = send(&app, "GET", "/workflows/audit_log/config", None, None).await;
    assert_eq!(stored["version"], 1);

    // Written by hand without a version: counts as 0.
    t.db.collection::<mongodb::bson::Document>("workflows")
        .insert_one(doc! { "_id": "manual", "start": "t", "units": { "t": { "type": "http_trigger", "next": "a" }, "a": { "type": "end" } } })
        .await
        .unwrap();
    let (_, stored) = send(&app, "GET", "/workflows/manual/config", None, None).await;
    assert_eq!(stored["version"], 0);
    let mut config = stored["config"].clone();
    config["max_steps"] = json!(7);
    let (status, body) = send(
        &app,
        "PUT",
        "/workflows/manual",
        Some(json!({ "config": config, "version": 0 })),
        None,
    )
    .await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["definition"]["max_steps"], 7);

    t.db.drop().await.unwrap();
}

#[tokio::test]
async fn writes_need_the_admin_token_but_checks_do_not() {
    let Some(t) = TestDb::new().await else { return };
    let app = t.app(Some("tok")).await;
    let create = json!({ "config": hello("x") });

    assert_eq!(
        send(&app, "PUT", "/workflows/hello", Some(create.clone()), None)
            .await
            .0,
        401
    );
    assert_eq!(
        send(
            &app,
            "PUT",
            "/workflows/hello",
            Some(create.clone()),
            Some("nope")
        )
        .await
        .0,
        401
    );
    assert_eq!(
        send(
            &app,
            "PUT",
            "/workflows/hello?dry_run=true",
            Some(create.clone()),
            None
        )
        .await
        .0,
        200
    );
    assert_eq!(
        send(&app, "PUT", "/workflows/hello", Some(create), Some("tok"))
            .await
            .0,
        201
    );
    assert_eq!(
        send(&app, "DELETE", "/workflows/hello?version=1", None, None)
            .await
            .0,
        401
    );
    assert_eq!(
        send(
            &app,
            "DELETE",
            "/workflows/hello?version=1",
            None,
            Some("tok")
        )
        .await
        .0,
        204
    );

    t.db.drop().await.unwrap();
}
