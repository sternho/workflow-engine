//! The MongoDB config source, against a real server.
//!
//! Skipped unless `MONGODB_TEST_URI` is set, e.g.
//!     docker run -d -p 27017:27017 mongo:8
//!     MONGODB_TEST_URI=mongodb://localhost:27017 cargo test --test mongo
//! Each test uses its own database and drops it afterwards.

mod common;

use std::sync::atomic::{AtomicU32, Ordering};

use axum::{body::Body, http::Request};
use http_body_util::BodyExt;
use mongodb::{
    bson::{doc, Document},
    Client, Database,
};
use serde_json::{json, Value};
use tower::ServiceExt;
use workflow_engine::{
    config::{ConfigSource, ImportMode, LoadError, MongoConfigStore},
    server, Engine, EngineConfig, LiveEngine, Registry,
};

/// A fresh database for one test, dropped when the test ends.
struct TestDb {
    db: Database,
}

impl TestDb {
    async fn new() -> Option<Self> {
        let Ok(uri) = std::env::var("MONGODB_TEST_URI") else {
            eprintln!("MONGODB_TEST_URI not set; skipping MongoDB test");
            return None;
        };
        static N: AtomicU32 = AtomicU32::new(0);
        let name = format!(
            "wf_test_{}_{}",
            std::process::id(),
            N.fetch_add(1, Ordering::Relaxed)
        );
        let client = Client::with_uri_str(&uri).await.unwrap();
        Some(Self {
            db: client.database(&name),
        })
    }

    fn store(&self) -> MongoConfigStore {
        MongoConfigStore::new(self.db.clone())
    }

    async fn drop(self) {
        self.db.drop().await.unwrap();
    }
}

fn sample() -> EngineConfig {
    EngineConfig::from_file("config/workflows.yaml").unwrap()
}

#[tokio::test]
async fn import_then_load_round_trips() {
    let Some(t) = TestDb::new().await else { return };
    let store = t.store();
    let config = sample();

    let report = store.import(&config, ImportMode::Merge).await.unwrap();
    assert_eq!(report.added, ["order_approval", "audit_log"]);
    assert!(report.updated.is_empty() && report.unchanged.is_empty() && report.removed.is_empty());

    let loaded = store.load().await.unwrap();
    assert_eq!(loaded.default_timeout_ms, config.default_timeout_ms);
    // Loaded in name order; otherwise identical, unit order and params included.
    assert_eq!(
        loaded.workflows.keys().collect::<Vec<_>>(),
        ["audit_log", "order_approval"]
    );
    for (name, wf) in &config.workflows {
        assert_eq!(&loaded.workflows[name], wf, "{name}");
        assert_eq!(
            loaded.workflows[name].units.keys().collect::<Vec<_>>(),
            wf.units.keys().collect::<Vec<_>>()
        );
    }
    Engine::new(&loaded, &Registry::with_builtins()).unwrap();

    // Importing the same file again changes nothing.
    let report = store.import(&config, ImportMode::Merge).await.unwrap();
    assert_eq!(report.unchanged, ["order_approval", "audit_log"]);
    assert!(report.added.is_empty() && report.updated.is_empty());
    t.drop().await;
}

#[tokio::test]
async fn merge_keeps_others_and_replace_removes_them() {
    let Some(t) = TestDb::new().await else { return };
    let store = t.store();
    store.import(&sample(), ImportMode::Merge).await.unwrap();

    let partial = common::yaml(
        "workflows: { audit_log: { start: a, units: { a: { type: end } } }, extra: { start: a, units: { a: { type: end } } } }",
    );

    let report = store.import(&partial, ImportMode::Merge).await.unwrap();
    assert_eq!(report.added, ["extra"]);
    assert_eq!(report.updated, ["audit_log"]);
    assert!(report.removed.is_empty());
    let names: Vec<_> = store.load().await.unwrap().workflows.into_keys().collect();
    assert_eq!(names, ["audit_log", "extra", "order_approval"]);

    let report = store.import(&partial, ImportMode::Replace).await.unwrap();
    assert_eq!(report.removed, ["order_approval"]);
    assert_eq!(report.unchanged, ["audit_log", "extra"]);
    let names: Vec<_> = store.load().await.unwrap().workflows.into_keys().collect();
    assert_eq!(names, ["audit_log", "extra"]);
    t.drop().await;
}

#[tokio::test]
async fn invalid_documents_are_reported_by_name() {
    let Some(t) = TestDb::new().await else { return };
    let store = t.store();
    let workflows = t.db.collection::<Document>("workflows");

    workflows
        .insert_one(doc! { "_id": "typo", "start": "a", "unitz": {} })
        .await
        .unwrap();
    let err = store.load().await.unwrap_err();
    assert!(matches!(err, LoadError::Invalid(_)));
    let msg = err.to_string();
    assert!(
        msg.contains("workflow `typo` in MongoDB is invalid"),
        "{msg}"
    );
    assert!(msg.contains("unitz"), "{msg}");

    workflows.delete_many(doc! {}).await.unwrap();
    workflows
        .insert_one(doc! { "start": "a", "units": {} })
        .await
        .unwrap();
    let msg = store.load().await.unwrap_err().to_string();
    assert!(msg.contains("non-string _id"), "{msg}");
    t.drop().await;
}

#[tokio::test]
async fn settings_document_sets_the_default_timeout() {
    let Some(t) = TestDb::new().await else { return };
    let store = t.store();
    t.db.collection::<Document>("workflows")
        .insert_one(doc! { "_id": "w", "start": "t", "units": { "t": { "type": "http_trigger", "next": "a" }, "a": { "type": "end" } } })
        .await
        .unwrap();

    // No settings document: the built-in default.
    let cfg = store.load().await.unwrap();
    assert_eq!(cfg.default_timeout_ms, 30_000);

    t.db.collection::<Document>("settings")
        .insert_one(doc! { "_id": "engine", "default_timeout_ms": 1234_i64 })
        .await
        .unwrap();
    let cfg = store.load().await.unwrap();
    let engine = Engine::new(&cfg, &Registry::with_builtins()).unwrap();
    assert_eq!(engine.workflow("w").unwrap().timeout_ms, 1234);
    t.drop().await;
}

#[tokio::test]
async fn server_reloads_from_mongodb() {
    let Some(t) = TestDb::new().await else { return };
    let store = t.store();
    store.import(&sample(), ImportMode::Merge).await.unwrap();

    let live = LiveEngine::load(ConfigSource::MongoDb(store), Registry::with_builtins())
        .await
        .unwrap();
    let app = server::router(live);

    // Edit a workflow straight in the database, then reload.
    t.db.collection::<Document>("workflows")
        .update_one(
            doc! { "_id": "audit_log" },
            doc! { "$set": { "timeout_ms": 777_i64 } },
        )
        .await
        .unwrap();
    let res = app
        .clone()
        .oneshot(Request::post("/admin/reload").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(res.status(), 200);
    let body: Value =
        serde_json::from_slice(&res.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(body["source"], format!("mongodb {}.workflows", t.db.name()));
    assert_eq!(body["changed"], json!(["audit_log"]));

    let res = app
        .oneshot(
            Request::get("/workflows/audit_log")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let body: Value =
        serde_json::from_slice(&res.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(body["timeout_ms"], 777);
    t.drop().await;
}

#[tokio::test]
async fn unreachable_server_fails_fast_without_leaking_the_uri() {
    if std::env::var("MONGODB_TEST_URI").is_err() {
        return;
    }
    let uri = "mongodb://user:hunter2@127.0.0.1:1/?serverSelectionTimeoutMS=300";
    let err = MongoConfigStore::connect(uri, "x")
        .await
        .err()
        .unwrap()
        .to_string();
    assert!(err.starts_with("cannot reach MongoDB"), "{err}");
    assert!(!err.contains("hunter2"), "{err}");
}

#[tokio::test]
async fn unreachable_server_uses_a_short_default_timeout() {
    if std::env::var("MONGODB_TEST_URI").is_err() {
        return;
    }
    let started = std::time::Instant::now();
    let err = MongoConfigStore::connect("mongodb://127.0.0.1:1", "x").await;
    assert!(err.is_err());
    let waited = started.elapsed();
    assert!(waited >= std::time::Duration::from_secs(4), "{waited:?}");
    assert!(waited < std::time::Duration::from_secs(15), "{waited:?}");
}
