//! `kafka_trigger` and `kafka_publish`.
//!
//! The tests against a real broker are skipped unless `KAFKA_TEST_BROKERS`
//! is set, e.g. `KAFKA_TEST_BROKERS=localhost:9092` with
//! `docker run -d -p 9092:9092 apache/kafka`.

mod common;

use std::{
    sync::atomic::{AtomicU32, Ordering},
    time::Duration,
};

use rdkafka::{
    admin::{AdminClient, AdminOptions, NewTopic, TopicReplication},
    client::DefaultClientContext,
    consumer::{Consumer as _, StreamConsumer},
    message::Message as _,
    producer::{FutureProducer, FutureRecord},
};
use serde_json::{json, Value};
use workflow_engine::{
    config::ConfigSource,
    kafka::{KafkaSettings, TriggerManager},
    workflow_unit::builtin::register_kafka,
    Engine, EngineConfig, LiveEngine, Registry, RunOutcome,
};

fn registry(settings: Option<KafkaSettings>) -> Registry {
    let mut r = Registry::with_builtins();
    register_kafka(&mut r, settings);
    r
}

fn config(trigger_topic: &str, out_topic: &str) -> EngineConfig {
    serde_json::from_value(json!({ "workflows": { "relay": {
        "start": "in",
        "timeout_ms": 20000,
        "units": {
            "in": { "type": "kafka_trigger", "params": { "topic": trigger_topic, "start_from": "earliest" }, "next": "mark" },
            "mark": { "type": "set_values", "params": { "values": { "status": "seen" } }, "next": "out" },
            "out": { "type": "kafka_publish", "params": {
                "topic": out_topic,
                "key": "{{request.id}}",
                "value": { "id": "{{request.id}}", "status": "{{data.status}}", "from": "{{data.kafka.topic}}" },
                "headers": { "source": "{{workflow}}" }
            } }
        }
    } } }))
    .unwrap()
}

fn build_error(cfg: &EngineConfig, settings: Option<KafkaSettings>) -> String {
    Engine::new(cfg, &registry(settings))
        .err()
        .expect("config should be rejected")
        .to_string()
}

#[test]
fn kafka_units_need_brokers() {
    let msg = build_error(&config("a", "b"), None);
    assert!(msg.contains("KAFKA_BROKERS"), "{msg}");
}

#[test]
fn kafka_trigger_params_are_checked() {
    let settings = Some(KafkaSettings::new("localhost:1"));
    for (topic, fragment) in [
        ("", "topic must not be empty"),
        ("{{request.t}}", "cannot use placeholders"),
    ] {
        let msg = build_error(&config(topic, "out"), settings.clone());
        assert!(msg.contains(fragment), "{topic}: {msg}");
    }
    let mut cfg = config("a", "b");
    cfg.workflows["relay"].units["in"].params["start_from"] = json!("middle");
    assert!(build_error(&cfg, settings).contains("invalid params"));
}

#[test]
fn kafka_workflows_are_listed_with_their_topic() {
    let mut cfg = config("orders", "results");
    cfg.workflows.insert(
        "web".into(),
        common::with_trigger(
            serde_json::from_value(json!({
                "start": "a", "units": { "a": { "type": "end" } }
            }))
            .unwrap(),
        ),
    );
    let engine = Engine::new(&cfg, &registry(Some(KafkaSettings::new("localhost:1")))).unwrap();
    let info = engine.workflows();
    let trigger = |name: &str| {
        serde_json::to_value(&info.iter().find(|w| w.name == name).unwrap().trigger).unwrap()
    };
    assert_eq!(
        trigger("relay"),
        json!({ "type": "kafka", "topic": "orders" })
    );
    assert_eq!(trigger("web"), json!({ "type": "http" }));
    assert_eq!(engine.kafka_triggers().len(), 1);
}

// ---------- against a broker ----------

fn brokers() -> Option<KafkaSettings> {
    match std::env::var("KAFKA_TEST_BROKERS") {
        Ok(b) if !b.is_empty() => Some(KafkaSettings::new(b)),
        _ => {
            eprintln!("KAFKA_TEST_BROKERS not set; skipping Kafka test");
            None
        }
    }
}

fn unique(prefix: &str) -> String {
    static N: AtomicU32 = AtomicU32::new(0);
    format!(
        "{prefix}-{}-{}",
        std::process::id(),
        N.fetch_add(1, Ordering::Relaxed)
    )
}

async fn create_topics(settings: &KafkaSettings, names: &[&str]) {
    let admin: AdminClient<DefaultClientContext> = settings.client_config().create().unwrap();
    let topics: Vec<_> = names
        .iter()
        .map(|n| NewTopic::new(n, 1, TopicReplication::Fixed(1)))
        .collect();
    for r in admin
        .create_topics(&topics, &AdminOptions::new())
        .await
        .unwrap()
    {
        r.unwrap();
    }
}

async fn produce(settings: &KafkaSettings, topic: &str, value: &Value) {
    let producer: FutureProducer = settings.client_config().create().unwrap();
    producer
        .send(
            FutureRecord::to(topic).key("k").payload(&value.to_string()),
            Duration::from_secs(10),
        )
        .await
        .unwrap();
}

/// The first message on `topic`, as (key, JSON value, `source` header).
async fn first_message(settings: &KafkaSettings, topic: &str) -> (String, Value, String) {
    let consumer: StreamConsumer = settings
        .client_config()
        .set("group.id", unique("reader"))
        .set("auto.offset.reset", "earliest")
        .create()
        .unwrap();
    consumer.subscribe(&[topic]).unwrap();
    let m = tokio::time::timeout(Duration::from_secs(30), consumer.recv())
        .await
        .expect("no message within 30 s")
        .unwrap();
    use rdkafka::message::Headers as _;
    let source = m
        .headers()
        .and_then(|h| h.iter().find(|h| h.key == "source"))
        .and_then(|h| h.value)
        .map(|v| String::from_utf8_lossy(v).into_owned())
        .unwrap_or_default();
    (
        m.key()
            .map(|k| String::from_utf8_lossy(k).into_owned())
            .unwrap_or_default(),
        serde_json::from_slice(m.payload().unwrap()).unwrap(),
        source,
    )
}

#[tokio::test]
async fn a_message_runs_the_workflow_and_the_result_is_published() {
    let Some(settings) = brokers() else { return };
    let (input, output) = (unique("wf-in"), unique("wf-out"));
    create_topics(&settings, &[&input, &output]).await;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("workflows.yaml");
    std::fs::write(
        &path,
        serde_yaml::to_string(&config(&input, &output)).unwrap(),
    )
    .unwrap();
    let live = LiveEngine::load(
        ConfigSource::File(path.clone()),
        registry(Some(settings.clone())),
    )
    .await
    .unwrap();
    let manager = TriggerManager::new(Some(settings.clone()));
    live.start_triggers(manager.clone()).await;
    assert_eq!(
        manager.consuming().await,
        [("relay".to_string(), input.clone())]
    );

    produce(&settings, &input, &json!({ "id": "o-1" })).await;
    let (key, value, source) = first_message(&settings, &output).await;
    assert_eq!(key, "o-1");
    assert_eq!(
        value,
        json!({ "id": "o-1", "status": "seen", "from": input })
    );
    assert_eq!(source, "relay");

    // A reload without the trigger stops the consumer.
    std::fs::write(
        &path,
        common::yaml_text("workflows: { other: { start: a, units: { a: { type: end } } } }"),
    )
    .unwrap();
    live.reload().await.unwrap();
    assert!(manager.consuming().await.is_empty());
    live.stop_triggers().await;
}

#[tokio::test]
async fn kafka_publish_answers_an_http_run_with_where_it_wrote() {
    let Some(settings) = brokers() else { return };
    let out = unique("wf-http-out");
    create_topics(&settings, &[&out]).await;
    let cfg = common::triggered(
        serde_json::from_value(json!({ "workflows": { "w": {
            "start": "publish",
            "units": { "publish": { "type": "kafka_publish", "params": { "topic": out, "value": "{{request}}" } } }
        } } }))
        .unwrap(),
    );
    let engine = Engine::new(&cfg, &registry(Some(settings.clone()))).unwrap();
    let r = engine.run("w", json!({ "hello": "kafka" })).await.unwrap();
    assert_eq!(r.outcome, RunOutcome::Output);
    let output = r.output.unwrap();
    assert_eq!(output["topic"], out.as_str());
    assert_eq!(output["offset"], 0);
    assert_eq!(
        first_message(&settings, &out).await.1,
        json!({ "hello": "kafka" })
    );
}
