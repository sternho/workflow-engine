//! Kafka: the server-wide connection settings, and the consumers that start
//! workflows whose start unit is a `kafka_trigger`.
//!
//! | Variable          | Meaning                                                   |
//! |-------------------|-----------------------------------------------------------|
//! | `KAFKA_BROKERS`   | Bootstrap servers, e.g. `localhost:9092`. Kafka units need it. |
//! | `KAFKA_CONFIG_*`  | Any other librdkafka setting: `KAFKA_CONFIG_SASL_MECHANISM=PLAIN` sets `sasl.mechanism` |
//!
//! Brokers are set for the whole server, not per unit: workflows can be
//! edited over the API, and this keeps them from pointing the server at any
//! broker.

use std::{collections::BTreeMap, sync::Arc, time::Duration};

use rdkafka::{
    consumer::{CommitMode, Consumer as _, StreamConsumer},
    message::Message as _,
    ClientConfig, Offset, TopicPartitionList,
};
use serde::Deserialize;
use serde_json::{json, Map, Value};
use tokio::{sync::watch, task::JoinHandle};

use crate::LiveEngine;

/// How to reach the Kafka cluster.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KafkaSettings {
    /// `bootstrap.servers`.
    pub brokers: String,
    /// Further librdkafka settings, e.g. `security.protocol`.
    pub extra: BTreeMap<String, String>,
}

const CONFIG_PREFIX: &str = "KAFKA_CONFIG_";

impl KafkaSettings {
    pub fn new(brokers: impl Into<String>) -> Self {
        Self {
            brokers: brokers.into(),
            extra: BTreeMap::new(),
        }
    }

    /// From `KAFKA_BROKERS` and `KAFKA_CONFIG_*`; `None` when `KAFKA_BROKERS`
    /// is not set.
    pub fn from_env() -> Option<Self> {
        let brokers = std::env::var("KAFKA_BROKERS")
            .ok()
            .filter(|b| !b.trim().is_empty())?;
        let extra = std::env::vars()
            .filter_map(|(k, v)| {
                let key = k.strip_prefix(CONFIG_PREFIX)?;
                Some((key.to_ascii_lowercase().replace('_', "."), v))
            })
            .collect();
        Some(Self {
            brokers: brokers.trim().to_string(),
            extra,
        })
    }

    pub fn client_config(&self) -> ClientConfig {
        let mut c = ClientConfig::new();
        c.set("bootstrap.servers", &self.brokers);
        for (k, v) in &self.extra {
            c.set(k, v);
        }
        c
    }
}

/// Params of a `kafka_trigger` unit.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct KafkaTriggerParams {
    /// Topic to consume.
    pub topic: String,
    /// Consumer group; default `workflow-engine.<workflow>`.
    #[serde(default)]
    pub group_id: Option<String>,
    /// Where a new consumer group starts: `latest` (default) or `earliest`.
    #[serde(default)]
    pub start_from: StartFrom,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum StartFrom {
    #[default]
    Latest,
    Earliest,
}

impl StartFrom {
    fn as_str(self) -> &'static str {
        match self {
            StartFrom::Latest => "latest",
            StartFrom::Earliest => "earliest",
        }
    }
}

impl KafkaTriggerParams {
    pub fn check(&self) -> anyhow::Result<()> {
        if self.topic.trim().is_empty() {
            anyhow::bail!("topic must not be empty");
        }
        if self.topic.contains("{{") {
            anyhow::bail!(
                "topic cannot use placeholders: it is subscribed to when the workflow is loaded"
            );
        }
        if self
            .group_id
            .as_deref()
            .is_some_and(|g| g.trim().is_empty())
        {
            anyhow::bail!("group_id must not be empty");
        }
        Ok(())
    }

    pub fn group_id(&self, workflow: &str) -> String {
        self.group_id
            .clone()
            .unwrap_or_else(|| format!("workflow-engine.{workflow}"))
    }
}

/// Runs one Kafka consumer per workflow that starts with a `kafka_trigger`,
/// and keeps them in line with the loaded config.
pub struct TriggerManager {
    settings: Option<KafkaSettings>,
    running: tokio::sync::Mutex<BTreeMap<String, Running>>,
}

struct Running {
    params: KafkaTriggerParams,
    stop: watch::Sender<bool>,
    task: JoinHandle<()>,
}

/// How long stopping a consumer may wait for the run it is processing.
const STOP_WAIT: Duration = Duration::from_secs(30);

impl TriggerManager {
    pub fn new(settings: Option<KafkaSettings>) -> Arc<Self> {
        Arc::new(Self {
            settings,
            running: Default::default(),
        })
    }

    /// Starts consumers for new Kafka-triggered workflows, stops those of
    /// workflows that are gone, and restarts those whose trigger changed.
    pub async fn sync(&self, live: &LiveEngine) {
        let wanted: BTreeMap<String, KafkaTriggerParams> =
            live.current().kafka_triggers().into_iter().collect();
        let mut running = self.running.lock().await;

        let outdated: Vec<String> = running
            .iter()
            .filter(|(name, r)| wanted.get(*name) != Some(&r.params))
            .map(|(name, _)| name.clone())
            .collect();
        for name in outdated {
            if let Some(r) = running.remove(&name) {
                tracing::info!(workflow = %name, topic = %r.params.topic, "stopping Kafka consumer");
                stop(r).await;
            }
        }

        for (name, params) in wanted {
            if running.contains_key(&name) {
                continue;
            }
            let Some(settings) = self.settings.clone() else {
                // Kafka units refuse to load without settings, so this is
                // only reached by a registry built by hand.
                tracing::error!(workflow = %name, "KAFKA_BROKERS is not set; not consuming");
                continue;
            };
            let (tx, rx) = watch::channel(false);
            let task = tokio::spawn(consume(
                live.clone(),
                name.clone(),
                params.clone(),
                settings,
                rx,
            ));
            running.insert(
                name,
                Running {
                    params,
                    stop: tx,
                    task,
                },
            );
        }
    }

    /// Workflows with a running consumer, and their topics.
    pub async fn consuming(&self) -> Vec<(String, String)> {
        self.running
            .lock()
            .await
            .iter()
            .map(|(name, r)| (name.clone(), r.params.topic.clone()))
            .collect()
    }

    /// Stops every consumer, letting runs in progress finish first.
    pub async fn shutdown(&self) {
        let mut running = self.running.lock().await;
        for (_, r) in std::mem::take(&mut *running) {
            stop(r).await;
        }
    }
}

async fn stop(r: Running) {
    let _ = r.stop.send(true);
    let abort = r.task.abort_handle();
    if tokio::time::timeout(STOP_WAIT, r.task).await.is_err() {
        abort.abort();
    }
}

async fn consume(
    live: LiveEngine,
    workflow: String,
    params: KafkaTriggerParams,
    settings: KafkaSettings,
    mut stop: watch::Receiver<bool>,
) {
    let group = params.group_id(&workflow);
    let consumer: StreamConsumer = match settings
        .client_config()
        .set("group.id", &group)
        .set("enable.auto.commit", "false")
        .set("auto.offset.reset", params.start_from.as_str())
        .create()
    {
        Ok(c) => c,
        Err(e) => {
            tracing::error!(workflow = %workflow, error = %e, "cannot create Kafka consumer");
            return;
        }
    };
    if let Err(e) = consumer.subscribe(&[&params.topic]) {
        tracing::error!(workflow = %workflow, topic = %params.topic, error = %e, "cannot subscribe");
        return;
    }
    tracing::info!(workflow = %workflow, topic = %params.topic, group = %group, "consuming Kafka topic");

    loop {
        let received = tokio::select! {
            _ = stop.changed() => break,
            m = consumer.recv() => m,
        };
        let message = match received {
            Ok(m) => m.detach(),
            Err(e) => {
                tracing::warn!(workflow = %workflow, topic = %params.topic, error = %e, "Kafka receive failed");
                tokio::select! {
                    _ = stop.changed() => break,
                    _ = tokio::time::sleep(Duration::from_secs(1)) => continue,
                }
            }
        };

        let request = match message.payload() {
            None => Value::Null,
            Some(bytes) => serde_json::from_slice(bytes)
                .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(bytes).into_owned())),
        };
        let mut data = Map::new();
        data.insert(
            "kafka".into(),
            json!({
                "topic": message.topic(),
                "partition": message.partition(),
                "offset": message.offset(),
                "key": message.key().map(|k| String::from_utf8_lossy(k).into_owned()),
                "timestamp": message.timestamp().to_millis(),
            }),
        );

        match live.current().run_with_data(&workflow, request, data).await {
            Ok(r) => {
                tracing::debug!(workflow = %workflow, offset = message.offset(), outcome = ?r.outcome, "Kafka message handled")
            }
            Err(f) => {
                tracing::warn!(workflow = %workflow, offset = message.offset(), error = %f.error, "workflow failed for Kafka message")
            }
        }

        // At least once: the offset is committed only after the run.
        let mut tpl = TopicPartitionList::new();
        let committed = tpl
            .add_partition_offset(
                message.topic(),
                message.partition(),
                Offset::Offset(message.offset() + 1),
            )
            .and_then(|_| consumer.commit(&tpl, CommitMode::Async));
        if let Err(e) = committed {
            tracing::warn!(workflow = %workflow, error = %e, "cannot commit Kafka offset");
        }
    }
    tracing::info!(workflow = %workflow, topic = %params.topic, "Kafka consumer stopped");
}
