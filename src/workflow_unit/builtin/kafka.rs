use std::time::Duration;

use anyhow::Context as _;
use async_trait::async_trait;
use indexmap::IndexMap;
use rdkafka::{
    message::{Header, OwnedHeaders},
    producer::{FutureProducer, FutureRecord},
};
use serde::Deserialize;
use serde_json::{json, Value};

use crate::{
    kafka::KafkaTriggerParams,
    workflow_unit::{template, Context, Transition, WorkflowUnit},
};

/// Start unit: the workflow runs once for each message on a Kafka topic.
///
/// ```yaml
/// start: orders_in
/// units:
///   orders_in:
///     type: kafka_trigger
///     params:
///       topic: orders
///       group_id: order-workflow     # default workflow-engine.<workflow>
///       start_from: latest           # or earliest, for a new group
///     next: validate
/// ```
///
/// The message value is the run's `request` (parsed JSON, or text), and
/// `data.kafka` holds `{ topic, partition, offset, key, timestamp }`. The
/// consumer itself is run by [`TriggerManager`](crate::kafka::TriggerManager);
/// this unit only follows `next`, so `POST /run` can run the workflow too,
/// for testing.
pub struct KafkaTrigger {
    pub params: KafkaTriggerParams,
}

#[async_trait]
impl WorkflowUnit for KafkaTrigger {}

/// End unit: writes a message to a Kafka topic and ends the run with
/// `{ topic, partition, offset }` as its output.
///
/// ```yaml
/// publish_result:
///   type: kafka_publish
///   params:
///     topic: order-results                 # may use {{...}}
///     key: "{{request.order_id}}"          # optional
///     value: { id: "{{request.order_id}}", status: "{{data.status}}" }  # default {{data}}
///     headers: { source: workflow-engine } # optional
///     timeout_ms: 10000                    # optional
/// ```
///
/// An object or array `value` is sent as JSON, a string as it is. The run
/// fails if the message cannot be written.
pub struct KafkaPublish {
    params: KafkaPublishParams,
    producer: FutureProducer,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct KafkaPublishParams {
    pub topic: String,
    #[serde(default)]
    pub key: Option<String>,
    #[serde(default = "default_value")]
    pub value: Value,
    #[serde(default)]
    pub headers: IndexMap<String, String>,
    #[serde(default = "default_timeout_ms")]
    pub timeout_ms: u64,
}

fn default_value() -> Value {
    Value::String("{{data}}".into())
}
fn default_timeout_ms() -> u64 {
    10_000
}

const MAX_TIMEOUT_MS: u64 = 300_000;
const RESULT_KEY: &str = "kafka_published";

impl KafkaPublish {
    pub fn new(params: KafkaPublishParams, producer: FutureProducer) -> anyhow::Result<Self> {
        if params.topic.trim().is_empty() {
            anyhow::bail!("topic must not be empty");
        }
        if params.timeout_ms == 0 || params.timeout_ms > MAX_TIMEOUT_MS {
            anyhow::bail!("timeout_ms must be between 1 and {MAX_TIMEOUT_MS}");
        }
        Ok(Self { params, producer })
    }
}

#[async_trait]
impl WorkflowUnit for KafkaPublish {
    async fn run(&self, ctx: &mut Context) -> anyhow::Result<()> {
        let topic = template::render_text(&self.params.topic, ctx)?;
        let key = self
            .params
            .key
            .as_ref()
            .map(|k| template::render_text(k, ctx))
            .transpose()?;
        let payload = match template::render(&self.params.value, ctx)? {
            Value::String(s) => s,
            other => other.to_string(),
        };
        let mut headers = OwnedHeaders::new();
        for (name, value) in &self.params.headers {
            let value = template::render_text(value, ctx)?;
            headers = headers.insert(Header {
                key: name,
                value: Some(&value),
            });
        }

        let mut timeout = Duration::from_millis(self.params.timeout_ms);
        if let Some(left) = ctx.remaining() {
            timeout = timeout.min(left);
        }
        let mut record = FutureRecord::to(&topic).payload(&payload).headers(headers);
        if let Some(key) = &key {
            record = record.key(key);
        }
        let delivery = tokio::time::timeout(timeout, self.producer.send(record, timeout))
            .await
            .map_err(|_| anyhow::anyhow!("writing to Kafka topic `{topic}` timed out"))?
            .map_err(|(e, _)| e)
            .with_context(|| format!("cannot write to Kafka topic `{topic}`"))?;

        ctx.info(format!(
            "wrote to {topic} partition {} offset {}",
            delivery.partition, delivery.offset
        ));
        ctx.set(
            RESULT_KEY,
            json!({ "topic": topic, "partition": delivery.partition, "offset": delivery.offset }),
        );
        Ok(())
    }

    async fn next(&self, ctx: &Context) -> anyhow::Result<Transition> {
        Ok(Transition::Output(
            ctx.get(RESULT_KEY).cloned().unwrap_or(Value::Null),
        ))
    }
}
