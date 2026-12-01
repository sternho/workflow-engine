//! The units that ship with the engine, one per file. They double as
//! examples of how to implement [`WorkflowUnit`](super::WorkflowUnit).
//!
//! Each type is a start, process or end unit (see
//! [`UnitCategory`](crate::engine::UnitCategory)).
//!
//! | `type:` in the config | Unit              | Category |
//! |-----------------------|-------------------|----------|
//! | `http_trigger`        | [`HttpTrigger`]   | start    |
//! | `kafka_trigger`       | [`KafkaTrigger`]  | start    |
//! | `validate`            | [`Validate`]      | process  |
//! | `require_fields`      | [`RequireFields`] | process  |
//! | `threshold`           | [`Threshold`]     | process  |
//! | `set_values`          | [`SetValues`]     | process  |
//! | `respond`             | [`Respond`]       | end      |
//! | `end`                 | [`End`]           | end      |
//! | `http_request`        | [`HttpRequest`]   | process  |
//! | `kafka_publish`       | [`KafkaPublish`]  | end      |

mod end;
mod http_request;
mod http_trigger;
mod kafka;
mod require_fields;
mod respond;
mod set_values;
mod threshold;
mod validate;

pub use end::End;
pub use http_request::{HttpPolicy, HttpRequest, HttpRequestParams};
pub use http_trigger::HttpTrigger;
pub use kafka::{KafkaPublish, KafkaPublishParams, KafkaTrigger};
pub use require_fields::RequireFields;
pub use respond::Respond;
pub use set_values::SetValues;
pub use threshold::Threshold;
pub use validate::{FieldType, Rule, Validate, ValidationError};

use std::sync::Arc;

use serde_json::json;

use crate::{
    engine::{UnitCategory, UnitDoc},
    kafka::{KafkaSettings, KafkaTriggerParams},
    Registry,
};

/// `type:` of the start unit for workflows run by `POST /run`.
pub const HTTP_TRIGGER: &str = "http_trigger";
/// `type:` of the start unit for workflows run by Kafka messages.
pub const KAFKA_TRIGGER: &str = "kafka_trigger";
/// `type:` of the end unit that writes to Kafka.
pub const KAFKA_PUBLISH: &str = "kafka_publish";

/// Registers `kafka_trigger` and `kafka_publish`. Without `settings`
/// (`KAFKA_BROKERS` not set) a workflow using them is rejected when loaded.
pub fn register_kafka(registry: &mut Registry, settings: Option<KafkaSettings>) {
    let settings = Arc::new(settings);
    let need = |s: &Option<KafkaSettings>| -> anyhow::Result<KafkaSettings> {
        s.clone().ok_or_else(|| {
            anyhow::anyhow!("Kafka is not configured: start the server with KAFKA_BROKERS")
        })
    };

    let s = settings.clone();
    registry
        .register_factory(KAFKA_TRIGGER, move |params| {
            need(&s)?;
            let params: KafkaTriggerParams = serde_json::from_value(params.clone())?;
            params.check()?;
            Ok(Arc::new(KafkaTrigger { params }) as Arc<dyn crate::WorkflowUnit>)
        })
        .describe(
            KAFKA_TRIGGER,
            UnitDoc {
                description: "Runs the workflow for each message on a Kafka topic. The message                               value is the request; data.kafka has topic, partition, offset                               and key.",
                category: UnitCategory::Start,
                routes: &[],
                ends: false,
                params_example: json!({ "topic": "orders", "start_from": "latest" }),
            },
        );

    // Built on first use, then shared by every kafka_publish unit.
    let producer = Arc::new(std::sync::OnceLock::new());
    registry
        .register_factory(KAFKA_PUBLISH, move |params| {
            let settings = need(&settings)?;
            let params: KafkaPublishParams = serde_json::from_value(params.clone())?;
            let producer = match producer.get() {
                Some(p) => p,
                None => {
                    let built: rdkafka::producer::FutureProducer = settings
                        .client_config()
                        .create()
                        .map_err(|e| anyhow::anyhow!("cannot create Kafka producer: {e}"))?;
                    producer.get_or_init(|| built)
                }
            };
            Ok(Arc::new(KafkaPublish::new(params, producer.clone())?) as Arc<dyn crate::WorkflowUnit>)
        })
        .describe(
            KAFKA_PUBLISH,
            UnitDoc {
                description: "Writes a message to a Kafka topic and ends the workflow with its                               topic, partition and offset. value defaults to {{data}}.",
                category: UnitCategory::End,
                routes: &[],
                ends: true,
                params_example: json!({
                    "topic": "results",
                    "key": "{{request.id}}",
                    "value": "{{data}}"
                }),
            },
        );
}

/// Registers `http_request` with the given limits. [`register_builtins`]
/// uses [`HttpPolicy::from_env`].
pub fn register_http_request(registry: &mut Registry, policy: HttpPolicy) {
    let policy = Arc::new(policy);
    // Built on first use, then shared: one connection pool for all units.
    let client = Arc::new(std::sync::OnceLock::new());
    registry
        .register_factory("http_request", move |params| {
            let params: HttpRequestParams = serde_json::from_value(params.clone())?;
            let client = match client.get() {
                Some(c) => c,
                None => {
                    let built = policy.client()?;
                    client.get_or_init(|| built)
                }
            };
            Ok(Arc::new(HttpRequest::new(
                params,
                reqwest::Client::clone(client),
                policy.clone(),
            )?) as Arc<dyn crate::WorkflowUnit>)
        })
        .describe(
            "http_request",
            UnitDoc {
                description: "Calls an HTTP endpoint (POST JSON by default). url, headers and \
                              body may use {{request.x}}, {{data.x}}, {{env.WORKFLOW_SECRET_X}}. \
                              The answer goes to data.http_response.",
                routes: &["ok", "error"],
                category: UnitCategory::Process,
                ends: false,
                params_example: json!({
                    "url": "https://example.com/hook",
                    "method": "POST",
                    "headers": { "x-api-key": "{{env.WORKFLOW_SECRET_API_KEY}}" },
                    "body": { "id": "{{request.id}}" },
                    "timeout_ms": 5000,
                    "retries": 1
                }),
            },
        );
}

/// Registers every built-in unit under its config `type:` name.
pub fn register_builtins(registry: &mut Registry) {
    registry
        .register::<HttpTrigger>(HTTP_TRIGGER)
        .describe(
            HTTP_TRIGGER,
            UnitDoc {
                description: "Runs the workflow when it is called with POST /run; the posted                               request is the run's request.",
                category: UnitCategory::Start,
                routes: &[],
                ends: false,
                params_example: json!({}),
            },
        )
        .register::<Validate>("validate")
        .describe(
            "validate",
            UnitDoc {
                category: UnitCategory::Process,
                description: "Checks required fields and per-field rules (type, min/max, \
                              length, one_of). Problems go to data.validation_errors.",
                routes: &["ok", "invalid"],
                ends: false,
                params_example: json!({
                    "required": ["id"],
                    "rules": { "id": { "type": "string", "min_length": 1 } }
                }),
            },
        )
        .register::<RequireFields>("require_fields")
        .describe(
            "require_fields",
            UnitDoc {
                category: UnitCategory::Process,
                description: "Checks that fields are present. Missing ones go to \
                              data.missing_fields.",
                routes: &["ok", "missing"],
                ends: false,
                params_example: json!({ "fields": ["id"] }),
            },
        )
        .register::<Threshold>("threshold")
        .describe(
            "threshold",
            UnitDoc {
                category: UnitCategory::Process,
                description: "Compares a number field with a threshold.",
                routes: &["high", "low"],
                ends: false,
                params_example: json!({ "field": "amount", "threshold": 1000 }),
            },
        )
        .register::<SetValues>("set_values")
        .describe(
            "set_values",
            UnitDoc {
                category: UnitCategory::Process,
                description: "Writes fixed values into data, then follows next.",
                routes: &[],
                ends: false,
                params_example: json!({ "values": { "status": "done" } }),
            },
        )
        .register::<Respond>("respond")
        .describe(
            "respond",
            UnitDoc {
                category: UnitCategory::End,
                description: "Ends the workflow with an output: body, or data if there \
                              is no body.",
                routes: &[],
                ends: true,
                params_example: json!({ "body": { "status": "ok" }, "include_data": true }),
            },
        )
        .register::<End>("end")
        .describe(
            "end",
            UnitDoc {
                category: UnitCategory::End,
                description: "Ends the workflow without output.",
                routes: &[],
                ends: true,
                params_example: json!({}),
            },
        );
    register_http_request(registry, HttpPolicy::from_env());
    register_kafka(registry, KafkaSettings::from_env());
}
