//! The units that ship with the engine, one per file. They double as
//! examples of how to implement [`WorkflowUnit`](super::WorkflowUnit).
//!
//! | `type:` in the config | Unit              |
//! |-----------------------|-------------------|
//! | `validate`            | [`Validate`]      |
//! | `require_fields`      | [`RequireFields`] |
//! | `threshold`           | [`Threshold`]     |
//! | `set_values`          | [`SetValues`]     |
//! | `respond`             | [`Respond`]       |
//! | `end`                 | [`End`]           |
//! | `http_request`        | [`HttpRequest`]   |

mod end;
mod http_request;
mod require_fields;
mod respond;
mod set_values;
mod threshold;
mod validate;

pub use end::End;
pub use http_request::{HttpPolicy, HttpRequest, HttpRequestParams};
pub use require_fields::RequireFields;
pub use respond::Respond;
pub use set_values::SetValues;
pub use threshold::Threshold;
pub use validate::{FieldType, Rule, Validate, ValidationError};

use std::sync::Arc;

use serde_json::json;

use crate::{engine::UnitDoc, Registry};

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
        .register::<Validate>("validate")
        .describe(
            "validate",
            UnitDoc {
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
                description: "Ends the workflow without output.",
                routes: &[],
                ends: true,
                params_example: json!({}),
            },
        );
    register_http_request(registry, HttpPolicy::from_env());
}
