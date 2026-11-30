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

mod end;
mod require_fields;
mod respond;
mod set_values;
mod threshold;
mod validate;

pub use end::End;
pub use require_fields::RequireFields;
pub use respond::Respond;
pub use set_values::SetValues;
pub use threshold::Threshold;
pub use validate::{FieldType, Rule, Validate, ValidationError};

use serde_json::json;

use crate::{engine::UnitDoc, Registry};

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
}
