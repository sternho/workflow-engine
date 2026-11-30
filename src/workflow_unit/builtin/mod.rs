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

use crate::Registry;

/// Registers every built-in unit under its config `type:` name.
pub fn register_builtins(registry: &mut Registry) {
    registry
        .register::<Validate>("validate")
        .register::<RequireFields>("require_fields")
        .register::<Threshold>("threshold")
        .register::<SetValues>("set_values")
        .register::<Respond>("respond")
        .register::<End>("end");
}
