//! Generic units that ship with the engine. They double as examples of how
//! to implement [`WorkflowUnit`](crate::WorkflowUnit).

mod basic;

pub use basic::{End, RequireFields, Respond, SetValues, Threshold};

use crate::Registry;

pub fn register_builtins(registry: &mut Registry) {
    registry
        .register::<RequireFields>("require_fields")
        .register::<Threshold>("threshold")
        .register::<SetValues>("set_values")
        .register::<Respond>("respond")
        .register::<End>("end");
}
