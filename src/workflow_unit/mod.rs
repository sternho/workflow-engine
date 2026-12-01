//! Workflow units: the [`WorkflowUnit`] parent "class", the [`Context`] it
//! runs with and the [`Transition`] it returns. The units that ship with the
//! engine are in [`builtin`].

mod base;
pub mod builtin;
pub(crate) mod context;
pub mod template;
mod transition;

pub use base::WorkflowUnit;
pub use builtin::{FieldType, Rule, Validate, ValidationError};
pub use context::Context;
pub use transition::Transition;
