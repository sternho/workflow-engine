//! Everything the HTTP API accepts as a request body or query.

mod run_request;
mod save_workflow;

pub use run_request::RunRequest;
pub use save_workflow::{DeleteQuery, SaveQuery, SaveWorkflowRequest};
