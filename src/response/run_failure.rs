//! Response of a `POST /run` that stopped with an error.

use serde::Serialize;
use thiserror::Error;
use utoipa::ToSchema;

use super::RunTrace;
use crate::engine::EngineError;

/// Body of a 404, 500 or 504 from `POST /run`: what went wrong, with the
/// trace up to that point.
#[derive(Debug, Serialize, Error, ToSchema)]
#[error("{error}")]
pub struct RunFailure {
    pub workflow: String,
    /// What went wrong.
    #[serde(serialize_with = "as_string")]
    #[schema(value_type = String, example = "unit `check_amount` failed: field `amount` is not a number")]
    #[source]
    pub error: EngineError,
    pub trace: RunTrace,
}

fn as_string<S: serde::Serializer>(e: &EngineError, s: S) -> Result<S::Ok, S::Error> {
    s.collect_str(e)
}
