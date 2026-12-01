//! Everything the HTTP API sends back.
//!
//! | Type                 | Returned by                                         |
//! |----------------------|-----------------------------------------------------|
//! | [`RunResult`]        | `POST /run` (200)                                   |
//! | [`RunFailure`]       | `POST /run` (404, 500, 504)                         |
//! | [`RunTrace`]         | the `trace` in both of the above                    |
//! | [`WorkflowList`]     | `GET /workflows`                                    |
//! | [`WorkflowDefinition`] | `GET /workflows/{name}`                           |
//! | [`Health`]           | `GET /health`                                       |
//! | [`ErrorBody`]        | 400s, and 404 from `GET /workflows/{name}`          |

mod common;
mod run_failure;
mod run_result;
mod trace;
mod workflow;

pub use common::{ErrorBody, Health};
pub use run_failure::RunFailure;
pub use run_result::{RunOutcome, RunResult};
pub use trace::{LogEntry, LogLevel, RunTrace, StepStatus, StepTrace};
pub use workflow::{
    CheckResult, Edge, EdgeKind, TriggerInfo, UnitTypeList, WorkflowDefinition, WorkflowInfo,
    WorkflowList,
};
