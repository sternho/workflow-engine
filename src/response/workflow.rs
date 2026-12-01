//! Responses of `GET /workflows` and `GET /workflows/{name}`.

use indexmap::IndexMap;
use serde::Serialize;
use utoipa::ToSchema;

use crate::config::UnitConfig;

/// Body of `GET /workflows`.
#[derive(Debug, Serialize, ToSchema)]
pub struct WorkflowList {
    /// Loaded workflows, in config order.
    pub workflows: Vec<WorkflowInfo>,
    /// Whether workflows can be created, changed and deleted through the API
    /// (only when the config is in MongoDB).
    pub editable: bool,
    /// Where the config comes from, e.g. `mongodb workflow_engine.workflows`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source: Option<String>,
}

/// Body of `GET /unit-types`.
#[derive(Debug, Serialize, ToSchema)]
pub struct UnitTypeList {
    pub unit_types: Vec<crate::engine::UnitTypeInfo>,
}

/// Body of `PUT /workflows/{name}?dry_run=true`.
#[derive(Debug, Serialize, ToSchema)]
pub struct CheckResult {
    /// Always true: an invalid workflow gets a 422 instead.
    pub valid: bool,
    /// The workflow as it would be loaded.
    pub definition: WorkflowDefinition,
}

/// Summary of a loaded workflow, for listing.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct WorkflowInfo {
    pub name: String,
    pub start: String,
    /// How a run of this workflow begins.
    pub trigger: TriggerInfo,
    pub timeout_ms: u64,
    pub units: Vec<String>,
}

/// How a workflow's runs begin: its start unit.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, ToSchema)]
pub struct TriggerInfo {
    /// `http` (`POST /run`), `kafka` (a message on `topic`), or the type of
    /// a custom start unit.
    #[serde(rename = "type")]
    #[schema(example = "kafka")]
    pub kind: String,
    /// The Kafka topic, for `kafka`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub topic: Option<String>,
}

/// The full definition of a workflow, as returned by `GET /workflows/{name}`.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct WorkflowDefinition {
    pub name: String,
    pub start: String,
    pub max_steps: usize,
    /// A run is stopped after this many milliseconds.
    pub timeout_ms: u64,
    /// Unit ids in the order a breadth-first walk from `start` reaches them
    /// (branches in the order they are written in the config), followed by
    /// any units that cannot be reached.
    pub order: Vec<String>,
    /// Units that no path from `start` leads to.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub unreachable: Vec<String>,
    /// Each unit as written in the config (same order): `type`, `params`,
    /// `routes`, `next`.
    pub units: IndexMap<String, UnitConfig>,
    /// Every possible move between units, for drawing the graph.
    pub edges: Vec<Edge>,
    /// Unit positions saved by the workflow editor, if any.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub layout: Option<IndexMap<String, crate::config::Position>>,
}

/// One possible move from `from` to `to`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, ToSchema)]
pub struct Edge {
    pub from: String,
    pub to: String,
    /// `route` (the unit returned `goto(label)`) or `next` (it returned `Default`).
    pub via: EdgeKind,
    /// The route label; absent for `next` edges.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum EdgeKind {
    Route,
    Next,
}
