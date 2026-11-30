//! Loads the config into an executable graph and runs workflows.

use std::{collections::BTreeMap, sync::Arc};

use serde::Serialize;
use serde_json::Value;
use thiserror::Error;

use crate::{
    config::{EngineConfig, WorkflowConfig},
    registry::Registry,
    unit::{Context, Transition, WorkflowUnit},
};

/// Problems found while turning the config into an [`Engine`].
#[derive(Debug, Error)]
pub enum ConfigError {
    #[error("workflow `{workflow}`: start unit `{start}` is not defined")]
    MissingStart { workflow: String, start: String },
    #[error("workflow `{workflow}`, unit `{unit}`: unknown unit type `{kind}`")]
    UnknownType {
        workflow: String,
        unit: String,
        kind: String,
    },
    #[error("workflow `{workflow}`, unit `{unit}`: invalid params: {source}")]
    BadParams {
        workflow: String,
        unit: String,
        #[source]
        source: anyhow::Error,
    },
    #[error("workflow `{workflow}`, unit `{unit}`: {field} points to undefined unit `{target}`")]
    DanglingTarget {
        workflow: String,
        unit: String,
        field: String,
        target: String,
    },
    #[error("workflow `{workflow}`: max_steps must be at least 1")]
    ZeroMaxSteps { workflow: String },
}

/// Problems that stop a single run.
#[derive(Debug, Error)]
pub enum EngineError {
    #[error("unknown workflow `{0}`")]
    UnknownWorkflow(String),
    #[error("unit `{unit}` failed: {source}")]
    UnitFailed {
        unit: String,
        #[source]
        source: anyhow::Error,
        trace: Vec<String>,
    },
    #[error("unit `{unit}` returned route `{label}`, which is not in its routes ({available:?})")]
    UnknownRoute {
        unit: String,
        label: String,
        available: Vec<String>,
        trace: Vec<String>,
    },
    #[error("workflow did not finish within {max_steps} steps")]
    MaxStepsExceeded {
        max_steps: usize,
        trace: Vec<String>,
    },
}

impl EngineError {
    /// Units that ran before the error, if the run got that far.
    pub fn trace(&self) -> &[String] {
        match self {
            EngineError::UnknownWorkflow(_) => &[],
            EngineError::UnitFailed { trace, .. }
            | EngineError::UnknownRoute { trace, .. }
            | EngineError::MaxStepsExceeded { trace, .. } => trace,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum RunOutcome {
    /// A unit returned [`Transition::Output`].
    Output,
    /// The run finished without output.
    Ended,
}

#[derive(Debug, Clone, Serialize)]
pub struct RunResult {
    pub workflow: String,
    pub outcome: RunOutcome,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub output: Option<Value>,
    pub trace: Vec<String>,
}

struct Node {
    unit: Arc<dyn WorkflowUnit>,
    routes: BTreeMap<String, String>,
    next: Option<String>,
}

struct Workflow {
    start: String,
    max_steps: usize,
    nodes: BTreeMap<String, Node>,
}

/// Summary of a loaded workflow, for listing.
#[derive(Debug, Clone, Serialize)]
pub struct WorkflowInfo {
    pub name: String,
    pub start: String,
    pub units: Vec<String>,
}

pub struct Engine {
    workflows: BTreeMap<String, Workflow>,
}

impl Engine {
    /// Builds every unit and checks that every `start`, `routes` and `next`
    /// target exists, so a bad config fails at startup, not mid-request.
    pub fn new(config: &EngineConfig, registry: &Registry) -> Result<Self, ConfigError> {
        let workflows = config
            .workflows
            .iter()
            .map(|(name, wf)| Ok((name.clone(), build_workflow(name, wf, registry)?)))
            .collect::<Result<_, ConfigError>>()?;
        Ok(Self { workflows })
    }

    pub fn workflows(&self) -> Vec<WorkflowInfo> {
        self.workflows
            .iter()
            .map(|(name, wf)| WorkflowInfo {
                name: name.clone(),
                start: wf.start.clone(),
                units: wf.nodes.keys().cloned().collect(),
            })
            .collect()
    }

    pub async fn run(&self, name: &str, input: Value) -> Result<RunResult, EngineError> {
        let wf = self
            .workflows
            .get(name)
            .ok_or_else(|| EngineError::UnknownWorkflow(name.to_string()))?;

        let mut ctx = Context::new(name, input);
        let mut current = wf.start.clone();

        for _ in 0..wf.max_steps {
            // Every target was checked in `build_workflow`.
            let node = &wf.nodes[&current];
            ctx.trace.push(current.clone());
            tracing::debug!(workflow = name, unit = %current, "running unit");

            let fail = |source: anyhow::Error, ctx: &Context| EngineError::UnitFailed {
                unit: current.clone(),
                source,
                trace: ctx.trace.clone(),
            };
            node.unit.run(&mut ctx).await.map_err(|e| fail(e, &ctx))?;
            let transition = node.unit.next(&ctx).await.map_err(|e| fail(e, &ctx))?;

            let finish = |outcome, output, ctx: Context| RunResult {
                workflow: name.to_string(),
                outcome,
                output,
                trace: ctx.trace,
            };
            current = match transition {
                Transition::Goto(label) => match node.routes.get(&label) {
                    Some(target) => target.clone(),
                    None => {
                        return Err(EngineError::UnknownRoute {
                            unit: current,
                            label,
                            available: node.routes.keys().cloned().collect(),
                            trace: ctx.trace,
                        })
                    }
                },
                Transition::Default => match &node.next {
                    Some(target) => target.clone(),
                    None => return Ok(finish(RunOutcome::Ended, None, ctx)),
                },
                Transition::Output(value) => {
                    return Ok(finish(RunOutcome::Output, Some(value), ctx))
                }
                Transition::End => return Ok(finish(RunOutcome::Ended, None, ctx)),
            };
        }

        Err(EngineError::MaxStepsExceeded {
            max_steps: wf.max_steps,
            trace: ctx.trace,
        })
    }
}

fn build_workflow(
    name: &str,
    wf: &WorkflowConfig,
    registry: &Registry,
) -> Result<Workflow, ConfigError> {
    if wf.max_steps == 0 {
        return Err(ConfigError::ZeroMaxSteps {
            workflow: name.into(),
        });
    }
    if !wf.units.contains_key(&wf.start) {
        return Err(ConfigError::MissingStart {
            workflow: name.into(),
            start: wf.start.clone(),
        });
    }

    let mut nodes = BTreeMap::new();
    for (id, cfg) in &wf.units {
        let dangling = |field: String, target: &String| ConfigError::DanglingTarget {
            workflow: name.into(),
            unit: id.clone(),
            field,
            target: target.clone(),
        };
        for (label, target) in &cfg.routes {
            if !wf.units.contains_key(target) {
                return Err(dangling(format!("routes.{label}"), target));
            }
        }
        if let Some(target) = &cfg.next {
            if !wf.units.contains_key(target) {
                return Err(dangling("next".into(), target));
            }
        }

        let unit = registry
            .build(&cfg.kind, &cfg.params)
            .ok_or_else(|| ConfigError::UnknownType {
                workflow: name.into(),
                unit: id.clone(),
                kind: cfg.kind.clone(),
            })?
            .map_err(|source| ConfigError::BadParams {
                workflow: name.into(),
                unit: id.clone(),
                source,
            })?;

        nodes.insert(
            id.clone(),
            Node {
                unit,
                routes: cfg.routes.clone(),
                next: cfg.next.clone(),
            },
        );
    }

    Ok(Workflow {
        start: wf.start.clone(),
        max_steps: wf.max_steps,
        nodes,
    })
}
