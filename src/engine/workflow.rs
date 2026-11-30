//! A workflow from the config, built into a graph of units.

use std::{collections::BTreeMap, sync::Arc, time::Duration};

use indexmap::IndexMap;

use super::{duration_ms_u64, ConfigError, Registry};
use crate::{
    config::WorkflowConfig,
    response::{Edge, EdgeKind, WorkflowDefinition},
    workflow_unit::WorkflowUnit,
};

pub(super) struct Node {
    pub(super) kind: String,
    pub(super) unit: Arc<dyn WorkflowUnit>,
    pub(super) routes: IndexMap<String, String>,
    pub(super) next: Option<String>,
}

pub(super) struct Workflow {
    pub(super) start: String,
    pub(super) max_steps: usize,
    pub(super) timeout: Duration,
    pub(super) nodes: BTreeMap<String, Node>,
    pub(super) config: WorkflowConfig,
}

impl Workflow {
    pub(super) fn definition(&self, name: &str) -> WorkflowDefinition {
        let units = &self.config.units;
        let edges: Vec<Edge> = units
            .iter()
            .flat_map(|(id, unit)| {
                let routes = unit.routes.iter().map(|(label, to)| Edge {
                    from: id.clone(),
                    to: to.clone(),
                    via: EdgeKind::Route,
                    label: Some(label.clone()),
                });
                let next = unit.next.iter().map(|to| Edge {
                    from: id.clone(),
                    to: to.clone(),
                    via: EdgeKind::Next,
                    label: None,
                });
                routes.chain(next).collect::<Vec<_>>()
            })
            .collect();

        let mut order = vec![self.start.clone()];
        let mut i = 0;
        while i < order.len() {
            let from = order[i].clone();
            for edge in edges.iter().filter(|e| e.from == from) {
                if !order.contains(&edge.to) {
                    order.push(edge.to.clone());
                }
            }
            i += 1;
        }
        let unreachable: Vec<String> = units
            .keys()
            .filter(|id| !order.contains(id))
            .cloned()
            .collect();
        order.extend(unreachable.iter().cloned());

        WorkflowDefinition {
            name: name.to_string(),
            start: self.start.clone(),
            max_steps: self.max_steps,
            timeout_ms: duration_ms_u64(self.timeout),
            order,
            unreachable,
            units: units.clone(),
            edges,
            layout: self.config.layout.clone(),
        }
    }
}

pub(super) fn build_workflow(
    name: &str,
    wf: &WorkflowConfig,
    default_timeout_ms: u64,
    registry: &Registry,
) -> Result<Workflow, ConfigError> {
    let timeout_ms = wf.timeout_ms.unwrap_or(default_timeout_ms);
    if timeout_ms == 0 {
        return Err(ConfigError::ZeroTimeout {
            workflow: name.into(),
        });
    }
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
                kind: cfg.kind.clone(),
                unit,
                routes: cfg.routes.clone(),
                next: cfg.next.clone(),
            },
        );
    }

    Ok(Workflow {
        start: wf.start.clone(),
        max_steps: wf.max_steps,
        timeout: Duration::from_millis(timeout_ms),
        nodes,
        config: wf.clone(),
    })
}
