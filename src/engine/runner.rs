//! [`Engine`]: runs workflows.

use std::{
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use indexmap::IndexMap;
use opentelemetry::{trace::TraceContextExt as _, KeyValue};
use serde_json::{Map, Value};
use thiserror::Error;
use tracing::{field::Empty, Instrument as _};
use tracing_opentelemetry::OpenTelemetrySpanExt as _;

use super::{
    duration_ms_u64,
    metrics::Metrics,
    millis, unix_ms,
    workflow::{build_workflow, Node, Workflow},
    ConfigError, EngineError, Registry, UnitTypeInfo,
};
use crate::{
    config::{EngineConfig, WorkflowConfig},
    response::{
        RunFailure, RunOutcome, RunResult, RunTrace, StepStatus, StepTrace, WorkflowDefinition,
        WorkflowInfo,
    },
    workflow_unit::{context::take_logs, Context, Transition},
};

/// Runs workflows. Cheap to clone: clones share the loaded workflows.
#[derive(Clone)]
pub struct Engine {
    inner: Arc<Inner>,
}

struct Inner {
    workflows: IndexMap<String, Workflow>,
    metrics: Metrics,
    unit_types: Vec<UnitTypeInfo>,
    default_timeout_ms: u64,
}

/// What the run's task has done so far. Shared with [`Engine::run`] so a run
/// that times out or panics can still report its trace.
#[derive(Default)]
struct Progress {
    steps: Vec<StepTrace>,
    running: Option<RunningUnit>,
}

struct RunningUnit {
    unit: String,
    kind: String,
    start_ms: f64,
    started: Instant,
}

fn lock(p: &Mutex<Progress>) -> std::sync::MutexGuard<'_, Progress> {
    p.lock().unwrap_or_else(|e| e.into_inner())
}

impl Engine {
    /// Builds every unit and checks that every `start`, `routes` and `next`
    /// target exists, so a bad config fails at startup, not mid-request.
    pub fn new(config: &EngineConfig, registry: &Registry) -> Result<Self, ConfigError> {
        let workflows = config
            .workflows
            .iter()
            .map(|(name, wf)| {
                let workflow = build_workflow(name, wf, config.default_timeout_ms, registry)?;
                Ok((name.clone(), workflow))
            })
            .collect::<Result<_, ConfigError>>()?;
        Ok(Self {
            inner: Arc::new(Inner {
                workflows,
                metrics: Metrics::new(),
                unit_types: registry.unit_types(),
                default_timeout_ms: config.default_timeout_ms,
            }),
        })
    }

    /// The full definition of one workflow, or `None` if there is no such workflow.
    pub fn workflow(&self, name: &str) -> Option<WorkflowDefinition> {
        self.inner.workflows.get(name).map(|wf| wf.definition(name))
    }

    /// Timeout of workflows that do not set their own.
    pub fn default_timeout_ms(&self) -> u64 {
        self.inner.default_timeout_ms
    }

    /// The unit types the config may use.
    pub fn unit_types(&self) -> &[UnitTypeInfo] {
        &self.inner.unit_types
    }

    /// One workflow's config as loaded (`layout` included).
    pub fn workflow_config(&self, name: &str) -> Option<&WorkflowConfig> {
        self.inner.workflows.get(name).map(|w| &w.config)
    }

    /// Names of the loaded workflows, in order.
    pub fn names(&self) -> Vec<String> {
        self.inner.workflows.keys().cloned().collect()
    }

    /// Workflows started by a `kafka_trigger` unit, with that unit's params.
    pub fn kafka_triggers(&self) -> Vec<(String, crate::kafka::KafkaTriggerParams)> {
        self.inner
            .workflows
            .iter()
            .filter_map(|(name, wf)| wf.kafka_trigger.clone().map(|t| (name.clone(), t)))
            .collect()
    }

    pub fn has_workflow(&self, name: &str) -> bool {
        self.inner.workflows.contains_key(name)
    }

    /// Whether `name` has the same definition and effective timeout in both engines.
    pub(crate) fn same_workflow(&self, other: &Engine, name: &str) -> bool {
        match (
            self.inner.workflows.get(name),
            other.inner.workflows.get(name),
        ) {
            (Some(a), Some(b)) => a.config == b.config && a.timeout == b.timeout,
            _ => false,
        }
    }

    pub fn workflows(&self) -> Vec<WorkflowInfo> {
        self.inner
            .workflows
            .iter()
            .map(|(name, wf)| WorkflowInfo {
                name: name.clone(),
                start: wf.start.clone(),
                trigger: wf.trigger.clone(),
                timeout_ms: duration_ms_u64(wf.timeout),
                units: wf.config.units.keys().cloned().collect(),
            })
            .collect()
    }

    pub async fn run(&self, name: &str, request: Value) -> Result<RunResult, RunFailure> {
        self.run_with_data(name, request, Map::new()).await
    }

    /// Like [`run`](Self::run), with `data` already holding some values, e.g.
    /// `data.kafka` for a run started by a Kafka message.
    pub async fn run_with_data(
        &self,
        name: &str,
        request: Value,
        data: Map<String, Value>,
    ) -> Result<RunResult, RunFailure> {
        let span = tracing::info_span!(
            "workflow.run",
            otel.name = format!("workflow {name}"),
            workflow.name = name,
            workflow.outcome = Empty,
            workflow.steps = Empty,
            otel.status_code = Empty,
            otel.status_description = Empty,
        );
        let trace_id = Some(span.context().span().span_context().clone())
            .filter(|c| c.is_valid())
            .map(|c| c.trace_id().to_string());

        self.run_inner(name, request, data, trace_id, &span)
            .instrument(span.clone())
            .await
    }

    async fn run_inner(
        &self,
        name: &str,
        request: Value,
        data: Map<String, Value>,
        trace_id: Option<String>,
        span: &tracing::Span,
    ) -> Result<RunResult, RunFailure> {
        let started_at_unix_ms = unix_ms();
        let started = Instant::now();
        let progress = Arc::new(Mutex::new(Progress::default()));

        let result = match self.inner.workflows.get(name) {
            Some(wf) => {
                self.run_with_timeout(name, wf.timeout, request, data, started, &progress)
                    .await
            }
            None => Err(EngineError::UnknownWorkflow(name.to_string())),
        };
        let steps = std::mem::take(&mut lock(&progress).steps);

        let trace = RunTrace {
            trace_id,
            started_at_unix_ms,
            duration_ms: millis(started.elapsed()),
            steps,
        };
        let result_label = match &result {
            Ok((RunOutcome::Output, _)) => "output",
            Ok((RunOutcome::Ended, _)) => "ended",
            Err(EngineError::TimedOut { .. }) => "timeout",
            Err(_) => "error",
        };
        span.record("workflow.outcome", result_label);
        span.record("workflow.steps", trace.steps.len());
        if let Err(e) = &result {
            span.record("otel.status_code", "ERROR");
            span.record("otel.status_description", e.to_string());
        }
        // Unknown names are not recorded, so callers cannot grow the
        // metric's cardinality without bound.
        if !matches!(result, Err(EngineError::UnknownWorkflow(_))) {
            let attrs = [
                KeyValue::new("workflow", name.to_string()),
                KeyValue::new("result", result_label),
            ];
            self.inner.metrics.runs.add(1, &attrs);
            self.inner
                .metrics
                .run_duration
                .record(trace.duration_ms, &attrs);
        }

        tracing::info!(
            workflow = name,
            duration_ms = trace.duration_ms,
            units = ?trace.units(),
            result = result_label,
            "workflow run finished"
        );
        match result {
            Ok((outcome, output)) => Ok(RunResult {
                workflow: name.to_string(),
                outcome,
                output,
                trace,
            }),
            Err(error) => Err(RunFailure {
                workflow: name.to_string(),
                error,
                trace,
            }),
        }
    }
}

impl Engine {
    /// Runs the workflow in its own task and stops it once `timeout` has
    /// passed. The separate task also means a unit that blocks its thread
    /// cannot hold up the reply, and a unit that panics fails only its run.
    async fn run_with_timeout(
        &self,
        name: &str,
        timeout: Duration,
        request: Value,
        data: Map<String, Value>,
        started: Instant,
        progress: &Arc<Mutex<Progress>>,
    ) -> Result<(RunOutcome, Option<Value>), EngineError> {
        let mut ctx = Context::new(name, request).with_deadline(started + timeout);
        ctx.data.extend(data);
        let logs = ctx.log_buffer();

        let task = tokio::spawn({
            let engine = self.clone();
            let name = name.to_string();
            let progress = progress.clone();
            async move {
                let inner = &engine.inner;
                execute(&inner.workflows[&name], ctx, &progress, &inner.metrics).await
            }
            .instrument(tracing::Span::current())
        });
        let abort = task.abort_handle();

        let (error, step_error) = match tokio::time::timeout(timeout, task).await {
            Ok(Ok(result)) => return result,
            Ok(Err(join_error)) => {
                let message = panic_message(join_error);
                let unit = lock(progress).running.as_ref().map(|r| r.unit.clone());
                let err = EngineError::UnitPanicked {
                    unit: unit.unwrap_or_default(),
                    message,
                };
                let text = err.to_string();
                (err, text)
            }
            Err(_elapsed) => {
                // Takes effect at the unit's next `.await`; see
                // `Context::check_deadline` for units that never await.
                abort.abort();
                let unit = lock(progress).running.as_ref().map(|r| r.unit.clone());
                tracing::warn!(
                    workflow = name,
                    unit = unit.as_deref(),
                    timeout_ms = duration_ms_u64(timeout),
                    "workflow timed out; cancelling it"
                );
                let err = EngineError::TimedOut {
                    timeout_ms: duration_ms_u64(timeout),
                    unit,
                };
                let text = err.to_string();
                (err, text)
            }
        };

        // Record the unit that was cut short as a failed step.
        let mut p = lock(progress);
        if let Some(running) = p.running.take() {
            let step = StepTrace {
                unit: running.unit.clone(),
                kind: running.kind.clone(),
                status: StepStatus::Failed,
                start_ms: running.start_ms,
                duration_ms: millis(running.started.elapsed()),
                transition: None,
                route: None,
                next: None,
                logs: take_logs(&logs),
                error: Some(step_error),
            };
            self.inner.metrics.unit_duration.record(
                step.duration_ms,
                &[
                    KeyValue::new("workflow", name.to_string()),
                    KeyValue::new("unit", running.unit),
                    KeyValue::new("status", "failed"),
                ],
            );
            p.steps.push(step);
        }
        Err(error)
    }
}

fn panic_message(err: tokio::task::JoinError) -> String {
    match err.try_into_panic() {
        Ok(payload) => payload
            .downcast_ref::<&str>()
            .map(|s| s.to_string())
            .or_else(|| payload.downcast_ref::<String>().cloned())
            .unwrap_or_else(|| "unknown panic".to_string()),
        Err(err) => err.to_string(),
    }
}

async fn execute(
    wf: &Workflow,
    mut ctx: Context,
    progress: &Mutex<Progress>,
    metrics: &Metrics,
) -> Result<(RunOutcome, Option<Value>), EngineError> {
    let mut current = wf.start.clone();

    for _ in 0..wf.max_steps {
        // Lets the timeout (and other requests) in even when units never
        // await, e.g. a config whose routes loop through quick units.
        tokio::task::consume_budget().await;
        if ctx.deadline_passed() {
            return Err(EngineError::TimedOut {
                timeout_ms: duration_ms_u64(wf.timeout),
                unit: None,
            });
        }

        // Every target was checked in `build_workflow`.
        let node = &wf.nodes[&current];
        ctx.begin_unit(&current);
        let start_ms = ctx.elapsed_ms();
        let unit_started = Instant::now();
        lock(progress).running = Some(RunningUnit {
            unit: current.clone(),
            kind: node.kind.clone(),
            start_ms,
            started: unit_started,
        });

        let span = tracing::info_span!(
            "workflow.unit",
            otel.name = format!("unit {current}"),
            workflow.name = %ctx.workflow,
            workflow.unit.id = %current,
            workflow.unit.type = %node.kind,
            workflow.unit.transition = Empty,
            workflow.unit.route = Empty,
            workflow.unit.next = Empty,
            otel.status_code = Empty,
            otel.status_description = Empty,
        );
        let result = async {
            node.unit.run(&mut ctx).await?;
            node.unit.next(&ctx).await
        }
        .instrument(span.clone())
        .await;

        let mut step = StepTrace {
            unit: current.clone(),
            kind: node.kind.clone(),
            status: StepStatus::Ok,
            start_ms,
            duration_ms: millis(unit_started.elapsed()),
            transition: None,
            route: None,
            next: None,
            logs: ctx.take_logs(),
            error: None,
        };
        // A unit that gave up because of `ctx.check_deadline()` (or any
        // error after the deadline) counts as a timeout.
        let result = match result {
            Err(_) if ctx.deadline_passed() => Err(TimedOutInUnit.into()),
            other => other,
        };
        let outcome = step_outcome(node, &current, result, &mut step, wf.timeout);

        span.record("workflow.unit.transition", step.transition);
        span.record("workflow.unit.route", step.route.as_deref());
        span.record("workflow.unit.next", step.next.as_deref());
        if let Some(error) = &step.error {
            span.record("otel.status_code", "ERROR");
            span.record("otel.status_description", error.as_str());
        }
        let status = match step.status {
            StepStatus::Ok => "ok",
            StepStatus::Failed => "failed",
        };
        metrics.unit_duration.record(
            step.duration_ms,
            &[
                KeyValue::new("workflow", ctx.workflow.clone()),
                KeyValue::new("unit", current.clone()),
                KeyValue::new("status", status),
            ],
        );
        tracing::debug!(
            parent: &span,
            duration_ms = step.duration_ms,
            status,
            "unit finished"
        );
        {
            let mut p = lock(progress);
            p.running = None;
            p.steps.push(step);
        }

        match outcome {
            StepOutcome::Continue(target) => current = target,
            StepOutcome::Finish(outcome, output) => return Ok((outcome, output)),
            StepOutcome::Fail(err) => return Err(err),
        }
    }

    Err(EngineError::MaxStepsExceeded {
        max_steps: wf.max_steps,
    })
}

/// Marks a unit error that happened after the deadline.
#[derive(Debug, Error)]
#[error("timed out")]
struct TimedOutInUnit;

enum StepOutcome {
    Continue(String),
    Finish(RunOutcome, Option<Value>),
    Fail(EngineError),
}

/// Turns what a unit returned into the next move, filling in `step`.
fn step_outcome(
    node: &Node,
    current: &str,
    result: anyhow::Result<Transition>,
    step: &mut StepTrace,
    timeout: Duration,
) -> StepOutcome {
    let transition = match result {
        Ok(t) => t,
        Err(source) if source.is::<TimedOutInUnit>() => {
            return fail(
                step,
                EngineError::TimedOut {
                    timeout_ms: duration_ms_u64(timeout),
                    unit: Some(current.to_string()),
                },
            )
        }
        Err(source) => {
            return fail(
                step,
                EngineError::UnitFailed {
                    unit: current.to_string(),
                    source,
                },
            )
        }
    };
    step.transition = Some(transition.name());

    match transition {
        Transition::Goto(label) => {
            step.route = Some(label.clone());
            match node.routes.get(&label) {
                Some(target) => {
                    step.next = Some(target.clone());
                    StepOutcome::Continue(target.clone())
                }
                None => fail(
                    step,
                    EngineError::UnknownRoute {
                        unit: current.to_string(),
                        label,
                        available: node.routes.keys().cloned().collect(),
                    },
                ),
            }
        }
        Transition::Default => match &node.next {
            Some(target) => {
                step.next = Some(target.clone());
                StepOutcome::Continue(target.clone())
            }
            None => StepOutcome::Finish(RunOutcome::Ended, None),
        },
        Transition::Output(value) => StepOutcome::Finish(RunOutcome::Output, Some(value)),
        Transition::End => StepOutcome::Finish(RunOutcome::Ended, None),
    }
}

fn fail(step: &mut StepTrace, err: EngineError) -> StepOutcome {
    step.status = StepStatus::Failed;
    step.error = Some(err.to_string());
    StepOutcome::Fail(err)
}
