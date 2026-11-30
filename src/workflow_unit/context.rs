//! [`Context`]: the state of one run, handed to every unit.

use std::{
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use serde_json::{Map, Value};

use crate::response::{LogEntry, LogLevel};

/// State shared by every unit during one workflow run.
#[derive(Debug)]
pub struct Context {
    /// Name of the workflow being run.
    pub workflow: String,
    /// The `request` object from the run request. Read-only by convention.
    pub request: Value,
    /// Scratch space units can read and write to pass data along.
    pub data: Map<String, Value>,
    unit: String,
    started: Instant,
    deadline: Option<Instant>,
    // A Mutex so units can log from `next(&Context)` as well as `run`; an
    // Arc so the engine can still collect the logs of a unit that timed out.
    logs: Arc<Mutex<Vec<LogEntry>>>,
}

impl Context {
    pub fn new(workflow: impl Into<String>, request: Value) -> Self {
        Self {
            workflow: workflow.into(),
            request,
            data: Map::new(),
            unit: String::new(),
            started: Instant::now(),
            deadline: None,
            logs: Arc::default(),
        }
    }

    /// Time left before the workflow's timeout, or `None` if there is no
    /// timeout. Zero once the deadline has passed.
    pub fn remaining(&self) -> Option<Duration> {
        self.deadline
            .map(|d| d.saturating_duration_since(Instant::now()))
    }

    /// Returns an error once the workflow's timeout has passed.
    ///
    /// The engine stops a timed-out unit at its next `.await`. A unit that
    /// loops without awaiting cannot be stopped from outside, so call this
    /// inside such loops (`ctx.check_deadline()?;`) to give up in time.
    pub fn check_deadline(&self) -> anyhow::Result<()> {
        if self.deadline_passed() {
            anyhow::bail!("workflow timeout reached");
        }
        Ok(())
    }

    /// Looks a key up in `data` first, then in the top level of `request`.
    pub fn get(&self, key: &str) -> Option<&Value> {
        self.data.get(key).or_else(|| self.request.get(key))
    }

    pub fn set(&mut self, key: impl Into<String>, value: impl Into<Value>) {
        self.data.insert(key.into(), value.into());
    }

    /// Id of the unit that is running now.
    pub fn unit(&self) -> &str {
        &self.unit
    }

    /// Records a message for the current unit. It appears in the response's
    /// `trace.steps[].logs` and is also emitted to the server log.
    ///
    /// Logging at [`LogLevel::Error`] does not stop the workflow; return an
    /// `Err` from `run`/`next` for that.
    pub fn log(&self, level: LogLevel, message: impl Into<String>) {
        let message = message.into();
        let (workflow, unit) = (self.workflow.as_str(), self.unit.as_str());
        match level {
            LogLevel::Debug => tracing::debug!(workflow, unit, "{message}"),
            LogLevel::Info => tracing::info!(workflow, unit, "{message}"),
            LogLevel::Warn => tracing::warn!(workflow, unit, "{message}"),
            LogLevel::Error => tracing::error!(workflow, unit, "{message}"),
        }
        let entry = LogEntry {
            level,
            message,
            at_ms: self.elapsed_ms(),
        };
        self.logs
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(entry);
    }

    pub fn debug(&self, message: impl Into<String>) {
        self.log(LogLevel::Debug, message);
    }

    pub fn info(&self, message: impl Into<String>) {
        self.log(LogLevel::Info, message);
    }

    pub fn warn(&self, message: impl Into<String>) {
        self.log(LogLevel::Warn, message);
    }

    pub fn error(&self, message: impl Into<String>) {
        self.log(LogLevel::Error, message);
    }

    pub(crate) fn begin_unit(&mut self, unit: &str) {
        self.unit = unit.to_string();
    }

    pub(crate) fn take_logs(&mut self) -> Vec<LogEntry> {
        take_logs(&self.logs)
    }

    pub(crate) fn deadline_passed(&self) -> bool {
        self.remaining().is_some_and(|left| left.is_zero())
    }

    pub(crate) fn with_deadline(mut self, deadline: Instant) -> Self {
        self.deadline = Some(deadline);
        self
    }

    pub(crate) fn log_buffer(&self) -> Arc<Mutex<Vec<LogEntry>>> {
        self.logs.clone()
    }

    pub(crate) fn elapsed_ms(&self) -> f64 {
        crate::engine::millis(self.started.elapsed())
    }
}

pub(crate) fn take_logs(logs: &Mutex<Vec<LogEntry>>) -> Vec<LogEntry> {
    std::mem::take(&mut *logs.lock().unwrap_or_else(|e| e.into_inner()))
}
