//! The base "class" that every workflow step implements.

use async_trait::async_trait;
use serde_json::{Map, Value};

/// What a unit wants the engine to do after it has run.
#[derive(Debug, Clone, PartialEq)]
pub enum Transition {
    /// Follow the route with this label. The label is looked up in the
    /// unit's `routes` table in the config file, so the unit only decides
    /// *which branch*, while the config decides *which unit* that branch is.
    Goto(String),
    /// Follow the unit's `next` entry in the config. If there is none, the
    /// workflow ends without output.
    Default,
    /// Stop the workflow and return this value to the caller.
    Output(Value),
    /// Stop the workflow without returning anything.
    End,
}

impl Transition {
    pub fn goto(label: impl Into<String>) -> Self {
        Transition::Goto(label.into())
    }
}

/// State shared by every unit during one workflow run.
#[derive(Debug, Clone)]
pub struct Context {
    /// Name of the workflow being run.
    pub workflow: String,
    /// The request body the run was started with. Read-only by convention.
    pub input: Value,
    /// Scratch space units can read and write to pass data along.
    pub data: Map<String, Value>,
    /// Ids of the units that have run so far, in order.
    pub trace: Vec<String>,
}

impl Context {
    pub fn new(workflow: impl Into<String>, input: Value) -> Self {
        Self {
            workflow: workflow.into(),
            input,
            data: Map::new(),
            trace: Vec::new(),
        }
    }

    /// Looks a key up in `data` first, then in the top level of `input`.
    pub fn get(&self, key: &str) -> Option<&Value> {
        self.data.get(key).or_else(|| self.input.get(key))
    }

    pub fn set(&mut self, key: impl Into<String>, value: impl Into<Value>) {
        self.data.insert(key.into(), value.into());
    }
}

/// The parent "class" of every workflow step.
///
/// Both methods have default implementations, so an implementor only
/// overrides what it needs:
///
/// * [`run`](WorkflowUnit::run) does the unit's work (call an API, compute,
///   write to `ctx.data`, ...). Default: do nothing.
/// * [`next`](WorkflowUnit::next) decides where the workflow goes from here.
///   Default: [`Transition::Default`], i.e. follow `next` from the config.
///
/// A unit instance is created once when the config is loaded and shared by
/// all requests, so keep per-request state in the [`Context`], not in `self`.
#[async_trait]
pub trait WorkflowUnit: Send + Sync {
    async fn run(&self, _ctx: &mut Context) -> anyhow::Result<()> {
        Ok(())
    }

    async fn next(&self, _ctx: &Context) -> anyhow::Result<Transition> {
        Ok(Transition::Default)
    }
}
