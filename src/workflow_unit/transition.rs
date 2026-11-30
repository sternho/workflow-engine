use serde_json::Value;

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

    /// Short name used in the trace: `goto`, `default`, `output` or `end`.
    pub fn name(&self) -> &'static str {
        match self {
            Transition::Goto(_) => "goto",
            Transition::Default => "default",
            Transition::Output(_) => "output",
            Transition::End => "end",
        }
    }
}
