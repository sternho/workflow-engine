use async_trait::async_trait;

use super::{Context, Transition};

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
