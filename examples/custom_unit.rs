//! How to write your own unit and use it from a config.
//!
//!     cargo run --example custom_unit

use async_trait::async_trait;
use serde::Deserialize;
use serde_json::json;
use workflow_engine::{Context, Engine, EngineConfig, Registry, Transition, WorkflowUnit};

/// Scores a customer and picks a branch. `run` does the work, `next` decides
/// the branch; the config decides which unit each branch leads to.
#[derive(Deserialize)]
struct RiskScore {
    /// Score at or above which a customer counts as risky.
    limit: i64,
}

#[async_trait]
impl WorkflowUnit for RiskScore {
    async fn run(&self, ctx: &mut Context) -> anyhow::Result<()> {
        let age = ctx
            .get("account_age_days")
            .and_then(|v| v.as_i64())
            .unwrap_or(0);
        let score = (365 - age).max(0) / 10;
        ctx.set("risk_score", score);
        if ctx.get("account_age_days").is_none() {
            ctx.warn("account_age_days missing, treating account as new");
        }
        ctx.info(format!("risk score {score} (limit {})", self.limit));
        Ok(())
    }

    async fn next(&self, ctx: &Context) -> anyhow::Result<Transition> {
        let score = ctx.data["risk_score"].as_i64().unwrap_or(0);
        Ok(if score >= self.limit {
            Transition::goto("risky")
        } else {
            Transition::goto("safe")
        })
    }
}

const CONFIG: &str = r#"
workflows:
  signup:
    start: trigger
    units:
      trigger:
        type: http_trigger
        next: score
      score:
        type: risk_score
        params: { limit: 20 }
        routes: { risky: review, safe: welcome }
      review:
        type: respond
        params: { body: { action: manual_review }, include_data: true }
      welcome:
        type: respond
        params: { body: { action: welcome_email }, include_data: true }
"#;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let mut registry = Registry::with_builtins();
    registry.register::<RiskScore>("risk_score");

    let engine = Engine::new(&EngineConfig::from_yaml_str(CONFIG)?, &registry)?;

    for age in [10, 300] {
        let result = engine
            .run("signup", json!({ "account_age_days": age }))
            .await?;
        println!("{}", serde_json::to_string_pretty(&result)?);
    }
    Ok(())
}
