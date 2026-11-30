use std::{net::SocketAddr, sync::Arc};

use anyhow::Context as _;
use tracing_subscriber::EnvFilter;
use workflow_engine::{server, Engine, EngineConfig, Registry};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()))
        .init();

    let config_path =
        std::env::var("WORKFLOW_CONFIG").unwrap_or_else(|_| "config/workflows.yaml".into());
    let addr: SocketAddr = std::env::var("BIND_ADDR")
        .unwrap_or_else(|_| "0.0.0.0:8080".into())
        .parse()
        .context("BIND_ADDR is not a valid socket address")?;

    // Register your own units here, e.g.
    //     registry.register::<MyUnit>("my_unit");
    let registry = Registry::with_builtins();

    let config = EngineConfig::from_file(&config_path)?;
    let engine = Engine::new(&config, &registry)
        .with_context(|| format!("invalid workflow config {config_path}"))?;
    for wf in engine.workflows() {
        tracing::info!(workflow = %wf.name, units = wf.units.len(), "loaded workflow");
    }

    let listener = tokio::net::TcpListener::bind(addr).await?;
    tracing::info!(%addr, "listening");
    axum::serve(listener, server::router(Arc::new(engine)))
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await?;
    Ok(())
}
