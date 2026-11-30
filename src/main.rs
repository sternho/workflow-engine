use std::{net::SocketAddr, sync::Arc};

use anyhow::Context as _;
use workflow_engine::{server, telemetry, Engine, EngineConfig, Registry};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let telemetry = telemetry::init()?;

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
    tracing::info!(%addr, swagger_ui = server::SWAGGER_UI_PATH, "listening");
    let mut app = server::router(Arc::new(engine));
    let cors_origins = std::env::var("CORS_ALLOW_ORIGINS").unwrap_or_default();
    if let Some(cors) = server::cors_layer(&cors_origins).context("CORS_ALLOW_ORIGINS")? {
        tracing::info!(origins = %cors_origins, "CORS enabled");
        app = app.layer(cors);
    }
    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal())
        .await?;

    telemetry.shutdown();
    Ok(())
}

/// Resolves on Ctrl-C or, on Unix, SIGTERM (what container runtimes send).
async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let terminate = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut s) => {
                s.recv().await;
            }
            Err(_) => std::future::pending::<()>().await,
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }
    tracing::info!("shutting down");
}
