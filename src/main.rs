use std::net::SocketAddr;

use anyhow::Context as _;
use workflow_engine::{
    config::{ConfigSource, ImportMode, MongoConfigStore, DEFAULT_MONGODB_DATABASE},
    kafka::{KafkaSettings, TriggerManager},
    server::{self, ServerOptions},
    telemetry, Engine, EngineConfig, LiveEngine, Registry,
};

const USAGE: &str = "\
Usage:
  workflow-engine                         Run the HTTP server
  workflow-engine import <file.yaml> [--replace]
                                          Check a YAML config and write its workflows
                                          to MongoDB (MONGODB_URI, MONGODB_DATABASE).
                                          --replace also deletes workflows that are
                                          not in the file.";

/// Every unit type the config may use. Register your own units here, e.g.
///     registry.register::<MyUnit>("my_unit");
fn registry() -> Registry {
    Registry::with_builtins()
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match args.first().map(String::as_str) {
        None | Some("serve") => serve().await,
        Some("import") => import(&args[1..]).await,
        Some("-h" | "--help" | "help") => {
            say(format_args!("{USAGE}"));
            Ok(())
        }
        Some(other) => anyhow::bail!("unknown command `{other}`\n\n{USAGE}"),
    }
}

async fn serve() -> anyhow::Result<()> {
    let telemetry = telemetry::init()?;

    let addr: SocketAddr = std::env::var("BIND_ADDR")
        .unwrap_or_else(|_| "0.0.0.0:8080".into())
        .parse()
        .context("BIND_ADDR is not a valid socket address")?;

    let source = ConfigSource::from_env().await?;
    tracing::info!(source = %source.describe(), "loading workflow config");
    let engine = LiveEngine::load(source, registry()).await?;
    for wf in engine.current().workflows() {
        tracing::info!(workflow = %wf.name, units = wf.units.len(), "loaded workflow");
    }

    let kafka = KafkaSettings::from_env();
    match &kafka {
        Some(k) => tracing::info!(brokers = %k.brokers, "Kafka configured"),
        None => tracing::info!(
            "KAFKA_BROKERS is not set: kafka_trigger and kafka_publish are unavailable"
        ),
    }
    engine.start_triggers(TriggerManager::new(kafka)).await;

    let admin_token = std::env::var("ADMIN_TOKEN").ok().filter(|t| !t.is_empty());
    if admin_token.is_none() {
        tracing::warn!(
            "ADMIN_TOKEN is not set: anyone who can reach the server can call POST /admin/reload"
        );
    }
    let mut app = server::router_with(engine.clone(), ServerOptions { admin_token });
    let cors_origins = std::env::var("CORS_ALLOW_ORIGINS").unwrap_or_default();
    if let Some(cors) = server::cors_layer(&cors_origins).context("CORS_ALLOW_ORIGINS")? {
        tracing::info!(origins = %cors_origins, "CORS enabled");
        app = app.layer(cors);
    }

    let listener = tokio::net::TcpListener::bind(addr).await?;
    tracing::info!(%addr, swagger_ui = server::SWAGGER_UI_PATH, "listening");
    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal())
        .await?;

    engine.stop_triggers().await;
    telemetry.shutdown();
    Ok(())
}

async fn import(args: &[String]) -> anyhow::Result<()> {
    let mut file = None;
    let mut mode = ImportMode::Merge;
    for arg in args {
        match arg.as_str() {
            "--replace" => mode = ImportMode::Replace,
            flag if flag.starts_with('-') => anyhow::bail!("unknown option `{flag}`\n\n{USAGE}"),
            path if file.is_none() => file = Some(path),
            extra => anyhow::bail!("unexpected argument `{extra}`\n\n{USAGE}"),
        }
    }
    let file = file.with_context(|| format!("import needs a YAML file\n\n{USAGE}"))?;

    // Same checks as the server, so the database never holds a config it would reject.
    let config = EngineConfig::from_file(file)?;
    Engine::new(&config, &registry()).with_context(|| format!("{file} is not a valid config"))?;

    let uri = std::env::var("MONGODB_URI").context("MONGODB_URI must be set for import")?;
    let database =
        std::env::var("MONGODB_DATABASE").unwrap_or_else(|_| DEFAULT_MONGODB_DATABASE.into());
    let store = MongoConfigStore::connect(&uri, &database).await?;
    let report = store.import(&config, mode).await?;

    say(format_args!("Imported {file} into {}:", store.describe()));
    for (label, names) in [
        ("added", &report.added),
        ("updated", &report.updated),
        ("unchanged", &report.unchanged),
        ("removed", &report.removed),
    ] {
        if !names.is_empty() {
            say(format_args!("  {label:<9} {}", names.join(", ")));
        }
    }
    say(format_args!(
        "Running servers pick this up on POST /admin/reload."
    ));
    Ok(())
}

/// Prints a line, ignoring a closed stdout (e.g. `... | head -1`) instead of
/// panicking like `println!` does.
fn say(line: std::fmt::Arguments) {
    use std::io::Write as _;
    let _ = writeln!(std::io::stdout(), "{line}");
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
