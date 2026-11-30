//! An [`Engine`] that can be swapped for a freshly loaded one while serving.

use std::sync::{Arc, RwLock};

use serde::Serialize;
use thiserror::Error;
use utoipa::ToSchema;

use super::{ConfigError, Engine, Registry};
use crate::config::{ConfigSource, LoadError};

/// The engine the server uses, plus how to reload it.
///
/// Requests take a cheap clone of the current [`Engine`], so a reload never
/// disturbs runs already in progress: they finish on the config they started
/// with.
#[derive(Clone)]
pub struct LiveEngine {
    current: Arc<RwLock<Engine>>,
    reloader: Option<Arc<Reloader>>,
}

struct Reloader {
    source: ConfigSource,
    registry: Registry,
    // One reload at a time, so two concurrent reloads cannot finish out of order.
    lock: tokio::sync::Mutex<()>,
}

/// Result of a successful reload.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct ReloadReport {
    /// Where the config was read from, e.g. `mongodb workflow_engine.workflows`.
    #[schema(example = "mongodb workflow_engine.workflows")]
    pub source: String,
    /// Workflows loaded now, in order.
    pub workflows: Vec<String>,
    pub added: Vec<String>,
    pub removed: Vec<String>,
    /// Workflows whose definition or effective timeout changed.
    pub changed: Vec<String>,
}

#[derive(Debug, Error)]
pub enum ReloadError {
    #[error("this server was started without a config source, so it cannot reload")]
    NotSupported,
    /// The source could not be read; the old config stays in use.
    #[error("cannot load config: {0}")]
    Unavailable(LoadError),
    /// The new config is invalid; the old config stays in use.
    #[error("new config rejected, keeping the current one: {0}")]
    Invalid(String),
}

impl From<Engine> for LiveEngine {
    fn from(engine: Engine) -> Self {
        Self {
            current: Arc::new(RwLock::new(engine)),
            reloader: None,
        }
    }
}

impl From<Arc<Engine>> for LiveEngine {
    fn from(engine: Arc<Engine>) -> Self {
        Engine::clone(&engine).into()
    }
}

impl LiveEngine {
    /// Loads the config from `source` and builds the first engine.
    pub async fn load(source: ConfigSource, registry: Registry) -> anyhow::Result<Self> {
        let config = source.load().await.map_err(|e| anyhow::anyhow!(e))?;
        let engine = Engine::new(&config, &registry).map_err(|e| {
            anyhow::anyhow!("invalid workflow config from {}: {e}", source.describe())
        })?;
        Ok(Self {
            current: Arc::new(RwLock::new(engine)),
            reloader: Some(Arc::new(Reloader {
                source,
                registry,
                lock: tokio::sync::Mutex::new(()),
            })),
        })
    }

    /// The engine to use for one request.
    pub fn current(&self) -> Engine {
        self.current
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    pub fn source(&self) -> Option<String> {
        self.reloader.as_ref().map(|r| r.source.describe())
    }

    /// Reads the config source again and, if the new config is valid,
    /// switches to it. On any error the current config stays in use.
    pub async fn reload(&self) -> Result<ReloadReport, ReloadError> {
        let reloader = self.reloader.as_ref().ok_or(ReloadError::NotSupported)?;
        let _one_at_a_time = reloader.lock.lock().await;

        let config = reloader.source.load().await.map_err(|e| match e {
            LoadError::Invalid(e) => ReloadError::Invalid(format!("{e:#}")),
            unavailable => ReloadError::Unavailable(unavailable),
        })?;
        let new = Engine::new(&config, &reloader.registry)
            .map_err(|e: ConfigError| ReloadError::Invalid(e.to_string()))?;

        let old = self.current();
        let report = ReloadReport {
            source: reloader.source.describe(),
            workflows: new.names(),
            added: new
                .names()
                .into_iter()
                .filter(|n| !old.has_workflow(n))
                .collect(),
            removed: old
                .names()
                .into_iter()
                .filter(|n| !new.has_workflow(n))
                .collect(),
            changed: new
                .names()
                .into_iter()
                .filter(|n| old.has_workflow(n) && !old.same_workflow(&new, n))
                .collect(),
        };

        *self.current.write().unwrap_or_else(|e| e.into_inner()) = new;
        tracing::info!(
            source = %report.source,
            workflows = report.workflows.len(),
            added = ?report.added,
            removed = ?report.removed,
            changed = ?report.changed,
            "workflow config reloaded"
        );
        Ok(report)
    }
}
