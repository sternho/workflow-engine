//! An [`Engine`] that can be swapped for a freshly loaded one while serving.

use std::sync::{Arc, RwLock};

use serde::Serialize;
use thiserror::Error;
use utoipa::ToSchema;

use super::{ConfigError, Engine, Registry};
use crate::{
    config::{ConfigSource, EngineConfig, LoadError, SaveError, WorkflowConfig},
    kafka::TriggerManager,
    response::WorkflowDefinition,
};

/// The engine the server uses, plus how to reload it.
///
/// Requests take a cheap clone of the current [`Engine`], so a reload never
/// disturbs runs already in progress: they finish on the config they started
/// with.
#[derive(Clone)]
pub struct LiveEngine {
    current: Arc<RwLock<Engine>>,
    reloader: Option<Arc<Reloader>>,
    /// Kafka consumers, kept in line with the config on every reload.
    triggers: Arc<std::sync::OnceLock<Arc<TriggerManager>>>,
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

/// Why an edit of a workflow was refused. Nothing was changed.
#[derive(Debug, Error)]
pub enum EditError {
    #[error("workflows cannot be edited here: the config comes from {0}. Start the server with WORKFLOW_CONFIG_SOURCE=mongodb to edit them")]
    ReadOnly(String),
    #[error("unknown workflow `{0}`")]
    NotFound(String),
    /// The workflow (or its name) is not valid.
    #[error("{0}")]
    Invalid(String),
    /// It changed since it was read, or already exists.
    #[error("{0}")]
    Conflict(String),
    #[error("{0}")]
    Unavailable(String),
}

/// A workflow's config as stored, for editing.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct StoredWorkflow {
    pub name: String,
    /// Pass back when saving. Absent when the config source is read-only.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub version: Option<i64>,
    pub config: WorkflowConfig,
}

/// Result of saving a workflow.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct SaveReport {
    pub name: String,
    /// The new version, for the next save.
    pub version: i64,
    pub created: bool,
    /// The workflow as the engine sees it now.
    pub definition: WorkflowDefinition,
    /// Set if the workflow was saved but this server could not reload
    /// afterwards (for example another workflow in the store is invalid).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reload_error: Option<String>,
}

impl From<SaveError> for EditError {
    fn from(e: SaveError) -> Self {
        match e {
            SaveError::Conflict(m) => EditError::Conflict(m),
            SaveError::Invalid(m) => EditError::Invalid(m),
            SaveError::Unavailable(e) => {
                EditError::Unavailable(format!("cannot write to MongoDB: {e}"))
            }
        }
    }
}

impl From<LoadError> for EditError {
    fn from(e: LoadError) -> Self {
        match e {
            LoadError::Invalid(e) => EditError::Invalid(format!("{e:#}")),
            LoadError::Unavailable(e) => EditError::Unavailable(format!("{e:#}")),
        }
    }
}

/// Workflow names appear in URLs and MongoDB ids: keep them plain.
pub fn validate_workflow_name(name: &str) -> Result<(), EditError> {
    let ok = !name.is_empty()
        && name.len() <= 100
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.'));
    if ok {
        Ok(())
    } else {
        Err(EditError::Invalid(format!(
            "invalid workflow name `{name}`: use 1-100 letters, digits, `_`, `-` or `.`"
        )))
    }
}

impl From<Engine> for LiveEngine {
    fn from(engine: Engine) -> Self {
        Self {
            current: Arc::new(RwLock::new(engine)),
            reloader: None,
            triggers: Default::default(),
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
            triggers: Default::default(),
        })
    }

    /// Starts a Kafka consumer for each workflow that begins with a
    /// `kafka_trigger`; from now on reloads and saves start and stop them.
    /// Call once.
    pub async fn start_triggers(&self, manager: Arc<TriggerManager>) {
        let manager = self.triggers.get_or_init(|| manager).clone();
        match &self.reloader {
            Some(r) => {
                let _one_at_a_time = r.lock.lock().await;
                manager.sync(self).await;
            }
            None => manager.sync(self).await,
        }
    }

    /// Stops the Kafka consumers, letting runs in progress finish.
    pub async fn stop_triggers(&self) {
        if let Some(m) = self.triggers.get() {
            m.shutdown().await;
        }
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
        self.reload_locked(reloader).await
    }

    async fn reload_locked(&self, reloader: &Reloader) -> Result<ReloadReport, ReloadError> {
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
        if let Some(m) = self.triggers.get() {
            m.sync(self).await;
        }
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

    /// Whether workflows can be saved and deleted (the source is MongoDB).
    pub fn editable(&self) -> bool {
        matches!(
            self.reloader.as_deref().map(|r| &r.source),
            Some(ConfigSource::MongoDb(_))
        )
    }

    fn store(&self) -> Result<(&Reloader, &crate::config::MongoConfigStore), EditError> {
        match self.reloader.as_deref() {
            Some(
                r @ Reloader {
                    source: ConfigSource::MongoDb(store),
                    ..
                },
            ) => Ok((r, store)),
            Some(r) => Err(EditError::ReadOnly(r.source.describe())),
            None => Err(EditError::ReadOnly("a fixed in-memory config".into())),
        }
    }

    /// A workflow's stored config, with the version to pass when saving.
    pub async fn workflow_config(&self, name: &str) -> Result<StoredWorkflow, EditError> {
        if let Ok((_, store)) = self.store() {
            let (config, version) = store
                .load_workflow(name)
                .await?
                .ok_or_else(|| EditError::NotFound(name.into()))?;
            return Ok(StoredWorkflow {
                name: name.into(),
                version: Some(version),
                config,
            });
        }
        let engine = self.current();
        let config = engine
            .workflow_config(name)
            .cloned()
            .ok_or_else(|| EditError::NotFound(name.into()))?;
        Ok(StoredWorkflow {
            name: name.into(),
            version: None,
            config,
        })
    }

    /// Checks a workflow on its own, without saving it.
    pub fn check(
        &self,
        name: &str,
        config: &WorkflowConfig,
    ) -> Result<WorkflowDefinition, EditError> {
        validate_workflow_name(name)?;
        let reloader = self
            .reloader
            .as_deref()
            .ok_or_else(|| EditError::ReadOnly("a fixed in-memory config".into()))?;
        let current = self.current();
        let single = EngineConfig {
            default_timeout_ms: current.default_timeout_ms(),
            workflows: [(name.to_string(), config.clone())].into_iter().collect(),
        };
        let engine = Engine::new(&single, &reloader.registry)
            .map_err(|e: ConfigError| EditError::Invalid(e.to_string()))?;
        Ok(engine.workflow(name).expect("just built"))
    }

    /// Checks, stores and loads one workflow. `expected_version` is `None` to
    /// create a new workflow, or the version it was read at to change one.
    pub async fn save(
        &self,
        name: &str,
        mut config: WorkflowConfig,
        expected_version: Option<i64>,
    ) -> Result<SaveReport, EditError> {
        let (reloader, store) = self.store()?;
        // Positions of units that no longer exist are dropped.
        if let Some(layout) = config.layout.as_mut() {
            layout.retain(|id, _| config.units.contains_key(id));
        }
        self.check(name, &config)?;

        let _one_at_a_time = reloader.lock.lock().await;
        let version = store.save_workflow(name, &config, expected_version).await?;
        let reload_error = self
            .reload_locked(reloader)
            .await
            .err()
            .map(|e| e.to_string());
        let definition = match self.current().workflow(name) {
            Some(d) => d,
            // The reload failed: describe what was saved.
            None => self.check(name, &config)?,
        };
        Ok(SaveReport {
            name: name.into(),
            version,
            created: expected_version.is_none(),
            definition,
            reload_error,
        })
    }

    /// Deletes a workflow if it is still at `expected_version`.
    pub async fn delete(&self, name: &str, expected_version: i64) -> Result<(), EditError> {
        let (reloader, store) = self.store()?;
        let _one_at_a_time = reloader.lock.lock().await;
        store.delete_workflow(name, expected_version).await?;
        if let Err(e) = self.reload_locked(reloader).await {
            tracing::warn!(workflow = name, error = %e, "deleted, but reload failed");
        }
        Ok(())
    }
}
