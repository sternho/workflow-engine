//! Picks where the workflow config is read from.

use std::path::PathBuf;

use anyhow::Context as _;
use thiserror::Error;

use super::{EngineConfig, MongoConfigStore, DEFAULT_MONGODB_DATABASE};

/// Used when `WORKFLOW_CONFIG` is not set.
pub const DEFAULT_CONFIG_PATH: &str = "config/workflows.yaml";

/// Why a config could not be loaded.
#[derive(Debug, Error)]
pub enum LoadError {
    /// The source could not be reached or read: a missing file, MongoDB down.
    #[error("{0:#}")]
    Unavailable(anyhow::Error),
    /// The source was read, but what it holds is not a valid config.
    #[error("{0:#}")]
    Invalid(anyhow::Error),
}

/// Where workflow definitions are read from.
#[derive(Clone)]
pub enum ConfigSource {
    /// A YAML file in the format of `config/workflows.yaml`.
    File(PathBuf),
    /// One MongoDB document per workflow, see [`MongoConfigStore`].
    MongoDb(MongoConfigStore),
}

impl ConfigSource {
    /// Builds the source from the environment:
    ///
    /// | Variable                 | Default                 |                                    |
    /// |--------------------------|-------------------------|------------------------------------|
    /// | `WORKFLOW_CONFIG_SOURCE` | `file`                  | `file` or `mongodb`                |
    /// | `WORKFLOW_CONFIG`        | `config/workflows.yaml` | YAML file, for `file`              |
    /// | `MONGODB_URI`            | (required for mongodb)  | Connection string                  |
    /// | `MONGODB_DATABASE`       | `workflow_engine`       | Database holding the collections   |
    pub async fn from_env() -> anyhow::Result<Self> {
        let kind = std::env::var("WORKFLOW_CONFIG_SOURCE").unwrap_or_else(|_| "file".into());
        match kind.trim().to_ascii_lowercase().as_str() {
            "file" | "" => {
                let path =
                    std::env::var("WORKFLOW_CONFIG").unwrap_or_else(|_| DEFAULT_CONFIG_PATH.into());
                Ok(Self::File(path.into()))
            }
            "mongodb" | "mongo" => {
                let uri = std::env::var("MONGODB_URI")
                    .context("MONGODB_URI must be set when WORKFLOW_CONFIG_SOURCE=mongodb")?;
                let database = std::env::var("MONGODB_DATABASE")
                    .unwrap_or_else(|_| DEFAULT_MONGODB_DATABASE.into());
                Ok(Self::MongoDb(
                    MongoConfigStore::connect(&uri, &database).await?,
                ))
            }
            other => {
                anyhow::bail!("WORKFLOW_CONFIG_SOURCE must be `file` or `mongodb`, not `{other}`")
            }
        }
    }

    pub async fn load(&self) -> Result<EngineConfig, LoadError> {
        match self {
            Self::File(path) => {
                let text = tokio::fs::read_to_string(path).await.map_err(|e| {
                    LoadError::Unavailable(anyhow::anyhow!("cannot read {}: {e}", path.display()))
                })?;
                EngineConfig::from_yaml_str(&text).map_err(|e| {
                    LoadError::Invalid(e.context(format!("invalid config file {}", path.display())))
                })
            }
            Self::MongoDb(store) => store.load().await,
        }
    }

    /// For logs and API responses. Never includes credentials.
    pub fn describe(&self) -> String {
        match self {
            Self::File(path) => format!("file {}", path.display()),
            Self::MongoDb(store) => format!("mongodb {}", store.describe()),
        }
    }
}
