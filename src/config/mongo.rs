//! Workflow configs stored in MongoDB.
//!
//! Collection `workflows`: one document per workflow. `_id` is the workflow
//! name; the other fields are those of a workflow in the YAML file:
//!
//! ```json
//! {
//!   "_id": "order_approval",
//!   "start": "validate",
//!   "timeout_ms": 5000,
//!   "units": {
//!     "validate": { "type": "validate", "params": { "required": ["amount"] },
//!                   "routes": { "ok": "approve", "invalid": "reject" } },
//!     "approve":  { "type": "set_values", "params": { "values": { "status": "approved" } } }
//!   }
//! }
//! ```
//!
//! Collection `settings`, document `_id: "engine"` (optional): engine-wide
//! settings, currently `default_timeout_ms`.
//!
//! Workflows are loaded in `_id` order. Unknown fields are rejected, as in the
//! YAML file, so typos are caught. The store also keeps `_version` (bumped on
//! every write, for optimistic locking) and `_updated_at`.

use futures_util::TryStreamExt as _;
use indexmap::IndexMap;
use mongodb::{
    bson::{self, doc, Document},
    options::ClientOptions,
    Client, Collection, Database,
};
use serde::Serialize;

use super::{EngineConfig, LoadError, WorkflowConfig, DEFAULT_TIMEOUT_MS};

pub const DEFAULT_MONGODB_DATABASE: &str = "workflow_engine";
pub const WORKFLOWS_COLLECTION: &str = "workflows";
pub const SETTINGS_COLLECTION: &str = "settings";
pub const SETTINGS_ID: &str = "engine";

/// Bookkeeping fields the store keeps next to a workflow's own fields.
const VERSION_FIELD: &str = "_version";
const UPDATED_AT_FIELD: &str = "_updated_at";

const DEFAULT_SERVER_SELECTION_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

/// Reads and writes workflow configs in one MongoDB database.
#[derive(Clone)]
pub struct MongoConfigStore {
    db: Database,
}

/// Why a write was refused.
#[derive(Debug, thiserror::Error)]
pub enum SaveError {
    /// Someone else changed or deleted the workflow since it was read, or it
    /// already exists when creating one.
    #[error("{0}")]
    Conflict(String),
    #[error("cannot write to MongoDB: {0}")]
    Unavailable(#[from] mongodb::error::Error),
    #[error("{0}")]
    Invalid(String),
}

/// How [`MongoConfigStore::import`] treats workflows already in the database.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ImportMode {
    /// Add or replace the imported workflows; leave the others alone.
    Merge,
    /// Make the database hold exactly the imported workflows.
    Replace,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct ImportReport {
    pub added: Vec<String>,
    pub updated: Vec<String>,
    pub unchanged: Vec<String>,
    /// Only with [`ImportMode::Replace`].
    pub removed: Vec<String>,
}

impl MongoConfigStore {
    /// Connects and checks the server answers, so a wrong URI fails at
    /// startup. Waits up to the URI's `serverSelectionTimeoutMS`, or 5 s if
    /// the URI does not set it (the driver's own default is 30 s, which would
    /// also hold up `POST /admin/reload` that long when MongoDB is down).
    pub async fn connect(uri: &str, database: &str) -> anyhow::Result<Self> {
        // The URI may hold a password: never put it in an error message.
        let mut options = ClientOptions::parse(uri)
            .await
            .map_err(|e| anyhow::anyhow!("invalid MONGODB_URI: {}", e.kind))?;
        options
            .server_selection_timeout
            .get_or_insert(DEFAULT_SERVER_SELECTION_TIMEOUT);
        let client = Client::with_options(options)
            .map_err(|e| anyhow::anyhow!("invalid MONGODB_URI: {}", e.kind))?;
        let store = Self::new(client.database(database));
        store
            .db
            .run_command(doc! { "ping": 1 })
            .await
            .map_err(|e| anyhow::anyhow!("cannot reach MongoDB (database `{database}`): {e}"))?;
        Ok(store)
    }

    pub fn new(db: Database) -> Self {
        Self { db }
    }

    pub fn describe(&self) -> String {
        format!("{}.{WORKFLOWS_COLLECTION}", self.db.name())
    }

    fn workflows(&self) -> Collection<Document> {
        self.db.collection(WORKFLOWS_COLLECTION)
    }

    fn settings(&self) -> Collection<Document> {
        self.db.collection(SETTINGS_COLLECTION)
    }

    pub async fn load(&self) -> Result<EngineConfig, LoadError> {
        Ok(self.load_with_versions().await?.0)
    }

    /// One workflow and its version, or `None` if there is no such workflow.
    pub async fn load_workflow(
        &self,
        name: &str,
    ) -> Result<Option<(WorkflowConfig, i64)>, LoadError> {
        let doc = self
            .workflows()
            .find_one(doc! { "_id": name })
            .await
            .map_err(|e| LoadError::Unavailable(anyhow::anyhow!("cannot read MongoDB: {e}")))?;
        doc.map(|d| read_workflow(d).map(|(_, cfg, version)| (cfg, version)))
            .transpose()
    }

    /// Creates (`expected_version: None`) or replaces (`Some(version as read)`)
    /// one workflow and returns its new version. Fails with
    /// [`SaveError::Conflict`] if the stored version differs, so two editors
    /// cannot silently overwrite each other.
    pub async fn save_workflow(
        &self,
        name: &str,
        config: &WorkflowConfig,
        expected_version: Option<i64>,
    ) -> Result<i64, SaveError> {
        let mut doc = doc! { "_id": name };
        doc.extend(bson::to_document(config).map_err(|e| SaveError::Invalid(e.to_string()))?);
        let version = expected_version.unwrap_or(0) + 1;
        doc.insert(VERSION_FIELD, version);
        doc.insert(UPDATED_AT_FIELD, bson::DateTime::now());

        match expected_version {
            None => match self.workflows().insert_one(doc).await {
                Ok(_) => Ok(version),
                Err(e) if is_duplicate_key(&e) => Err(SaveError::Conflict(format!(
                    "workflow `{name}` already exists"
                ))),
                Err(e) => Err(e.into()),
            },
            Some(expected) => {
                let result = self
                    .workflows()
                    .replace_one(version_filter(name, expected), doc)
                    .await?;
                if result.matched_count == 1 {
                    Ok(version)
                } else {
                    Err(SaveError::Conflict(format!(
                        "workflow `{name}` was changed or deleted by someone else since \
                         version {expected}; reload it and apply your changes again"
                    )))
                }
            }
        }
    }

    /// Deletes one workflow if it is still at `expected_version`.
    pub async fn delete_workflow(
        &self,
        name: &str,
        expected_version: i64,
    ) -> Result<(), SaveError> {
        let result = self
            .workflows()
            .delete_one(version_filter(name, expected_version))
            .await?;
        if result.deleted_count == 1 {
            Ok(())
        } else {
            Err(SaveError::Conflict(format!(
                "workflow `{name}` was changed or deleted by someone else since version \
                 {expected_version}"
            )))
        }
    }

    async fn load_with_versions(
        &self,
    ) -> Result<(EngineConfig, std::collections::HashMap<String, i64>), LoadError> {
        let unavailable = |e: mongodb::error::Error| {
            LoadError::Unavailable(anyhow::anyhow!("cannot read workflows from MongoDB: {e}"))
        };

        let default_timeout_ms = match self
            .settings()
            .find_one(doc! { "_id": SETTINGS_ID })
            .await
            .map_err(unavailable)?
        {
            Some(settings) => read_settings(settings)?,
            None => DEFAULT_TIMEOUT_MS,
        };

        let docs: Vec<Document> = self
            .workflows()
            .find(doc! {})
            .sort(doc! { "_id": 1 })
            .await
            .map_err(unavailable)?
            .try_collect()
            .await
            .map_err(unavailable)?;

        let mut workflows = IndexMap::new();
        let mut versions = std::collections::HashMap::new();
        for doc in docs {
            let (name, config, version) = read_workflow(doc)?;
            versions.insert(name.clone(), version);
            workflows.insert(name, config);
        }
        Ok((
            EngineConfig {
                default_timeout_ms,
                workflows,
            },
            versions,
        ))
    }

    /// Writes `config` to the database. Check it with [`crate::Engine::new`]
    /// first: this stores whatever it is given.
    pub async fn import(
        &self,
        config: &EngineConfig,
        mode: ImportMode,
    ) -> anyhow::Result<ImportReport> {
        let (existing, versions) = self
            .load_with_versions()
            .await
            .map_err(|e| anyhow::anyhow!(e))?;
        let mut report = ImportReport::default();

        for (name, workflow) in &config.workflows {
            match existing.workflows.get(name) {
                Some(old) if old == workflow => {
                    report.unchanged.push(name.clone());
                    continue;
                }
                Some(_) => report.updated.push(name.clone()),
                None => report.added.push(name.clone()),
            }
            let mut doc = doc! { "_id": name };
            doc.extend(bson::to_document(workflow)?);
            doc.insert(VERSION_FIELD, versions.get(name).copied().unwrap_or(0) + 1);
            doc.insert(UPDATED_AT_FIELD, bson::DateTime::now());
            self.workflows()
                .replace_one(doc! { "_id": name }, doc)
                .upsert(true)
                .await?;
        }

        if mode == ImportMode::Replace {
            let keep: Vec<&String> = config.workflows.keys().collect();
            report.removed = existing
                .workflows
                .keys()
                .filter(|name| !config.workflows.contains_key(*name))
                .cloned()
                .collect();
            self.workflows()
                .delete_many(doc! { "_id": { "$nin": keep } })
                .await?;
        }

        self.settings()
            .replace_one(
                doc! { "_id": SETTINGS_ID },
                doc! { "_id": SETTINGS_ID, "default_timeout_ms": i64::try_from(config.default_timeout_ms)? },
            )
            .upsert(true)
            .await?;
        Ok(report)
    }
}

/// Matches the workflow only at this version. Documents written before
/// versions existed (or by hand without one) count as version 0.
fn version_filter(name: &str, version: i64) -> Document {
    if version == 0 {
        doc! { "_id": name, VERSION_FIELD: { "$in": [0_i64, bson::Bson::Null] } }
    } else {
        doc! { "_id": name, VERSION_FIELD: version }
    }
}

fn is_duplicate_key(e: &mongodb::error::Error) -> bool {
    matches!(
        e.kind.as_ref(),
        mongodb::error::ErrorKind::Write(mongodb::error::WriteFailure::WriteError(w)) if w.code == 11000
    )
}

fn read_workflow(mut doc: Document) -> Result<(String, WorkflowConfig, i64), LoadError> {
    let name = match doc.remove("_id") {
        Some(bson::Bson::String(name)) => name,
        other => {
            return Err(LoadError::Invalid(anyhow::anyhow!(
                "MongoDB workflow document has a non-string _id ({other:?}); _id must be the workflow name"
            )))
        }
    };
    let version = match doc.remove(VERSION_FIELD) {
        None | Some(bson::Bson::Null) => 0,
        Some(v) => v
            .as_i64()
            .or_else(|| v.as_i32().map(i64::from))
            .ok_or_else(|| {
                LoadError::Invalid(anyhow::anyhow!(
                    "workflow `{name}` in MongoDB has a non-integer {VERSION_FIELD}"
                ))
            })?,
    };
    doc.remove(UPDATED_AT_FIELD);
    let config = bson::from_document(doc).map_err(|e| {
        LoadError::Invalid(anyhow::anyhow!(
            "workflow `{name}` in MongoDB is invalid: {e}"
        ))
    })?;
    Ok((name, config, version))
}

fn read_settings(mut doc: Document) -> Result<u64, LoadError> {
    doc.remove("_id");
    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Settings {
        default_timeout_ms: Option<u64>,
    }
    let settings: Settings = bson::from_document(doc).map_err(|e| {
        LoadError::Invalid(anyhow::anyhow!(
            "{SETTINGS_COLLECTION} document `{SETTINGS_ID}` in MongoDB is invalid: {e}"
        ))
    })?;
    Ok(settings.default_timeout_ms.unwrap_or(DEFAULT_TIMEOUT_MS))
}
