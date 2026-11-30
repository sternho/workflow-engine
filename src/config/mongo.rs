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
//! YAML file, so typos are caught.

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

const DEFAULT_SERVER_SELECTION_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

/// Reads and writes workflow configs in one MongoDB database.
#[derive(Clone)]
pub struct MongoConfigStore {
    db: Database,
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
        for doc in docs {
            let (name, config) = read_workflow(doc)?;
            workflows.insert(name, config);
        }
        Ok(EngineConfig {
            default_timeout_ms,
            workflows,
        })
    }

    /// Writes `config` to the database. Check it with [`crate::Engine::new`]
    /// first: this stores whatever it is given.
    pub async fn import(
        &self,
        config: &EngineConfig,
        mode: ImportMode,
    ) -> anyhow::Result<ImportReport> {
        let existing = self.load().await.map_err(|e| anyhow::anyhow!(e))?;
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

fn read_workflow(mut doc: Document) -> Result<(String, WorkflowConfig), LoadError> {
    let name = match doc.remove("_id") {
        Some(bson::Bson::String(name)) => name,
        other => {
            return Err(LoadError::Invalid(anyhow::anyhow!(
                "MongoDB workflow document has a non-string _id ({other:?}); _id must be the workflow name"
            )))
        }
    };
    let config = bson::from_document(doc).map_err(|e| {
        LoadError::Invalid(anyhow::anyhow!(
            "workflow `{name}` in MongoDB is invalid: {e}"
        ))
    })?;
    Ok((name, config))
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
