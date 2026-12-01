//! Where workflow definitions come from.
//!
//! | File               | What                                                   |
//! |--------------------|--------------------------------------------------------|
//! | `engine_config.rs` | The config format: [`EngineConfig`], [`WorkflowConfig`], [`UnitConfig`] |
//! | `source.rs`        | [`ConfigSource`]: a YAML file or MongoDB, picked by env |
//! | `mongo.rs`         | [`MongoConfigStore`]: reads and imports configs in MongoDB |

mod engine_config;
mod mongo;
mod source;

pub use engine_config::{EngineConfig, Position, UnitConfig, WorkflowConfig, DEFAULT_TIMEOUT_MS};
pub use mongo::{
    ImportMode, ImportReport, MongoConfigStore, SaveError, DEFAULT_MONGODB_DATABASE,
    SETTINGS_COLLECTION, SETTINGS_ID, WORKFLOWS_COLLECTION,
};
pub use source::{ConfigSource, LoadError, DEFAULT_CONFIG_PATH};
