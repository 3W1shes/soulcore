pub use crate::engines::storage::{
    ConnectionMode, QueryBuilder, StorageConfig, StorageEngine,
};
pub use crate::SoulCore;
pub use crate::SoulCoreBuilder;

/// Re-export SurrealDB's RecordId as Thing for convenience
pub use surrealdb::types::RecordId as Thing;
