pub mod engines;
pub mod error;
pub mod prelude;

/// Re-export storage config types at the top level for convenience
pub mod config {
    pub use crate::engines::storage::{ConnectionMode, StorageConfig};
}

use crate::{
    engines::storage::{StorageConfig, StorageEngine},
    error::{Result, SoulCoreError},
};
use std::sync::Arc;

/// The built SoulCore instance
pub struct SoulCore {
    storage: Arc<StorageEngine>,
}

impl SoulCore {
    pub fn storage(&self) -> &Arc<StorageEngine> {
        &self.storage
    }
}

/// Builder for constructing a SoulCore instance
pub struct SoulCoreBuilder {
    storage_config: Option<StorageConfig>,
}

impl SoulCoreBuilder {
    pub fn new() -> Self {
        Self { storage_config: None }
    }

    pub fn with_storage_config(mut self, config: StorageConfig) -> Self {
        self.storage_config = Some(config);
        self
    }

    pub async fn build(self) -> Result<SoulCore> {
        let config = self
            .storage_config
            .ok_or_else(|| SoulCoreError::Configuration("Storage config is required".into()))?;

        let storage = StorageEngine::connect(&config).await?;

        Ok(SoulCore {
            storage: Arc::new(storage),
        })
    }
}

impl Default for SoulCoreBuilder {
    fn default() -> Self {
        Self::new()
    }
}
