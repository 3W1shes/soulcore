use crate::error::{Result, SoulCoreError};
use std::sync::Arc;
use surrealdb::{
    engine::remote::ws::{Client as WsClient, Ws, Wss},
    opt::auth::Root,
    IndexedResults, Surreal,
};
use tracing::{debug, info};

pub use surrealdb::IndexedResults as SurrealIndexedResults;
pub use surrealdb::types::Value as SurrealValue;

/// A record identifier (table + id)
pub struct RecordId {
    pub table: String,
    pub id: String,
}

impl RecordId {
    pub fn new(table: impl Into<String>, id: impl Into<String>) -> Self {
        Self { table: table.into(), id: id.into() }
    }
}

/// Configuration for the storage engine
#[derive(Debug, Clone, Default)]
pub struct StorageConfig {
    pub connection_mode: ConnectionMode,
    pub url: String,
    pub username: String,
    pub password: String,
    pub namespace: String,
    pub database: String,
    pub pool_size: usize,
    pub connection_timeout: u64,
    pub query_timeout: u64,
    pub max_retries: u32,
    pub retry_delay_ms: u64,
}

/// How to connect to the database
#[derive(Debug, Clone, Default)]
pub enum ConnectionMode {
    Http,
    #[default]
    Ws,
    Memory,
}

/// A simple query builder stub — consumers can use raw SQL instead
pub struct QueryBuilder {
    sql: String,
}

impl QueryBuilder {
    pub fn new(sql: &str) -> Self {
        Self { sql: sql.to_string() }
    }

    pub fn build(self) -> String {
        self.sql
    }
}

/// The core storage engine wrapping SurrealDB (WebSocket protocol for persistent auth)
#[derive(Clone)]
pub struct StorageEngine {
    db: Arc<Surreal<WsClient>>,
}

impl StorageEngine {
    /// Alias for connect — used by consumers that call StorageEngine::new
    pub async fn new(config: StorageConfig) -> Result<Self> {
        Self::connect(&config).await
    }

    pub async fn connect(config: &StorageConfig) -> Result<Self> {
        // Derive WebSocket URL from any scheme (http/https/ws/wss/surreal)
        let raw = config.url.trim();
        let (is_secure, host) = if let Some(h) = raw.strip_prefix("wss://") {
            (true, h)
        } else if let Some(h) = raw.strip_prefix("https://") {
            (true, h)
        } else if let Some(h) = raw.strip_prefix("ws://") {
            (false, h)
        } else if let Some(h) = raw.strip_prefix("http://") {
            (false, h)
        } else if let Some(h) = raw.strip_prefix("surreal://") {
            (false, h)
        } else {
            (false, raw)
        };

        info!(
            "Connecting to SurrealDB via WebSocket at {}{}",
            if is_secure { "wss://" } else { "ws://" },
            host
        );

        let db: Surreal<WsClient> = if is_secure {
            Surreal::new::<Wss>(host).await.map_err(|e| {
                SoulCoreError::Connection(format!("Failed to connect to SurrealDB: {}", e))
            })?
        } else {
            Surreal::new::<Ws>(host).await.map_err(|e| {
                SoulCoreError::Connection(format!("Failed to connect to SurrealDB: {}", e))
            })?
        };

        db.signin(Root {
            username: config.username.clone(),
            password: config.password.clone(),
        })
        .await
        .map_err(|e| SoulCoreError::Connection(format!("Auth failed: {}", e)))?;

        db.use_ns(&config.namespace)
            .use_db(&config.database)
            .await
            .map_err(|e| SoulCoreError::Connection(format!("Namespace/DB selection failed: {}", e)))?;

        info!("SurrealDB connected via WS: ns={} db={}", config.namespace, config.database);

        Ok(Self { db: Arc::new(db) })
    }

    /// Execute a raw SQL query
    pub async fn query(&self, sql: &str) -> Result<IndexedResults> {
        debug!("Executing SQL: {}", sql);
        self.db.query(sql).await.map_err(SoulCoreError::Database)
    }

    /// Execute a SQL query with JSON parameters
    pub async fn query_with_params(
        &self,
        sql: &str,
        params: serde_json::Value,
    ) -> Result<IndexedResults> {
        debug!("Executing SQL with params: {}", sql);
        self.db
            .query(sql)
            .bind(params)
            .await
            .map_err(SoulCoreError::Database)
    }

    /// Select all records from a table, returns raw JSON values
    pub async fn select(&self, table: &str) -> Result<Vec<serde_json::Value>> {
        let sql = format!("SELECT * FROM `{}`", table);
        let mut res = self.db.query(&sql).await.map_err(SoulCoreError::Database)?;
        let val: surrealdb::types::Value = res.take(0usize).map_err(SoulCoreError::Database)?;
        let json = val.into_json_value();
        match json {
            serde_json::Value::Array(arr) => Ok(arr),
            serde_json::Value::Null => Ok(vec![]),
            other => Ok(vec![other]),
        }
    }

    /// Create a record in a table
    pub async fn create(&self, table: &str, data: serde_json::Value) -> Result<Option<serde_json::Value>> {
        let sql = format!("CREATE `{}` CONTENT $data RETURN AFTER", table);
        let mut res = self.db
            .query(&sql)
            .bind(serde_json::json!({ "data": data }))
            .await
            .map_err(SoulCoreError::Database)?;
        let val: surrealdb::types::Value = res.take(0usize).map_err(SoulCoreError::Database)?;
        let json = val.into_json_value();
        match json {
            serde_json::Value::Null => Ok(None),
            serde_json::Value::Array(arr) => Ok(arr.into_iter().next()),
            v => Ok(Some(v)),
        }
    }

    /// Update a record by table:id
    pub async fn update(&self, record_id: RecordId, data: serde_json::Value) -> Result<Option<serde_json::Value>> {
        let sql = format!(
            "UPDATE type::record('{}', $id) CONTENT $data RETURN AFTER",
            record_id.table
        );
        let mut res = self.db
            .query(&sql)
            .bind(serde_json::json!({ "id": record_id.id, "data": data }))
            .await
            .map_err(SoulCoreError::Database)?;
        let val: surrealdb::types::Value = res.take(0usize).map_err(SoulCoreError::Database)?;
        let json = val.into_json_value();
        match json {
            serde_json::Value::Null => Ok(None),
            serde_json::Value::Array(arr) => Ok(arr.into_iter().next()),
            v => Ok(Some(v)),
        }
    }

    /// Delete a record by table:id, returns the deleted record
    pub async fn delete(&self, record_id: RecordId) -> Result<Option<serde_json::Value>> {
        let sql = format!(
            "DELETE type::record('{}', $id) RETURN BEFORE",
            record_id.table
        );
        let mut res = self.db
            .query(&sql)
            .bind(serde_json::json!({ "id": record_id.id }))
            .await
            .map_err(SoulCoreError::Database)?;
        let val: surrealdb::types::Value = res.take(0usize).map_err(SoulCoreError::Database)?;
        let json = val.into_json_value();
        match json {
            serde_json::Value::Null => Ok(None),
            serde_json::Value::Array(arr) => Ok(arr.into_iter().next()),
            v => Ok(Some(v)),
        }
    }

    /// Stub: returns () — pool stats not applicable
    pub fn get_pool_stats(&self) {}

    /// Create a query builder
    pub fn query_builder(&self) -> QueryBuilder {
        QueryBuilder::new("")
    }

    /// Get the raw SurrealDB WebSocket handle (for advanced use)
    pub fn inner(&self) -> Arc<Surreal<WsClient>> {
        self.db.clone()
    }
}
