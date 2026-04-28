use thiserror::Error;

#[derive(Error, Debug)]
pub enum SoulCoreError {
    #[error("Database error: {0}")]
    Database(#[from] surrealdb::Error),

    #[error("Connection error: {0}")]
    Connection(String),

    #[error("Query error: {0}")]
    Query(String),

    #[error("Serialization error: {0}")]
    Serialization(String),

    #[error("Configuration error: {0}")]
    Configuration(String),

    #[error("Not found: {0}")]
    NotFound(String),

    #[error("Internal error: {0}")]
    Internal(String),
}

impl From<serde_json::Error> for SoulCoreError {
    fn from(e: serde_json::Error) -> Self {
        SoulCoreError::Serialization(e.to_string())
    }
}

pub type Result<T> = std::result::Result<T, SoulCoreError>;
