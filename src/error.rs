use thiserror::Error;

/// Errors that can occur when working with InfluxDB
#[derive(Error, Debug)]
pub enum InfluxDriverError {
    /// HTTP request failed
    #[error("HTTP request failed: {0}")]
    Http(#[from] reqwest::Error),

    /// JSON serialization/deserialization error
    #[error("JSON error: {0}")]
    Json(#[from] serde_json::Error),

    /// Query execution error
    #[error("Query execution error: {0}")]
    QueryExecution(String),

    /// Invalid URL
    #[error("Invalid URL: {0}")]
    InvalidUrl(#[from] url::ParseError),

    /// IO error
    #[error("IO error: {0}")]
    Io(#[from] std::io::Error),

    /// Invalid Flux query
    #[error("Invalid Flux query: {0}")]
    InvalidFluxQuery(String),

    /// Invalid SQL query
    #[error("Invalid SQL query: {0}")]
    InvalidSqlQuery(String),

    /// Pagination error
    #[error("Pagination error: {0}")]
    Pagination(String),

    /// Authentication error
    #[error("Authentication failed: {0}")]
    Authentication(String),

    /// Version mismatch
    #[error("Version mismatch: {0}")]
    VersionMismatch(String),

    /// Custom error
    #[error("{0}")]
    Custom(String),
}

/// Result type alias for this library
pub type Result<T> = std::result::Result<T, InfluxDriverError>;
