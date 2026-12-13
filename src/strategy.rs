use std::pin::Pin;

use async_trait::async_trait;
use futures::stream::Stream;
use serde::de::DeserializeOwned;

use crate::{error::Result, types::*};

/// Strategy trait for different InfluxDB versions
#[async_trait]
pub trait QueryStrategy: Send + Sync {
    /// Get the InfluxDB version this strategy supports
    fn version(&self) -> InfluxVersion;

    /// Execute a raw query string
    async fn execute_raw(
        &self,
        query: &str,
        pagination: Option<PaginationConfig>,
    ) -> Result<Pin<Box<dyn Stream<Item = Result<Vec<u8>>> + Send>>>;

    /// Execute a typed query
    async fn execute_typed<T>(
        &self,
        query: &str,
        pagination: Option<PaginationConfig>,
    ) -> Result<Pin<Box<dyn Stream<Item = Result<T>> + Send>>>
    where
        T: DeserializeOwned + Send + 'static;

    /// Get metadata about a measurement
    async fn get_measurement_schema(&self, measurement: &str) -> Result<Measurement>;

    /// List all measurements in a bucket/database
    async fn list_measurements(&self) -> Result<Vec<String>>;

    /// Health check
    async fn health_check(&self) -> Result<()>;
}
