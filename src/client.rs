use std::pin::Pin;

use futures::stream::Stream;
use serde::de::DeserializeOwned;

use crate::{
    MeasurementDataSource,
    client_config::ClientConfig,
    error::{InfluxDriverError, Result},
    strategy::QueryStrategy,
    types::*,
};
#[cfg(feature = "v2")]
use crate::{flux::FluxQueryBuilder, v2::InfluxV2Strategy};
#[cfg(feature = "v3")]
use crate::{sql::SqlQueryBuilder, v3::InfluxV3Strategy};

/// Main InfluxDB client that supports multiple versions
#[derive(Clone)]
pub struct InfluxClient {
    strategy: InfluxClientStrategy,
}

#[derive(Clone)]
enum InfluxClientStrategy {
    #[cfg(feature = "v2")]
    V2(InfluxV2Strategy),
    #[cfg(feature = "v3")]
    V3(InfluxV3Strategy),
}

/// `$body` with `$strategy` the strategy of the client `$client`, of whichever version.
macro_rules! with_strategy {
    ($client:expr, $strategy:ident => $body:expr) => {
        match &$client.strategy {
            #[cfg(feature = "v2")]
            InfluxClientStrategy::V2($strategy) => $body,
            #[cfg(feature = "v3")]
            InfluxClientStrategy::V3($strategy) => $body,
        }
    };
}

impl InfluxClient {
    /// Create a new InfluxDB v2 client (Flux)
    #[cfg(feature = "v2")]
    pub fn v2(config: ClientConfig, bucket: impl Into<String>) -> Result<Self> {
        let strategy = InfluxV2Strategy::new(config, bucket)?;
        Ok(Self {
            strategy: InfluxClientStrategy::V2(strategy),
        })
    }

    /// Create a new InfluxDB v3 client (SQL)
    #[cfg(feature = "v3")]
    pub fn v3(config: ClientConfig, database: impl Into<String>) -> Result<Self> {
        let strategy = InfluxV3Strategy::new(config, database)?;
        Ok(Self {
            strategy: InfluxClientStrategy::V3(strategy),
        })
    }

    /// Get the version of this client
    pub fn version(&self) -> InfluxVersion {
        with_strategy!(self, strategy => strategy.version())
    }

    /// The bucket of a v2 client
    #[cfg(feature = "v2")]
    pub(crate) fn bucket(&self) -> Option<&str> {
        match &self.strategy {
            InfluxClientStrategy::V2(strategy) => Some(strategy.bucket()),
            #[cfg(feature = "v3")]
            InfluxClientStrategy::V3(_) => None,
        }
    }

    /// Create a Flux query builder (v2 only)
    #[cfg(feature = "v2")]
    pub fn flux_query(&self, bucket: impl Into<String>) -> Result<FluxQueryBuilder> {
        if self.version() != InfluxVersion::V2 {
            return Err(InfluxDriverError::VersionMismatch(
                "Flux queries are only supported in v2".to_string(),
            ));
        }
        Ok(FluxQueryBuilder::new(bucket))
    }

    /// Create a SQL query builder (v3 only)
    #[cfg(feature = "v3")]
    pub fn sql_query(&self) -> Result<SqlQueryBuilder> {
        if self.version() != InfluxVersion::V3 {
            return Err(InfluxDriverError::VersionMismatch(
                "SQL queries are only supported in v3".to_string(),
            ));
        }
        Ok(SqlQueryBuilder::new())
    }

    /// Execute a raw query string
    pub async fn query_raw(
        &self,
        query: &str,
    ) -> Result<Pin<Box<dyn Stream<Item = Result<Vec<u8>>> + Send>>> {
        with_strategy!(self, strategy => strategy.execute_raw(query, None).await)
    }

    /// Execute a raw query string with pagination
    pub async fn query_raw_paginated(
        &self,
        query: &str,
        pagination: PaginationConfig,
    ) -> Result<Pin<Box<dyn Stream<Item = Result<Vec<u8>>> + Send>>> {
        with_strategy!(self, strategy => strategy.execute_raw(query, Some(pagination)).await)
    }

    /// Execute a typed query
    pub async fn query<T>(
        &self,
        query: &str,
    ) -> Result<Pin<Box<dyn Stream<Item = Result<T>> + Send>>>
    where
        T: DeserializeOwned + Send + 'static,
    {
        with_strategy!(self, strategy => strategy.execute_typed(query, None).await)
    }

    /// Execute a typed query with pagination
    pub async fn query_paginated<T>(
        &self,
        query: &str,
        pagination: PaginationConfig,
    ) -> Result<Pin<Box<dyn Stream<Item = Result<T>> + Send>>>
    where
        T: DeserializeOwned + Send + 'static,
    {
        with_strategy!(self, strategy => strategy.execute_typed(query, Some(pagination)).await)
    }

    /// Collect all results from a query into a Vec (involves materialization of the entire result into memory! use with caution)
    pub async fn query_collect<T>(&self, query: &str) -> Result<Vec<T>>
    where
        T: DeserializeOwned + Send + 'static,
    {
        use futures::StreamExt;

        let mut stream = self.query(query).await?;
        let mut results = Vec::new();

        while let Some(item) = stream.next().await {
            results.push(item?);
        }

        Ok(results)
    }

    /// Get measurement schema
    pub async fn get_measurement_schema(&self, measurement: &str) -> Result<Measurement> {
        with_strategy!(self, strategy => strategy.get_measurement_schema(measurement).await)
    }

    /// List all measurements
    pub async fn list_measurements(&self) -> Result<Vec<String>> {
        with_strategy!(self, strategy => strategy.list_measurements().await)
    }

    /// Health check
    pub async fn health_check(&self) -> Result<()> {
        with_strategy!(self, strategy => strategy.health_check().await)
    }

    /// Writes the rows of `query` to `writer` as CSV (see [`write_csv`](crate::write_csv)) and returns how many
    /// there are. The whole result is in memory first, as with `query_collect`.
    #[cfg(feature = "csv-export")]
    pub async fn query_csv<W: std::io::Write>(&self, query: &str, writer: W) -> Result<usize> {
        let rows: Vec<serde_json::Map<String, serde_json::Value>> =
            self.query_collect(query).await?;
        crate::export::write_csv(&rows, writer)?;
        Ok(rows.len())
    }

    /// Get a typed data source for a specific measurement
    pub fn measurement<T>(&self, name: impl Into<String>) -> MeasurementDataSource<T> {
        MeasurementDataSource {
            client: self.clone(),
            measurement: name.into(),
            _phantom: std::marker::PhantomData,
        }
    }
}
