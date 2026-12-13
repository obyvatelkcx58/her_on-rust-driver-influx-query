use std::pin::Pin;

use futures::Stream;
use serde::de::DeserializeOwned;

#[cfg(feature = "v2")]
use crate::FluxQueryBuilder;
use crate::{InfluxClient, Measurement, Result};
#[cfg(feature = "v3")]
use crate::{QueryBuilder, SqlQueryBuilder};

/// Typed data source for a specific measurement
pub struct MeasurementDataSource<T> {
    pub(crate) client: InfluxClient,
    pub(crate) measurement: String,
    pub(crate) _phantom: std::marker::PhantomData<T>,
}

impl<T> MeasurementDataSource<T>
where
    T: DeserializeOwned + Send + 'static,
{
    /// Query this measurement using Flux (v2)
    #[cfg(feature = "v2")]
    pub fn flux_query(&self) -> Result<FluxQueryBuilder> {
        self.client
            .flux_query(self.client.bucket().unwrap_or_default())
            .map(|builder| builder.filter_measurement(&self.measurement))
    }

    /// Query this measurement using SQL (v3)
    #[cfg(feature = "v3")]
    pub fn sql_query(&self) -> Result<SqlQueryBuilder> {
        self.client
            .sql_query()
            .map(|builder| builder.measurement(&self.measurement))
    }

    /// Execute a query and return results as a stream
    pub async fn execute(
        &self,
        query: &str,
    ) -> Result<Pin<Box<dyn Stream<Item = Result<T>> + Send>>> {
        self.client.query(query).await
    }

    /// Execute a query and collect all results
    pub async fn execute_collect(&self, query: &str) -> Result<Vec<T>> {
        self.client.query_collect(query).await
    }

    /// Get schema for this measurement
    pub async fn schema(&self) -> Result<Measurement> {
        self.client.get_measurement_schema(&self.measurement).await
    }
}

impl<T> Clone for MeasurementDataSource<T> {
    fn clone(&self) -> Self {
        Self {
            client: self.client.clone(),
            measurement: self.measurement.clone(),
            _phantom: std::marker::PhantomData,
        }
    }
}
