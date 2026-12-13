//! # InfluxDB Querying for Rust
//!
//! Type-safe InfluxDB client library with support for v2 (Flux) and v3 (SQL).
//!
//! ## Features
//!
//! - **Type-safe** - Strong typing with Rust's type system
//! - **Async/Await** - Built on Tokio for high-performance async operations
//! - **Multi-version** - Support for both InfluxDB v2 (Flux) and v3 (SQL)
//! - **Streaming** - Efficient streaming of query results
//! - **Pagination** - Built-in pagination support for large datasets
//! - **Builder Pattern** - Fluent API for constructing queries
//! - **Type Providers** - Optional procedural macros for type-safe query building
//!
//! ## Cargo features
//!
//! - `v2` - InfluxDB v2 with Flux
//! - `v3` - InfluxDB v3 with SQL
//! - `csv-export` - rows as CSV: `write_csv` and `InfluxClient::query_csv`
//! - `macros` - `#[derive(InfluxMeasurement)]`
//! - `full` - all of them, the default
//!
//! At least one of `v2` and `v3` is needed.
//!
//! ## Quick Start
//!
//! ### InfluxDB v2 (Flux)
//!
//! ```no_run
//! use influxdb_querying::*;
//!
//! # async fn example() -> Result<()> {
//! let config = ClientConfig::new("http://localhost:8086")
//!     .with_token("my-token")
//!     .with_org("my-org");
//!
//! let client = InfluxClient::v2(config, "my-bucket")?;
//!
//! let query = client
//!     .flux_query("my-bucket")?
//!     .time_range(TimeRange::last_hour())
//!     .filter_measurement("cpu")
//!     .filter_field("usage_idle")
//!     .mean()
//!     .build();
//!
//! let results: Vec<serde_json::Value> = client.query_collect(&query).await?;
//! # Ok(())
//! # }
//! ```
//!
//! ### InfluxDB v3 (SQL)
//!
//! ```no_run
//! use influxdb_querying::*;
//!
//! # async fn example() -> Result<()> {
//! let config = ClientConfig::new("http://localhost:8181").with_token("my-token");
//!
//! let client = InfluxClient::v3(config, "my-database")?;
//!
//! let query = client
//!     .sql_query()?
//!     .measurement("cpu")
//!     .select_all()
//!     .time_range(TimeRange::last_hour())
//!     .where_eq("host", "server1")
//!     .build();
//!
//! let results: Vec<serde_json::Value> = client.query_collect(&query).await?;
//! # Ok(())
//! # }
//! ```
//!
//! ## Type Providers (Macros)
//!
//! Enable the `macros` feature for type-safe query builders:
//!
//! ```toml
//! [dependencies]
//! rust-influx-driver = { git = "https://github.com/obyvatelkcx58/her_on-rust-driver-influx-query", features = ["macros"] }
//! ```
//!
//! ```ignore
//! use influxdb_querying::*;
//!
//! #[derive(InfluxMeasurement)]
//! #[influx(measurement = "cpu")]
//! struct CpuMetrics {
//!     #[influx(tag)]
//!     host: String,
//!
//!     #[influx(field)]
//!     usage_idle: f64,
//!
//!     #[influx(timestamp)]
//!     time: chrono::DateTime<chrono::Utc>,
//! }
//!
//! // Auto-generated type-safe query builder!
//! let query = CpuMetrics::query()
//!     .where_host("server1")
//!     .avg_usage_idle()
//!     .build_sql();
//! ```

#[cfg(not(any(feature = "v2", feature = "v3")))]
compile_error!("rust-influx-driver needs the feature v2 (Flux), v3 (SQL) or both");

pub mod builder;
pub mod client;
pub mod client_config;
pub mod data_source;
pub mod error;
#[cfg(feature = "csv-export")]
pub mod export;
#[cfg(feature = "v2")]
pub mod flux;
#[cfg(feature = "v2")]
mod flux_csv;
#[cfg(feature = "v3")]
pub mod sql;
pub mod strategy;
pub mod types;
#[cfg(feature = "v2")]
pub mod v2;
#[cfg(feature = "v3")]
pub mod v3;

pub use builder::QueryBuilder;
pub use client::InfluxClient;
pub use client_config::ClientConfig;
pub use data_source::MeasurementDataSource;
pub use error::{InfluxDriverError, Result};
#[cfg(feature = "csv-export")]
pub use export::write_csv;
#[cfg(feature = "v2")]
pub use flux::FluxQueryBuilder;
#[cfg(feature = "macros")]
pub use influx_macros::InfluxMeasurement;
#[cfg(feature = "v3")]
pub use sql::SqlQueryBuilder;
pub use strategy::QueryStrategy;
pub use types::*;
