# her_on-rust-driver-influx-query

Type-safe InfluxDB Rust client library with support for both v2 (Flux) and v3 (SQL).

## Features

- **Type-safe** - Strong typing with Rust's type system
- **Async/Await** - Built on Tokio for high-performance async operations
- **Multi-version** - Support for both InfluxDB v2 (Flux) and v3 (SQL)
- **Streaming** - Efficient streaming of query results
- **Pagination** - Built-in pagination support for large datasets
- **Builder Pattern** - Fluent API for constructing queries
- **Serde** - Results deserialize into your own types, the values of v2 and v3 typed alike
- **CSV** - Rows of a query as CSV
- **Type Providers** - Optional procedural macros for type-safe query building with IntelliSense
- **Strategy Pattern** - Easy switching between v2 and v3 implementations

## Installation

The crate is not on crates.io: add it from git to your `Cargo.toml` (pin a `rev` or a `tag` for
reproducible builds):

```toml
[dependencies]
rust-influx-driver = { git = "https://github.com/obyvatelkcx58/her_on-rust-driver-influx-query" }

# Only InfluxDB v3, with the type providers
rust-influx-driver = { git = "https://github.com/obyvatelkcx58/her_on-rust-driver-influx-query", default-features = false, features = ["v3", "macros"] }
```

The package is `rust-influx-driver`, its library `influxdb_querying`: `use influxdb_querying::*;`.

By default both engine types are supported: v2 and v3. Nevertheless a developer can opt for a
specific engine through the features `v2` and `v3` (at least one of them).

## Quick Start

### InfluxDB v2 (Flux)

```rust
use influxdb_querying::*;

#[tokio::main]
async fn main() -> Result<()> {
    let config = ClientConfig::new("http://localhost:8086")
        .with_token("my-token")
        .with_org("my-org");

    let client = InfluxClient::v2(config, "my-bucket")?;

    // Build a Flux query
    let query = client.flux_query("my-bucket")?
        .time_range(TimeRange::last_hour())
        .filter_measurement("cpu")
        .filter_field("usage_idle")
        .mean()
        .build();

    // Execute and collect results
    let results: Vec<serde_json::Value> = client.query_collect(&query).await?;
    println!("Got {} results", results.len());

    Ok(())
}
```

### InfluxDB v3 (SQL)

```rust
use influxdb_querying::*;

#[tokio::main]
async fn main() -> Result<()> {
    let config = ClientConfig::new("http://localhost:8181")
        .with_token("my-token");

    let client = InfluxClient::v3(config, "my-database")?;

    // Build a SQL query
    let query = client.sql_query()?
        .measurement("cpu")
        .select_all()
        .time_range(TimeRange::last_hour())
        .where_eq("host", "server1")
        .avg("usage_idle")
        .build();

    // Execute and stream results
    let mut stream = client.query::<serde_json::Value>(&query).await?;

    use futures::StreamExt;
    while let Some(result) = stream.next().await {
        println!("Row: {:?}", result?);
    }

    Ok(())
}
```

## Query Builders

### Flux Query Builder (v2)

```rust
let query = client.flux_query("my-bucket")?
    // Time range
    .time_range(TimeRange::last_day())

    // Filters
    .filter_measurement("temperature")
    .filter("location", FilterOp::Equal, "room1")
    .filter_field("value")

    // Window aggregation
    .window_aggregate(Window::every("1h"))
    .mean()

    // The fields of a point as columns of one row
    .pivot()

    // Other operations
    .limit(100)
    .build();
```

- `window_aggregate` aggregates each window with the first aggregation, `mean` without one; the
  other aggregations follow over the windows.
- `pivot()` makes a row of the fields of a point (`pivot()` of `_field` over `_time`), the row a
  struct of the measurement deserializes from. It comes after the aggregations and needs `_time`:
  raw rows, `min`, `max`, `first`, `last` and windows have it, `mean` without a window has not.
- A filter on `_value` compares numbers and booleans as such (`.filter("_value",
  FilterOp::GreaterThan, "70")`), `FilterOp::Regex` and `FilterOp::NotRegex` take a regular
  expression; any other value is a string. Values and names are escaped.

### SQL Query Builder (v3)

```rust
let query = client.sql_query()?
    // From clause
    .measurement("temperature")

    // Select clause
    .select(vec!["time".to_string(), "location".to_string(), "temperature".to_string()])

    // Time range
    .time_range(TimeRange::last_week())

    // Where clause
    .where_eq("location", "room1")
    .where_gt("temperature", "20")

    // Aggregations
    .avg("temperature")
    .max("humidity")

    // Group by
    .group_by(vec!["location".to_string()])

    // Order and limit
    .order_by("time", SortDirection::Desc)
    .limit(100)

    .build();
```

## Streaming & Pagination

### Streaming Results

```rust
// Stream results (constant memory usage)
let mut stream = client.query::<MyData>(&query).await?;

use futures::StreamExt;
while let Some(result) = stream.next().await {
    match result {
        Ok(data) => process(data),
        Err(e) => eprintln!("Error: {}", e),
    }
}
```

### Pagination

```rust
// Configure pagination
let pagination = PaginationConfig::new(1000)  // 1000 items per page
    .with_max_pages(10);                      // Max 10 pages

// Execute with pagination
let mut stream = client.query_paginated::<MyData>(&query, pagination).await?;

use futures::StreamExt;
while let Some(result) = stream.next().await {
    // Process paginated results
}
```

A paginated SQL query (v3) needs an `ORDER BY` and no `LIMIT`/`OFFSET`; a paginated Flux query
(v2) without a `sort()` gets one, for a deterministic order.

### Collect All Results

```rust
// Collect all results into a Vec
let results: Vec<MyData> = client.query_collect(&query).await?;
```

## Type-Safe Query Builders (Macros)

Enable the `macros` feature (on by default):

```toml
[dependencies]
rust-influx-driver = { git = "https://github.com/obyvatelkcx58/her_on-rust-driver-influx-query", features = ["macros"] }
```

Define your data model:

```rust
use influxdb_querying::*;

#[derive(InfluxMeasurement)]
#[influx(measurement = "cpu")]
struct CpuMetrics {
    #[influx(timestamp)]
    time: chrono::DateTime<chrono::Utc>,

    #[influx(tag)]
    host: String,

    #[influx(field)]
    usage_idle: f64,

    #[influx(field)]
    usage_system: f64,
}

// Auto-generated type-safe builder!
let flux_query = CpuMetrics::query()
    .last_hour()                        // Built-in time range
    .where_host("server1")              // Auto-generated tag filter!
    .avg_usage_idle()                   // Auto-generated aggregation!
    .max_usage_system()                 // Auto-generated aggregation!
    .build_flux("my-bucket");

let sql_query = CpuMetrics::query()
    .last_day()
    .where_host("server1")
    .avg_usage_idle()
    .build_sql();
```

Benefits:

- **IntelliSense/Auto-complete** - IDE knows all available methods
- **Compile-time validation** - Tag and field names checked at compile time
- **Auto-generated methods** - Filter and aggregation methods for each field
- **Works with both v2 and v3** - Same struct, different query languages
- **Zero runtime overhead** - All code generated at compile time

In Flux each aggregation is of its own field: several aggregations are a `union` of their streams.

## Time Ranges

```rust
// Built-in ranges
TimeRange::last_hour()
TimeRange::last_day()
TimeRange::last_week()

// Relative duration, of Flux: in SQL it is an INTERVAL of now()
TimeRange::relative("-30m")
TimeRange::relative("-1h30m")

// Absolute timestamps
TimeRange::absolute(start_time, end_time)

// Custom ranges
TimeRange {
    start: TimeRangeBound::Relative("-1h".to_string()),
    stop: TimeRangeBound::Now,
}
```

## Typed Measurements

```rust
#[derive(Debug, Serialize, Deserialize)]
struct Temperature {
    time: DateTime<Utc>,
    location: String,
    temperature: f64,
}

// Create a typed data source
let temp_source = client.measurement::<Temperature>("temperature");

// Query with type safety
let query = temp_source.sql_query()?
    .select_all()
    .where_eq("location", "room1")
    .build();

let readings: Vec<Temperature> = temp_source.execute_collect(&query).await?;
```

The rows are what the server answers, each value of its type (a number, a boolean, a string):

- v3 (SQL): a row has the columns of the query; `time` is RFC 3339 in UTC, so it deserializes into
  `DateTime<Utc>`.
- v2 (Flux): a row has the columns of the tables of Flux, typed by their annotation `#datatype`;
  `_time` is RFC 3339. A row is one field (`_field`, `_value`) unless the query pivots: with
  `pivot()` the fields of a point are columns, so one struct serves v2 and v3:

```rust
#[derive(Debug, Deserialize)]
struct Cpu {
    #[serde(alias = "_time")]
    time: DateTime<Utc>,
    host: String,
    usage_idle: f64,
}

let cpu = client.measurement::<Cpu>("cpu");
let query = cpu.flux_query()?
    .time_range(TimeRange::last_hour())
    .pivot()
    .build();
let points: Vec<Cpu> = cpu.execute_collect(&query).await?;
```

## Advanced Features

### Health Check

```rust
client.health_check().await?;
```

### List Measurements

```rust
let measurements = client.list_measurements().await?;
for m in measurements {
    println!("Measurement: {}", m);
}
```

### Get Schema

```rust
let schema = client.get_measurement_schema("cpu").await?;
println!("Tags: {:?}", schema.tags);
println!("Fields: {:?}", schema.fields);
```

The schema has the tags and the fields with their types. v3 reads them from `SHOW COLUMNS`, v2
from the last point of each series of the measurement, of all time.

### CSV Export

With the feature `csv-export` (on by default), the rows of a query as CSV: a header row of their
columns, then a line per row.

```rust
let file = std::fs::File::create("cpu.csv")?;
let rows = client.query_csv(&query, file).await?;
```

The whole result is in memory first, as with `query_collect`; `write_csv` writes rows you have
already.

## Version Comparison

| Feature | v2 (Flux) | v3 (SQL) |
| ------- | --------- | -------- |
| Query Language | Flux | SQL |
| Time Series | Optimized | Supported |
| Window Aggregations | Native | Manual |
| Joins | Yes | Yes |
| Performance | Fast | Faster |
| Streaming | Yes | Yes |
| Pagination | Yes | Yes |

## Strategy Pattern

Easily switch between versions:

```rust
// Create v2 client
let client_v2 = InfluxClient::v2(config.clone(), "my-bucket")?;

// Create v3 client
let client_v3 = InfluxClient::v3(config, "my-database")?;

// Same measurement, different implementations
let temp_v2 = client_v2.measurement::<Temperature>("temperature");
let temp_v3 = client_v3.measurement::<Temperature>("temperature");
```

## Error Handling

```rust
use influxdb_querying::InfluxDriverError;

match client.query_collect::<MyData>(&query).await {
    Ok(results) => println!("Got {} results", results.len()),
    Err(InfluxDriverError::Http(e)) => eprintln!("HTTP error: {}", e),
    Err(InfluxDriverError::QueryExecution(e)) => eprintln!("Query failed: {}", e),
    Err(InfluxDriverError::Json(e)) => eprintln!("JSON error: {}", e),
    Err(e) => eprintln!("Other error: {}", e),
}
```

## Examples

See the `examples/` directory:

- `influx_v2_example.rs` - Complete v2 (Flux) examples
- `influx_v2_flux_smoke.rs` - A Flux query that needs no data, for any v2 endpoint
- `influx_v3_example.rs` - Complete v3 (SQL) examples
- `macros_example.rs` - Type-safe query builders

The environment variables `INFLUX_V2_URL`, `INFLUX_V2_ORG`, `INFLUX_V2_TOKEN`, `INFLUX_V2_BUCKET`,
`INFLUX_V3_URL`, `INFLUX_V3_TOKEN` and `INFLUX_V3_DATABASE` choose the servers. Run with:

```bash
# v2 examples
cargo run --example influx_v2_example

# v3 examples
cargo run --example influx_v3_example

# Macros (type providers)
cargo run --example macros_example --features macros
```

## Cargo Features

- `default` - all of `full`
- `v2` - InfluxDB v2 (Flux): `InfluxClient::v2`, `FluxQueryBuilder`
- `v3` - InfluxDB v3 (SQL): `InfluxClient::v3`, `SqlQueryBuilder`
- `csv-export` - Rows as CSV: `InfluxClient::query_csv`, `write_csv`
- `macros` - Type provider proc macros
- `full` - All features enabled

At least one of `v2` and `v3` is needed. Both talk HTTP: v2 answers CSV, v3 JSON Lines, so there
is no Arrow nor gRPC to build.

## Development

The toolchain is pinned in `rust-toolchain.toml`; `rustfmt.toml` takes options of nightly rustfmt.

```bash
make help        # the targets
make test        # unit tests and doc tests
make clippy      # warnings are errors
make fmt-check   # nightly rustfmt
make live-test   # tests/live.rs against InfluxDB 2 and InfluxDB 3 Core started in docker
```

`make live-test` needs docker: it starts both servers on localhost (ports 18086 and 18181), writes
test data and removes them afterwards.

## Credits

Inspired by [Apache.Druid.Querying](https://github.com/oskar11120/Apache.Druid.Querying) of
oskar11120, an Apache Druid client for .NET in the manner of EF Core: a typed data source per
measurement made by the client, columns mapped by attributes with one of its own for the time, a
query built apart from its execution and results streamed into your own types.

Built with:

- [Tokio](https://tokio.rs/) - Async runtime
- [Reqwest](https://github.com/seanmonstar/reqwest) - HTTP client
- [Serde](https://serde.rs/) - Serialization
- [csv](https://github.com/BurntSushi/rust-csv) - The CSV of Flux (`csv-core`) and the CSV export
