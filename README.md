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

```bash
cargo add heron-rust-driver-influx-query

# Only InfluxDB v3, with the type providers
cargo add heron-rust-driver-influx-query --no-default-features --features v3,macros
```

Or from git (pin a `rev` or a `tag` for reproducible builds):

```toml
[dependencies]
heron-rust-driver-influx-query = { git = "https://github.com/obyvatelkcx58/her_on-rust-driver-influx-query" }
```

The package is `heron-rust-driver-influx-query`, its library `heron_rust_driver_influx_query`:
`use heron_rust_driver_influx_query::*;`.

By default both engine types are supported: v2 and v3. Nevertheless a developer can opt for a
specific engine through the features `v2` and `v3` (at least one of them).

## Quick Start

### InfluxDB v2 (Flux)

```rust
use heron_rust_driver_influx_query::*;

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
use heron_rust_driver_influx_query::*;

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

`window_aggregate` aggregates per window of time, as `aggregateWindow` does in Flux: the window is
`DATE_BIN` as the column `time`, and the rows are grouped by it and the columns of `group_by`, and
ordered so unless `order_by` says otherwise.

```rust
let query = client.sql_query()?
    .measurement("cpu")
    .time_range(TimeRange::last_hour())
    .avg("usage_idle")
    .group_by(vec!["host".to_string()])
    .window_aggregate(Window::every("5m"))
    .build();
// SELECT DATE_BIN(INTERVAL '5 minutes', time) AS time, host, AVG(usage_idle) FROM "cpu" WHERE ...
//   GROUP BY 1, host ORDER BY 1, host
```

`Window::with_offset` moves the windows (the origin of `DATE_BIN`); `with_period` is of Flux only.
A query without aggregations has no windows. `aggregateWindow` makes a row of each window of the
range, `null` of an empty one; `DATE_BIN` makes rows of the windows with points only.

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

```bash
cargo add heron-rust-driver-influx-query --features macros
```

Define your data model:

```rust
use heron_rust_driver_influx_query::*;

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

`window(every)` aggregates per window of time, a duration of Flux (`5m`, `1h`): `aggregateWindow`
in Flux, `DATE_BIN` in SQL as the column `time`. With `group_by` the SQL selects the columns of
the groups too, so a row tells its group.

```rust
let flux_query = CpuMetrics::query()
    .last_hour()
    .window("5m")
    .avg_usage_idle()
    .build_flux("my-bucket");
```

### Column Names

The column of a tag or a field is the name of its struct field, unless serde reads it under
another name: `#[serde(rename = "...")]` of the field, `#[serde(rename_all = "...")]` of the
struct. So the struct deserializes from the columns its queries read. `#[influx(tag, name =
"...")]` and `#[influx(field, name = "...")]` name the column before all of these; give serde the
same name when the struct deserializes from the rows.

The methods keep the names of the struct fields, and a raw identifier is a column of its name:
`r#type` is the column `type`, of `count_type()`.

```rust
#[derive(Deserialize, InfluxMeasurement)]
#[influx(measurement = "diskio")]
#[serde(rename_all = "camelCase")]
struct DiskIo {
    #[influx(tag)]
    device_name: String, // where_device_name("sda") filters the column deviceName
    #[influx(field)]
    read_bytes: u64,     // max_read_bytes() aggregates readBytes
}
```

An `#[influx(...)]` the macro does not know is an error at compile time.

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

### HTTP Client

The client sends its requests with a `reqwest::Client` of its own, of the timeout of
`with_timeout` (30 seconds by default). `with_http_client` gives it yours: one of a proxy, of TLS
roots of your own, of default headers, or shared with the rest of the application. Its own
timeout applies then.

```rust
let http = reqwest::Client::builder()
    .proxy(reqwest::Proxy::all("http://proxy.example:3128")?)
    .build()?;

let config = ClientConfig::new("http://localhost:8181")
    .with_token("my-token")
    .with_http_client(http);
```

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
| Window Aggregations | `aggregateWindow` | `DATE_BIN` |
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
use heron_rust_driver_influx_query::InfluxDriverError;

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

### Releases

A tag `vX.Y.Z` publishes the crates of version `X.Y.Z` to crates.io: the workflow `release.yml`
packages them, runs the checks of `ci.yml` and publishes the crates that are not on crates.io yet,
with `scripts/release.sh`. The script checks first that both crates, the dependency on the crate
of the macros and a section of `CHANGELOG.md` are of that version:

```bash
scripts/release.sh 0.2.0 --dry-run   # the checks and the packages, nothing published
git tag v0.2.0 && git push origin v0.2.0
```

The workflow publishes by trusted publishing, with no token in the repository. The first release
of a crate is by hand, with an API token of crates.io: `cargo login`, then
`scripts/release.sh 0.2.0`. Each crate then gets its trusted publisher on crates.io, in Settings →
Trusted Publishing: this repository, the workflow `release.yml` and the environment `release`.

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
