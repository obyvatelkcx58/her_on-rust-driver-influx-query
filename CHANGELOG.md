# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.2.0] - 2026-12-13

### Added

- Releases on crates.io: a tag `vX.Y.Z` publishes the crates of that version (`.github/workflows/release.yml`,
  `scripts/release.sh`).
- `SqlQueryBuilder::window_aggregate`: windows of time in SQL, as `aggregateWindow` makes them in Flux: `DATE_BIN`
  as the column `time`, the rows grouped by it and the columns of `group_by` and, unless `order_by` says otherwise,
  ordered so; `Window::with_offset` moves the windows.
- `#[derive(InfluxMeasurement)]`: `window(every)`, windows of time in Flux (`aggregateWindow`) and SQL (`DATE_BIN`).
- `#[derive(InfluxMeasurement)]`: the column of a tag or a field as serde reads it (`#[serde(rename)]` of the field,
  `#[serde(rename_all)]` of the struct) or as `#[influx(tag, name = "...")]` names it; columns that are not
  identifiers are quoted in SQL and indexed in Flux (`r["data-center"]`); a raw identifier (`r#type`) is the column
  of its name.
- `ClientConfig::with_http_client`: the requests sent with a `reqwest::Client` of your own (a proxy, TLS roots,
  default headers, a pool shared with the application).

### Changed

- **Breaking:** the package is `heron-rust-driver-influx-query` (it was `rust-influx-driver`), its library
  `heron_rust_driver_influx_query` (it was `influxdb_querying`): `use heron_rust_driver_influx_query::*;`. The crate
  of the macros is `heron-rust-driver-influx-query-macros` (it was `influx-macros`).
- **Breaking:** `ClientConfig` is `#[non_exhaustive]` and has the field `http_client`: it is made with
  `ClientConfig::new` and its `with_*` methods, not a struct literal.
- **Breaking:** `#[derive(InfluxMeasurement)]` checks its attributes: an `#[influx(...)]` it does not know, or a
  `name` without `tag` or `field`, is an error at compile time (it was ignored, or taken for a tag or a field when
  it had `tag` or `field` in it); its errors are errors of the compiler at the attribute, not a panic.

### Fixed

- `#[derive(InfluxMeasurement)]`: the SQL of `group_by` selects the columns of the groups, so a row tells its group.
- A row of the annotated CSV of Flux of more or fewer values than its table has columns, as of a response cut short,
  is an error (`InfluxDriverError::QueryExecution`); it was a row of the values there were.

## [0.1.0] - 2026-12-13

The first release.

### Added

- `InfluxClient`: one client of InfluxDB v2 (Flux, `/api/v2/query`) and InfluxDB v3 (SQL, `/api/v3/query_sql`)
  behind a strategy per version: raw, typed (Serde), streamed, paginated and collected queries, the measurements, the
  schema of a measurement, a health check.
- Query builders: `FluxQueryBuilder` (v2) and `SqlQueryBuilder` (v3), `TimeRange` of relative durations of Flux
  (`-1h30m`, in SQL an `INTERVAL` of `now()`) or absolute times.
- `MeasurementDataSource`: a typed data source of a measurement (`client.measurement::<T>(name)`).
- Streaming parsers of the annotated CSV of Flux (values typed by `#datatype`; quoted values with commas, quotes and
  line breaks) and of the JSON Lines of InfluxDB 3; the `time` column of v3 in RFC 3339 (UTC), like `_time` of v2.
- `FluxQueryBuilder::pivot()`: the fields of a point as columns of one row, for typed structs.
- The schema of a measurement on v2 too: its tags and the types of its fields.
- `InfluxClient::query_csv` and `write_csv` (feature `csv-export`): rows as CSV.
- Pagination: pages of `PaginationConfig`; a Flux query without `sort()` gets one, a SQL query needs an `ORDER BY`.
- `#[derive(InfluxMeasurement)]` (feature `macros`): a query builder of the tags and fields of a struct, for Flux and
  SQL.
- Cargo features `v2`, `v3`, `csv-export`, `macros`, `full` (default); at least one of `v2` and `v3`.
- Examples of v2, v3 and the macros, the servers from environment variables.
- `tests/live.rs` and `make live-test`: the client against InfluxDB 2 and InfluxDB 3 Core started in docker.

[0.2.0]: https://github.com/obyvatelkcx58/her_on-rust-driver-influx-query/releases/tag/v0.2.0
[0.1.0]: https://github.com/obyvatelkcx58/her_on-rust-driver-influx-query/releases/tag/v0.1.0

<!-- markdownlint-configure-file { "MD024": { "siblings_only": true } } -->
