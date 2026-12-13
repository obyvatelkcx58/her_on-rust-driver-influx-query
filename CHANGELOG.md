# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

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

[0.1.0]: https://github.com/obyvatelkcx58/her_on-rust-driver-influx-query/releases/tag/v0.1.0
