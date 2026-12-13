//! Tests against live servers: they write their own data, so point them at throwaway servers.
//!
//! `make live-test` starts InfluxDB 2 and InfluxDB 3 Core in docker and runs them, or by hand:
//! `INFLUX_V2_URL= INFLUX_V2_ORG= INFLUX_V2_TOKEN= INFLUX_V2_BUCKET= INFLUX_V3_URL= INFLUX_V3_TOKEN=
//! INFLUX_V3_DATABASE= cargo test --all-features --test live -- --ignored`

use chrono::{DateTime, Utc};
use futures::StreamExt;
use heron_rust_driver_influx_query::*;
use serde::Deserialize;

const POINTS: i64 = 600;
const NOTE: &str = r#"a, "quoted" note"#;

fn env(key: &str) -> String {
    std::env::var(key).unwrap_or_else(|_| panic!("{key} is not set: run make live-test"))
}

/// `POINTS` points of cpu (two hosts) and a third of them of temperature, one each 2 s until now.
fn line_protocol() -> String {
    let now = Utc::now().timestamp();
    let note = NOTE.replace('"', "\\\"");
    let mut lines = String::new();
    for i in 0..POINTS {
        let time = now - (POINTS - i) * 2;
        lines.push_str(&format!(
            "cpu,host=server{},cpu=cpu-total usage_idle={}.5,usage_system={}.25,count={}i,ucount={}u,ok={},note=\"{}\" {}\n",
            i % 2 + 1,
            50 + i % 40,
            5 + i % 7,
            i % 10,
            i % 5 + 1,
            i % 3 == 0,
            note,
            time
        ));
        if i % 3 == 0 {
            lines.push_str(&format!(
                "temperature,location=room{},sensor_id=s{} temperature={}.5,humidity={}.0 {}\n",
                i % 2 + 1,
                i % 4,
                18 + i % 9,
                40 + i % 20,
                time
            ));
        }
    }
    lines
}

async fn write(url: String, authorization: String) {
    let response = reqwest::Client::new()
        .post(url)
        .header("Authorization", authorization)
        .body(line_protocol())
        .send()
        .await
        .expect("write request");
    assert!(
        response.status().is_success(),
        "write failed: {}",
        response.text().await.unwrap_or_default()
    );
}

/// `csv` has `rows` rows with a column `note` of `NOTE`.
#[cfg(feature = "csv-export")]
fn assert_csv_notes(csv: &[u8], rows: i64) {
    let mut reader = csv::Reader::from_reader(csv);
    let headers = reader.headers().expect("header row").clone();
    let note = headers.iter().position(|column| column == "note");
    let note = note.unwrap_or_else(|| panic!("no column note: {headers:?}"));
    let records: Vec<csv::StringRecord> = reader
        .records()
        .map(|record| record.expect("record"))
        .collect();
    assert_eq!(records.len() as i64, rows);
    assert!(
        records.iter().all(|record| &record[note] == NOTE),
        "{:?}",
        records[0]
    );
}

async fn count<T>(stream: impl futures::Stream<Item = Result<T>>) -> usize {
    stream
        .map(|item| item.expect("item of the stream"))
        .count()
        .await
}

#[derive(Debug, Deserialize)]
struct FluxRow {
    #[serde(rename = "_time")]
    time: DateTime<Utc>,
    #[serde(rename = "_field")]
    field: String,
    #[serde(rename = "_value")]
    value: f64,
    host: String,
}

/// A point of cpu with its fields as columns: `pivot()` on v2, a row of SQL on v3.
#[derive(Debug, Deserialize)]
struct CpuPoint {
    #[serde(alias = "_time")]
    time: DateTime<Utc>,
    host: String,
    usage_idle: f64,
    usage_system: f64,
    count: i64,
    ucount: u64,
    ok: bool,
    note: String,
}

#[derive(Debug, Deserialize)]
struct Cpu {
    time: DateTime<Utc>,
    host: String,
    usage_idle: f64,
}

/// The mean of usage_idle of a host in a window of time.
#[derive(Debug, Deserialize)]
struct WindowMean {
    time: DateTime<Utc>,
    host: String,
    usage_idle: f64,
}

/// cpu with columns of other names than its fields.
#[cfg(feature = "macros")]
#[derive(Deserialize, InfluxMeasurement)]
#[influx(measurement = "cpu")]
#[allow(dead_code)]
struct CpuNamed {
    #[influx(tag, name = "host")]
    server: String,
    #[influx(field)]
    #[serde(rename = "usage_idle")]
    idle: f64,
}

#[cfg(feature = "macros")]
#[derive(InfluxMeasurement)]
#[influx(measurement = "cpu")]
#[allow(dead_code)]
struct CpuMetrics {
    #[influx(timestamp)]
    time: DateTime<Utc>,
    #[influx(tag)]
    host: String,
    #[influx(field)]
    usage_idle: f64,
    #[influx(field)]
    usage_system: f64,
}

#[tokio::test]
#[ignore = "needs a live InfluxDB 2: make live-test"]
async fn live_v2() {
    let (url, org, token, bucket) = (
        env("INFLUX_V2_URL"),
        env("INFLUX_V2_ORG"),
        env("INFLUX_V2_TOKEN"),
        env("INFLUX_V2_BUCKET"),
    );
    write(
        format!("{url}/api/v2/write?org={org}&bucket={bucket}&precision=s"),
        format!("Token {token}"),
    )
    .await;

    let config = ClientConfig::new(&url)
        .with_org(&org)
        .with_token(&token)
        .with_http_client(reqwest::Client::new());
    let client = InfluxClient::v2(config, &bucket).expect("v2 client");
    client.health_check().await.expect("health check");

    let measurements = client.list_measurements().await.expect("measurements");
    assert!(
        measurements.contains(&"cpu".to_string()),
        "{measurements:?}"
    );
    assert!(measurements.contains(&"temperature".to_string()));

    let query = client
        .flux_query(&bucket)
        .expect("flux builder")
        .time_range(TimeRange::last_hour())
        .filter_measurement("cpu")
        .filter_field("usage_idle")
        .mean()
        .build();
    let rows: Vec<serde_json::Value> = client.query_collect(&query).await.expect("mean");
    assert_eq!(rows.len(), 2, "a mean per host: {rows:?}");

    // Tables of two schemas (the tags of cpu and of temperature): a header row is never a record.
    let both = format!(
        r#"from(bucket: "{bucket}") |> range(start: -1h)
  |> filter(fn: (r) => r._field == "usage_idle" or r._field == "temperature")"#
    );
    let rows: Vec<serde_json::Value> = client.query_collect(&both).await.expect("two schemas");
    assert_eq!(rows.len() as i64, POINTS + POINTS / 3);
    assert!(rows.iter().all(|row| row["_value"] != "_value"));

    let paginated = client
        .query_paginated::<serde_json::Value>(&both, PaginationConfig::new(100).with_max_pages(3))
        .await
        .expect("paginated");
    assert_eq!(count(paginated).await, 300);

    let source = client.measurement::<FluxRow>("cpu");
    let query = source
        .flux_query()
        .expect("flux builder of the measurement")
        .time_range(TimeRange::relative("-30m"))
        .filter("host", FilterOp::Equal, "server1")
        .filter_field("usage_idle")
        .build();
    let rows = source.execute_collect(&query).await.expect("typed rows");
    assert!(!rows.is_empty());
    assert!(
        rows.iter()
            .all(|row| row.host == "server1" && row.field == "usage_idle")
    );
    assert!(rows.iter().all(|row| row.time <= Utc::now()));
    assert!(rows.iter().all(|row| row.value > 50.0), "{:?}", rows[0]);

    // The fields of a point in one row, each of its type.
    let points = client.measurement::<CpuPoint>("cpu");
    let pivot = points
        .flux_query()
        .expect("flux builder of the measurement")
        .time_range(TimeRange::relative("-30m"))
        .filter("host", FilterOp::Equal, "server1")
        .pivot()
        .build();
    let rows = points.execute_collect(&pivot).await.expect("pivot");
    assert_eq!(rows.len() as i64, POINTS / 2);
    assert!(rows.iter().all(|row| row.host == "server1"
        && row.usage_idle > 50.0
        && row.usage_system > 0.0
        && row.count < 10
        && row.ucount > 0
        && row.note == NOTE));
    assert!(rows.iter().any(|row| row.ok) && rows.iter().any(|row| !row.ok));
    assert!(rows.iter().all(|row| row.time <= Utc::now()));

    // A value of quotes, a comma and a line break inside a quoted value of the CSV.
    let multiline = format!(
        r#"from(bucket: "{bucket}") |> range(start: -1h)
  |> filter(fn: (r) => r._measurement == "cpu" and r._field == "note" and r.host == "server1")
  |> limit(n: 1)
  |> map(fn: (r) => ({{r with _value: r._value + "\nline 2, \"end\""}}))"#
    );
    let rows: Vec<serde_json::Value> = client.query_collect(&multiline).await.expect("multiline");
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0]["_value"], format!("{NOTE}\nline 2, \"end\""));

    // An error once the response has started comes as a table of its own.
    let failing = format!(
        r#"import "array"
array.from(rows: [{{v: 1}}]) |> yield(name: "first")
from(bucket: "{bucket}") |> range(start: -1h)
  |> filter(fn: (r) => r._measurement == "cpu" and r._field == "note")
  |> map(fn: (r) => ({{r with _value: int(v: r._value)}}))
  |> yield(name: "failing")"#
    );
    let failed = client.query_collect::<serde_json::Value>(&failing).await;
    assert!(
        matches!(&failed, Err(InfluxDriverError::QueryExecution(message)) if message.contains("cannot convert")),
        "{failed:?}"
    );

    let schema = client.get_measurement_schema("cpu").await.expect("schema");
    assert_eq!(schema.tags, ["cpu", "host"], "{schema:?}");
    let fields: Vec<(&str, FieldType)> = schema
        .fields
        .iter()
        .map(|field| (field.name.as_str(), field.data_type))
        .collect();
    assert_eq!(
        fields,
        [
            ("count", FieldType::Integer),
            ("note", FieldType::String),
            ("ok", FieldType::Boolean),
            ("ucount", FieldType::UInteger),
            ("usage_idle", FieldType::Float),
            ("usage_system", FieldType::Float),
        ]
    );

    // usage_idle of server1 is above 70 for half of its points.
    let above = client
        .flux_query(&bucket)
        .expect("flux builder")
        .time_range(TimeRange::relative("-30m"))
        .filter_measurement("cpu")
        .filter_field("usage_idle")
        .filter("host", FilterOp::Equal, "server1")
        .filter("_value", FilterOp::GreaterThan, "70")
        .build();
    let rows: Vec<serde_json::Value> = client.query_collect(&above).await.expect("number filter");
    assert_eq!(rows.len() as i64, POINTS / 4);

    let windows = client
        .flux_query(&bucket)
        .expect("flux builder")
        .time_range(TimeRange::relative("-30m"))
        .filter_measurement("cpu")
        .filter_field("usage_idle")
        .filter("host", FilterOp::Regex, "^server1$")
        .window_aggregate(Window::every("5m"))
        .build();
    let rows: Vec<serde_json::Value> = client.query_collect(&windows).await.expect("windows");
    assert!(rows.len() > 1, "a mean per window: {rows:?}");
    assert!(rows.iter().any(|row| row["_value"].is_f64()), "{rows:?}");

    #[cfg(feature = "csv-export")]
    {
        let mut csv = Vec::new();
        let written = client.query_csv(&pivot, &mut csv).await.expect("csv");
        assert_eq!(written as i64, POINTS / 2);
        assert_csv_notes(&csv, POINTS / 2);
    }

    #[cfg(feature = "macros")]
    {
        let query = CpuMetrics::query()
            .last_hour()
            .where_host("server1")
            .avg_usage_idle()
            .max_usage_system()
            .build_flux(&bucket);
        let rows: Vec<serde_json::Value> = client.query_collect(&query).await.expect("macros");
        assert_eq!(rows.len(), 2, "a mean and a max: {rows:?}");

        let query = CpuNamed::query()
            .last_hour()
            .where_server("server1")
            .avg_idle()
            .window("5m")
            .build_flux(&bucket);
        let rows: Vec<serde_json::Value> = client.query_collect(&query).await.expect("windows");
        assert!(rows.len() > 1, "a mean per window: {rows:?}");
        assert!(
            rows.iter()
                .all(|row| row["host"] == "server1" && row["_field"] == "usage_idle")
        );
    }
}

#[tokio::test]
#[ignore = "needs a live InfluxDB 3: make live-test"]
async fn live_v3() {
    let (url, token, database) = (
        env("INFLUX_V3_URL"),
        env("INFLUX_V3_TOKEN"),
        env("INFLUX_V3_DATABASE"),
    );
    write(
        format!("{url}/api/v3/write_lp?db={database}&precision=second"),
        format!("Bearer {token}"),
    )
    .await;

    let config = ClientConfig::new(&url)
        .with_token(&token)
        .with_http_client(reqwest::Client::new());
    let client = InfluxClient::v3(config, &database).expect("v3 client");
    client.health_check().await.expect("health check");

    let measurements = client.list_measurements().await.expect("measurements");
    assert_eq!(measurements.len(), 2, "no system table: {measurements:?}");
    assert!(measurements.contains(&"cpu".to_string()));

    let schema = client.get_measurement_schema("cpu").await.expect("schema");
    assert!(schema.tags.contains(&"host".to_string()), "{schema:?}");
    let field_type = |name: &str| {
        let field = schema.fields.iter().find(|field| field.name == name);
        field.map(|field| field.data_type)
    };
    assert_eq!(field_type("usage_idle"), Some(FieldType::Float));
    assert_eq!(field_type("count"), Some(FieldType::Integer));
    assert_eq!(field_type("ucount"), Some(FieldType::UInteger));
    assert_eq!(field_type("ok"), Some(FieldType::Boolean));
    assert_eq!(field_type("note"), Some(FieldType::String));

    let query = client
        .sql_query()
        .expect("sql builder")
        .measurement("cpu")
        .select_all()
        .time_range(TimeRange::last_hour())
        .where_eq("host", "server1")
        .avg("usage_idle")
        .build();
    let rows: Vec<serde_json::Value> = client.query_collect(&query).await.expect("avg");
    assert_eq!(rows.len(), 1, "{rows:?}");

    let source = client.measurement::<Cpu>("cpu");
    let query = source
        .sql_query()
        .expect("sql builder of the measurement")
        .select(vec!["time".into(), "host".into(), "usage_idle".into()])
        .time_range(TimeRange::relative("-1h30m"))
        .where_eq("host", "server2")
        .build();
    let rows = source.execute_collect(&query).await.expect("typed rows");
    assert_eq!(rows.len() as i64, POINTS / 2);
    assert!(
        rows.iter()
            .all(|row| row.host == "server2" && row.usage_idle > 0.0)
    );
    assert!(rows.iter().all(|row| row.time <= Utc::now()));

    let rows: Vec<CpuPoint> = client
        .query_collect("SELECT * FROM cpu WHERE host = 'server1' ORDER BY time")
        .await
        .expect("typed points");
    assert_eq!(rows.len() as i64, POINTS / 2);
    assert!(rows.iter().all(|row| row.note == NOTE && row.ucount > 0));

    #[cfg(feature = "csv-export")]
    {
        let mut csv = Vec::new();
        let query = "SELECT time, host, note FROM cpu WHERE host = 'server1' ORDER BY time LIMIT 3";
        assert_eq!(client.query_csv(query, &mut csv).await.expect("csv"), 3);
        assert_csv_notes(&csv, 3);
    }

    // Windows of 5 minutes over the 20 minutes of points: 4 or 5 per host, in time.
    let windows = client
        .sql_query()
        .expect("sql builder")
        .measurement("cpu")
        .time_range(TimeRange::relative("-30m"))
        .aggregate_as(AggregateFunction::Mean, "usage_idle", "usage_idle")
        .group_by(vec!["host".into()])
        .window_aggregate(Window::every("5m"))
        .build();
    let rows: Vec<WindowMean> = client.query_collect(&windows).await.expect("windows");
    assert!((8..=10).contains(&rows.len()), "{rows:?}");
    assert!(
        rows.iter()
            .all(|row| row.time.timestamp() % 300 == 0 && row.usage_idle > 50.0)
    );
    assert!(rows.windows(2).all(|pair| pair[0].time <= pair[1].time));
    assert!(
        rows.iter().any(|row| row.host == "server1")
            && rows.iter().any(|row| row.host == "server2")
    );

    let ordered = "SELECT * FROM cpu ORDER BY time, host";
    let paginated = client
        .query_paginated::<serde_json::Value>(ordered, PaginationConfig::new(50).with_max_pages(3))
        .await
        .expect("paginated");
    assert_eq!(count(paginated).await, 150);

    let unordered = client
        .query_paginated::<serde_json::Value>("SELECT * FROM cpu", PaginationConfig::new(50))
        .await;
    assert!(matches!(unordered, Err(InfluxDriverError::Pagination(_))));

    #[cfg(feature = "macros")]
    {
        let query = CpuMetrics::query()
            .last_hour()
            .where_host("server1")
            .avg_usage_idle()
            .max_usage_system()
            .build_sql();
        let rows: Vec<serde_json::Value> = client.query_collect(&query).await.expect("macros");
        assert_eq!(rows.len(), 1, "{rows:?}");

        let query = CpuNamed::query()
            .last_hour()
            .where_server("server1")
            .avg_idle()
            .window("5m")
            .build_sql();
        let rows: Vec<serde_json::Value> = client.query_collect(&query).await.expect("windows");
        assert!((4..=5).contains(&rows.len()), "a mean per window: {rows:?}");
    }
}
