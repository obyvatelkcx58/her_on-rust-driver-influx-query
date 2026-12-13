//! The queries of `#[derive(InfluxMeasurement)]`.
#![cfg(feature = "macros")]

use heron_rust_driver_influx_query::InfluxMeasurement;
use serde::Deserialize;

#[derive(Deserialize, InfluxMeasurement)]
#[influx(measurement = "cpu")]
#[allow(dead_code)]
struct Cpu {
    #[influx(timestamp)]
    time: String,
    #[influx(tag)]
    host: String,
    #[influx(tag, name = "data-center")]
    data_center: String,
    #[influx(field)]
    usage_idle: f64,
    #[influx(field)]
    #[serde(rename = "usageSystem", default)]
    usage_system: f64,
    #[influx(field)]
    r#type: String,
}

#[derive(Deserialize, InfluxMeasurement)]
#[serde(rename_all = "camelCase")]
#[allow(dead_code)]
struct DiskIo {
    #[influx(tag)]
    device_name: String,
    #[influx(field)]
    read_bytes: u64,
}

#[test]
fn columns_are_named_as_serde_reads_them() {
    assert_eq!(Cpu::tags(), ["host", "data-center"]);
    assert_eq!(Cpu::fields(), ["usage_idle", "usageSystem", "type"]);
    assert_eq!(DiskIo::measurement(), "diskio");
    assert_eq!(DiskIo::tags(), ["deviceName"]);
    assert_eq!(DiskIo::fields(), ["readBytes"]);
}

#[test]
fn flux_of_named_columns() {
    let query = Cpu::query()
        .where_data_center("eu")
        .avg_usage_system()
        .count_type()
        .build_flux("b");

    assert!(
        query.contains(r#"|> filter(fn: (r) => r["data-center"] == "eu")"#),
        "{query}"
    );
    assert!(
        query.contains(r#"|> filter(fn: (r) => r._field == "usageSystem")"#),
        "{query}"
    );
    assert!(
        query.contains(r#"|> filter(fn: (r) => r._field == "type")"#),
        "{query}"
    );
}

#[test]
fn sql_of_named_columns() {
    let query = DiskIo::query()
        .where_device_name("sda")
        .max_read_bytes()
        .build_sql();

    assert_eq!(
        query,
        r#"SELECT MAX("readBytes") FROM "diskio" WHERE "deviceName" = 'sda'"#
    );
}

#[test]
fn unnamed_columns_build_as_before() {
    let flux = Cpu::query()
        .last_hour()
        .where_host("server1")
        .avg_usage_idle()
        .build_flux("b");
    assert_eq!(
        flux,
        "from(bucket: \"b\")\n  |> range(start: -1h, stop: now())\n  |> filter(fn: (r) => r._measurement == \"cpu\")\
         \n  |> filter(fn: (r) => r.host == \"server1\")\n  |> filter(fn: (r) => r._field == \"usage_idle\")\
         \n  |> mean()"
    );

    let sql = Cpu::query()
        .last_hour()
        .where_host("server1")
        .avg_usage_idle()
        .build_sql();
    assert_eq!(
        sql,
        "SELECT AVG(usage_idle) FROM \"cpu\" WHERE time >= now() - INTERVAL '1 hours' AND time <= now() \
         AND host = 'server1'"
    );
}

#[test]
fn windows() {
    let flux = Cpu::query()
        .last_hour()
        .avg_usage_idle()
        .window("5m")
        .build_flux("b");
    assert!(
        flux.ends_with("|> aggregateWindow(every: 5m, fn: mean)"),
        "{flux}"
    );

    let sql = Cpu::query()
        .last_hour()
        .avg_usage_idle()
        .window("5m")
        .group_by(vec!["host".to_string()])
        .build_sql();
    assert_eq!(
        sql,
        "SELECT DATE_BIN(INTERVAL '5 minutes', time) AS time, host, AVG(usage_idle) FROM \"cpu\" \
         WHERE time >= now() - INTERVAL '1 hours' AND time <= now() GROUP BY 1, host ORDER BY 1, host"
    );
}

#[test]
fn group_by_columns_are_selected() {
    let sql = Cpu::query()
        .max_usage_idle()
        .group_by(vec!["host".to_string()])
        .build_sql();
    assert_eq!(
        sql,
        "SELECT host, MAX(usage_idle) FROM \"cpu\" GROUP BY host"
    );
}
