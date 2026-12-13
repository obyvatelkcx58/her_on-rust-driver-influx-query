//! Minimal Flux smoke test for any InfluxDB v2 endpoint (cloud or local).
//!
//! Run:
//! INFLUX_V2_URL="http://localhost:8086" \
//! INFLUX_V2_ORG="my-org" \
//! INFLUX_V2_TOKEN="my-token" \
//! cargo run --example influx_v2_flux_smoke
//!
//! For existing Cloud (TSM/v2) accounts, URL usually looks like:
//! https://<region-cluster>.aws.cloud2.influxdata.com

use heron_rust_driver_influx_query::*;

fn read_required_env(key: &str) -> Result<String> {
    std::env::var(key).map_err(|_| {
        InfluxDriverError::Custom(format!("Missing required environment variable: {}", key))
    })
}

#[tokio::main]
async fn main() -> Result<()> {
    let url =
        std::env::var("INFLUX_V2_URL").unwrap_or_else(|_| "http://localhost:8086".to_string());
    let org = read_required_env("INFLUX_V2_ORG")?;
    let token = read_required_env("INFLUX_V2_TOKEN")?;

    println!("Using endpoint: {}", url);
    println!("Org: {}", org);

    let config = ClientConfig::new(url).with_org(org).with_token(token);
    let client = InfluxClient::v2(config, "_unused_bucket")?;

    match client.health_check().await {
        Ok(_) => println!("Health check: OK"),
        Err(err) => println!("Health check failed ({err}), continuing with Flux query"),
    }

    // This query doesn't need bucket data. It verifies Flux parser/execution path end-to-end.
    let flux = r#"
import "array"

array.from(rows: [
  {_time: 2024-01-01T00:00:00Z, _measurement: "smoke", _field: "value", host: "a", _value: 10.0},
  {_time: 2024-01-01T00:01:00Z, _measurement: "smoke", _field: "value", host: "a", _value: 12.0},
  {_time: 2024-01-01T00:02:00Z, _measurement: "smoke", _field: "value", host: "b", _value: 20.0},
])
  |> group(columns: ["host"])
  |> mean(column: "_value")
"#;

    let rows: Vec<serde_json::Value> = client.query_collect(flux).await?;

    println!("Flux query returned {} row(s)", rows.len());
    for (idx, row) in rows.iter().enumerate() {
        println!("Row {}: {}", idx + 1, row);
    }

    Ok(())
}
