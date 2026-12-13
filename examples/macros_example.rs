//! Example using type-safe query builders with macros
//!
//! Run with: cargo run --example macros_example --features macros

#[cfg(feature = "macros")]
use chrono::{DateTime, Utc};
#[cfg(feature = "macros")]
use heron_rust_driver_influx_query::*;
#[cfg(feature = "macros")]
use heron_rust_driver_influx_query_macros::InfluxMeasurement;
#[cfg(feature = "macros")]
use serde::{Deserialize, Serialize};

/// CPU metrics with auto-generated query builder
#[cfg(feature = "macros")]
#[derive(Debug, Serialize, Deserialize, InfluxMeasurement)]
#[influx(measurement = "cpu")]
pub struct CpuMetrics {
    #[influx(timestamp)]
    pub time: DateTime<Utc>,

    #[influx(tag)]
    pub host: String,

    #[influx(tag)]
    pub cpu: String,

    #[influx(field)]
    pub usage_idle: f64,

    #[influx(field)]
    pub usage_system: f64,

    #[influx(field)]
    pub usage_user: f64,
}

/// Temperature sensor data
#[cfg(feature = "macros")]
#[derive(Debug, Serialize, Deserialize, InfluxMeasurement)]
#[influx(measurement = "temperature")]
pub struct Temperature {
    #[influx(timestamp)]
    pub time: DateTime<Utc>,

    #[influx(tag)]
    pub location: String,

    #[influx(tag)]
    pub sensor_id: String,

    #[influx(field)]
    pub temperature: f64,

    #[influx(field)]
    pub humidity: f64,
}

#[cfg(not(feature = "macros"))]
fn main() {
    eprintln!("❌ This example requires the 'macros' feature!");
    eprintln!("   Run with: cargo run --example macros_example --features macros");
    std::process::exit(1);
}

#[cfg(feature = "macros")]
#[tokio::main]
async fn main() -> Result<()> {
    println!("=== Type-Safe Query Builders with Macros ===\n");

    // Configure clients for both v2 and v3: the environment variables of influx_v2_example and
    // influx_v3_example choose the servers.
    let env_or = |key: &str, default: &str| std::env::var(key).unwrap_or(default.to_string());
    let bucket = env_or("INFLUX_V2_BUCKET", "my-bucket");

    let config_v2 = ClientConfig::new(env_or("INFLUX_V2_URL", "http://localhost:8086"))
        .with_token(env_or("INFLUX_V2_TOKEN", "my-token"))
        .with_org(env_or("INFLUX_V2_ORG", "my-org"));

    let config_v3 = ClientConfig::new(env_or("INFLUX_V3_URL", "http://localhost:8181"))
        .with_token(env_or("INFLUX_V3_TOKEN", "my-token"));

    let client_v2 = InfluxClient::v2(config_v2, &bucket)?;
    let client_v3 = InfluxClient::v3(config_v3, env_or("INFLUX_V3_DATABASE", "my-database"))?;

    // Show generated metadata
    println!("✨ Auto-generated from #[derive(InfluxMeasurement)]:");
    println!("   Measurement: {}", CpuMetrics::measurement());
    println!("   Tags: {:?}", CpuMetrics::tags());
    println!("   Fields: {:?}\n", CpuMetrics::fields());

    // Example 1: Type-safe Flux query (v2)
    println!("=== Example 1: Type-Safe Flux Query (v2) ===");

    let flux_query = CpuMetrics::query()
        .last_hour() //  Built-in time range
        .where_host("server1".to_string()) //  Auto-generated tag filter!
        .where_cpu("cpu0".to_string()) //  Auto-generated tag filter!
        .avg_usage_idle() //  Auto-generated aggregation!
        .max_usage_system() //  Auto-generated aggregation!
        .build_flux(&bucket);

    println!("Generated Flux query:");
    println!("{}\n", flux_query);

    // Example 2: Type-safe SQL query (v3)
    println!("=== Example 2: Type-Safe SQL Query (v3) ===");

    let sql_query = CpuMetrics::query()
        .last_day() //  Built-in time range
        .where_host("server1".to_string()) //  Type-safe!
        .avg_usage_idle() //  Type-safe!
        .sum_usage_system() //  Type-safe!
        .group_by(vec!["host".to_string()])
        .limit(10)
        .build_sql();

    println!("Generated SQL query:");
    println!("{}\n", sql_query);

    // Example 3: Temperature sensor queries
    println!("=== Example 3: Temperature Sensor Queries ===");

    let temp_flux = Temperature::query()
        .last_hour()
        .where_location("room1".to_string()) //  Auto-generated!
        .avg_temperature() //  Auto-generated!
        .max_humidity() //  Auto-generated!
        .build_flux(&bucket);

    println!("Temperature Flux query:");
    println!("{}\n", temp_flux);

    let temp_sql = Temperature::query()
        .last_day()
        .where_sensor_id("sensor-001".to_string()) //  Auto-generated!
        .min_temperature() //  Auto-generated!
        .avg_humidity() //  Auto-generated!
        .build_sql();

    println!("Temperature SQL query:");
    println!("{}\n", temp_sql);

    // Example 4: Execute v2 query
    println!("=== Example 4: Execute v2 Query ===");

    match client_v2
        .query_collect::<serde_json::Value>(&flux_query)
        .await
    {
        Ok(results) => {
            println!(" v2 Query successful! Got {} results", results.len());
            if let Some(first) = results.first() {
                println!("First result: {:?}\n", first);
            }
        }
        Err(e) => {
            println!("  v2 Query failed: {}", e);
            println!("   But the type-safe query building worked!\n");
        }
    }

    // Example 5: Execute v3 query
    println!("=== Example 5: Execute v3 Query ===");

    match client_v3
        .query_collect::<serde_json::Value>(&sql_query)
        .await
    {
        Ok(results) => {
            println!(" v3 Query successful! Got {} results", results.len());
            if let Some(first) = results.first() {
                println!("First result: {:?}\n", first);
            }
        }
        Err(e) => {
            println!("  v3 Query failed: {}", e);
            println!("   But the type-safe query building worked!\n");
        }
    }

    // Example 6: Windows of time, the same on v2 and v3
    println!("=== Example 6: Windows of Time ===");

    let windows_flux = CpuMetrics::query()
        .last_hour()
        .where_host("server1")
        .avg_usage_idle()
        .window("5m")
        .build_flux(&bucket);
    let windows_sql = CpuMetrics::query()
        .last_hour()
        .where_host("server1")
        .avg_usage_idle()
        .window("5m")
        .build_sql();
    println!("Flux:\n{}\nSQL:\n{}\n", windows_flux, windows_sql);

    let windows = [
        (
            "v2",
            client_v2
                .query_collect::<serde_json::Value>(&windows_flux)
                .await,
        ),
        (
            "v3",
            client_v3
                .query_collect::<serde_json::Value>(&windows_sql)
                .await,
        ),
    ];
    for (version, result) in windows {
        match result {
            Ok(rows) => println!(" {} windows: {} rows", version, rows.len()),
            Err(e) => println!("  {} windows failed: {}", version, e),
        }
    }
    println!();

    // Example 7: All available methods
    println!("=== Example 7: All Available Methods ===");
    println!("\nFor CpuMetrics:");
    println!("  Tag filters:");
    println!("    - where_host(value)");
    println!("    - where_cpu(value)");
    println!("\n  Field aggregations (numeric fields):");
    println!("    - sum_usage_idle()");
    println!("    - avg_usage_idle()");
    println!("    - min_usage_idle()");
    println!("    - max_usage_idle()");
    println!("    - count_usage_idle()");
    println!("    (same for usage_system, usage_user)");
    println!("\n  Time ranges:");
    println!("    - last_hour()");
    println!("    - last_day()");
    println!("    - time_start(value)");
    println!("    - time_stop(value)");
    println!("\n  Other:");
    println!("    - window(every)");
    println!("    - group_by(columns)");
    println!("    - limit(n)");
    println!("    - build_flux(bucket)");
    println!("    - build_sql()");

    println!("\n✨ Benefits of using macros:");
    println!("    IntelliSense/auto-complete for all tags and fields");
    println!("    Compile-time tag/field name validation");
    println!("    Auto-generated aggregation methods for numeric fields");
    println!("    Auto-generated filter methods for all tags");
    println!("    Works with both v2 (Flux) and v3 (SQL)");
    println!("    Zero runtime overhead (all generated at compile time)");
    println!("    Type-safe measurement names");

    Ok(())
}
