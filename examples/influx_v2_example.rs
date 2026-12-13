use heron_rust_driver_influx_query::*;
use serde::{Deserialize, Serialize};

#[derive(Debug, Serialize, Deserialize)]
struct CpuMetric {
    #[serde(alias = "_time")]
    time: chrono::DateTime<chrono::Utc>,
    host: String,
    cpu: String,
    usage_idle: f64,
    usage_system: f64,
    usage_user: f64,
}

/// The value of the environment variable `key`, `default` when it is not set.
fn env_or(key: &str, default: &str) -> String {
    std::env::var(key).unwrap_or_else(|_| default.to_string())
}

// INFLUX_V2_URL, INFLUX_V2_TOKEN, INFLUX_V2_ORG and INFLUX_V2_BUCKET choose the server.
#[tokio::main]
async fn main() -> Result<()> {
    println!("=== InfluxDB v2 (Flux) Examples ===\n");

    // Configure client
    let bucket = env_or("INFLUX_V2_BUCKET", "my-bucket");
    let config = ClientConfig::new(env_or("INFLUX_V2_URL", "http://localhost:8086"))
        .with_token(env_or("INFLUX_V2_TOKEN", "my-super-secret-auth-token"))
        .with_org(env_or("INFLUX_V2_ORG", "my-org"));

    let client = InfluxClient::v2(config, &bucket)?;

    // Example 1: Simple query
    println!("=== Example 1: Simple Query ===");

    let query = client
        .flux_query(&bucket)?
        .time_range(TimeRange::last_hour())
        .filter_measurement("cpu")
        .filter_field("usage_idle")
        .mean()
        .build();

    println!("Flux Query:");
    println!("{}\n", query);

    // Example 2: Query with filters
    println!("=== Example 2: Query with Filters ===");

    let query = client
        .flux_query(&bucket)?
        .time_range(TimeRange::last_day())
        .filter_measurement("cpu")
        .filter("host", FilterOp::Equal, "server1")
        .filter_field("usage_system")
        .max()
        .build();

    println!("Flux Query:");
    println!("{}\n", query);

    // Example 3: Window aggregation
    println!("=== Example 3: Window Aggregation ===");

    let query = client
        .flux_query(&bucket)?
        .time_range(TimeRange::last_week())
        .filter_measurement("temperature")
        .filter_field("value")
        .window_aggregate(Window::every("1h"))
        .mean()
        .build();

    println!("Flux Query:");
    println!("{}\n", query);

    // Example 4: Execute query with streaming
    println!("=== Example 4: Streaming Query ===");

    let simple_query = client
        .flux_query(&bucket)?
        .time_range(TimeRange::relative("-10m"))
        .filter_measurement("cpu")
        .limit(10)
        .build();

    match client.query::<serde_json::Value>(&simple_query).await {
        Ok(mut stream) => {
            use futures::StreamExt;

            println!("Streaming results:");
            let mut count = 0;
            while let Some(result) = stream.next().await {
                match result {
                    Ok(value) => {
                        count += 1;
                        if count <= 3 {
                            println!("  Row {}: {:?}", count, value);
                        }
                    }
                    Err(e) => eprintln!("Error: {}", e),
                }
            }
            println!("Total rows streamed: {}\n", count);
        }
        Err(e) => {
            println!("  Query failed: {}", e);
            println!("   Make sure InfluxDB v2 is running at INFLUX_V2_URL\n");
        }
    }

    // Example 5: Collect all results
    println!("=== Example 5: Collect Results ===");

    match client
        .query_collect::<serde_json::Value>(&simple_query)
        .await
    {
        Ok(results) => {
            println!(" Query successful!");
            println!("   Total results: {}", results.len());
            if let Some(first) = results.first() {
                println!("   First result: {:?}\n", first);
            }
        }
        Err(e) => {
            println!("  Query failed: {}", e);
            println!("   Make sure InfluxDB v2 is running\n");
        }
    }

    // Example 6: Pagination
    println!("=== Example 6: Pagination ===");

    let pagination = PaginationConfig::new(100).with_max_pages(5);

    let query = client
        .flux_query(&bucket)?
        .time_range(TimeRange::last_day())
        .filter_measurement("cpu")
        .build();

    match client
        .query_paginated::<serde_json::Value>(&query, pagination)
        .await
    {
        Ok(mut stream) => {
            use futures::StreamExt;

            let mut total = 0;
            while let Some(result) = stream.next().await {
                if result.is_ok() {
                    total += 1;
                }
            }
            println!("Paginated query returned {} items\n", total);
        }
        Err(e) => {
            println!("  Pagination failed: {}\n", e);
        }
    }

    // Example 7: Typed measurement, the fields of a point in one row
    println!("=== Example 7: Typed Measurement ===");

    let cpu_source = client.measurement::<CpuMetric>("cpu");

    let query = cpu_source
        .flux_query()?
        .time_range(TimeRange::last_hour())
        .filter("host", FilterOp::Equal, "server1")
        .pivot()
        .limit(5)
        .build();

    match cpu_source.execute_collect(&query).await {
        Ok(metrics) => {
            println!(" Got {} CPU metrics", metrics.len());
            for (i, metric) in metrics.iter().take(3).enumerate() {
                println!(
                    "   Metric {}: host={}, idle={:.2}%",
                    i + 1,
                    metric.host,
                    metric.usage_idle
                );
            }
        }
        Err(e) => {
            println!("  Query failed: {}", e);
        }
    }

    // Example 8: Health check
    println!("\n=== Example 8: Health Check ===");

    match client.health_check().await {
        Ok(_) => println!(" InfluxDB v2 is healthy!"),
        Err(e) => println!("  Health check failed: {}", e),
    }

    // Example 9: List measurements
    println!("\n=== Example 9: List Measurements ===");

    match client.list_measurements().await {
        Ok(measurements) => {
            println!("Available measurements:");
            for measurement in measurements.iter().take(10) {
                println!("  - {}", measurement);
            }
        }
        Err(e) => {
            println!("  Failed to list measurements: {}", e);
        }
    }

    println!("\n All v2 examples completed!");

    Ok(())
}
