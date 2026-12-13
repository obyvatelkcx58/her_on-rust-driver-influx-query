use chrono::{Duration, Utc};
use heron_rust_driver_influx_query::*;
use serde::{Deserialize, Serialize};

#[derive(Debug, Serialize, Deserialize)]
struct TemperatureReading {
    time: chrono::DateTime<chrono::Utc>,
    location: String,
    sensor_id: String,
    temperature: f64,
    humidity: f64,
}

/// The value of the environment variable `key`, `default` when it is not set.
fn env_or(key: &str, default: &str) -> String {
    std::env::var(key).unwrap_or_else(|_| default.to_string())
}

// INFLUX_V3_URL, INFLUX_V3_TOKEN and INFLUX_V3_DATABASE choose the server.
#[tokio::main]
async fn main() -> Result<()> {
    println!("=== InfluxDB v3 (SQL) Examples ===\n");

    // Configure client
    let config = ClientConfig::new(env_or("INFLUX_V3_URL", "http://localhost:8181"))
        .with_token(env_or("INFLUX_V3_TOKEN", "my-super-secret-auth-token"));

    let client = InfluxClient::v3(config, env_or("INFLUX_V3_DATABASE", "my-database"))?;

    // Example 1: Simple SELECT query
    println!("=== Example 1: Simple SELECT ===");

    let query = client
        .sql_query()?
        .measurement("temperature")
        .select_all()
        .time_range(TimeRange::last_hour())
        .build();

    println!("SQL Query:");
    println!("{}\n", query);

    // Example 2: SELECT with filters
    println!("=== Example 2: SELECT with Filters ===");

    let query = client
        .sql_query()?
        .measurement("temperature")
        .select(vec![
            "time".to_string(),
            "location".to_string(),
            "temperature".to_string(),
        ])
        .time_range(TimeRange::last_day())
        .where_eq("location", "room1")
        .where_gt("temperature", "20")
        .build();

    println!("SQL Query:");
    println!("{}\n", query);

    // Example 3: Aggregations
    println!("=== Example 3: Aggregations ===");

    let query = client
        .sql_query()?
        .measurement("temperature")
        .avg("temperature")
        .max("humidity")
        .group_by(vec!["location".to_string()])
        .time_range(TimeRange::last_week())
        .build();

    println!("SQL Query:");
    println!("{}\n", query);

    // Example 4: Aggregation with alias
    println!("=== Example 4: Aggregation with Alias ===");

    let query = client
        .sql_query()?
        .measurement("cpu")
        .aggregate_as(AggregateFunction::Mean, "usage_idle", "avg_idle")
        .aggregate_as(AggregateFunction::Max, "usage_system", "max_system")
        .group_by(vec!["host".to_string()])
        .time_range(TimeRange::last_day())
        .build();

    println!("SQL Query:");
    println!("{}\n", query);

    // Example 5: ORDER BY and LIMIT
    println!("=== Example 5: ORDER BY and LIMIT ===");

    let query = client
        .sql_query()?
        .measurement("temperature")
        .select_all()
        .where_gt("temperature", "25")
        .order_by("temperature", SortDirection::Desc)
        .limit(10)
        .build();

    println!("SQL Query:");
    println!("{}\n", query);

    // Example 6: Execute query with streaming
    println!("=== Example 6: Streaming Query ===");

    let simple_query = client
        .sql_query()?
        .measurement("temperature")
        .select_all()
        .time_range(TimeRange::relative("-10m"))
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
            println!("   Make sure InfluxDB v3 is running at INFLUX_V3_URL\n");
        }
    }

    // Example 7: Pagination
    println!("=== Example 7: Pagination ===");

    let pagination = PaginationConfig::new(50).with_max_pages(10);

    let query = client
        .sql_query()?
        .measurement("temperature")
        .select_all()
        .time_range(TimeRange::last_day())
        .order_by("time", SortDirection::Asc)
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
            println!("Paginated query returned {} items", total);
            println!("(using page size: 50, max pages: 10)\n");
        }
        Err(e) => {
            println!("  Pagination failed: {}\n", e);
        }
    }

    // Example 8: Typed measurement
    println!("=== Example 8: Typed Measurement ===");

    let temp_source = client.measurement::<TemperatureReading>("temperature");

    let query = temp_source
        .sql_query()?
        .select_all()
        .time_range(TimeRange::last_hour())
        .where_eq("location", "room1")
        .limit(5)
        .build();

    match temp_source.execute_collect(&query).await {
        Ok(readings) => {
            println!(" Got {} temperature readings", readings.len());
            for (i, reading) in readings.iter().take(3).enumerate() {
                println!(
                    "   Reading {}: location={}, temp={:.1}°C, humidity={:.1}%",
                    i + 1,
                    reading.location,
                    reading.temperature,
                    reading.humidity
                );
            }
        }
        Err(e) => {
            println!("  Query failed: {}", e);
        }
    }

    // Example 9: Complex query with multiple conditions
    println!("\n=== Example 9: Complex Query ===");

    let query = client
        .sql_query()?
        .measurement("temperature")
        .avg("temperature")
        .count("*")
        .group_by(vec!["location".to_string(), "sensor_id".to_string()])
        .time_range(TimeRange::absolute(
            Utc::now() - Duration::days(7),
            Utc::now(),
        ))
        .where_gt("temperature", "15")
        .where_lt("temperature", "30")
        .order_by("location", SortDirection::Asc)
        .limit(100)
        .build();

    println!("Complex SQL Query:");
    println!("{}\n", query);

    // Example 10: Health check
    println!("=== Example 10: Health Check ===");

    match client.health_check().await {
        Ok(_) => println!(" InfluxDB v3 is healthy!"),
        Err(e) => println!("  Health check failed: {}", e),
    }

    // Example 11: List tables
    println!("\n=== Example 11: List Tables ===");

    match client.list_measurements().await {
        Ok(tables) => {
            println!("Available tables:");
            for table in tables.iter().take(10) {
                println!("  - {}", table);
            }
        }
        Err(e) => {
            println!("  Failed to list tables: {}", e);
        }
    }

    // Example 12: Get table schema
    println!("\n=== Example 12: Get Table Schema ===");

    match client.get_measurement_schema("temperature").await {
        Ok(schema) => {
            println!("Schema for 'temperature':");
            println!("  Fields:");
            for field in &schema.fields {
                println!("    - {} ({:?})", field.name, field.data_type);
            }
        }
        Err(e) => {
            println!("  Failed to get schema: {}", e);
        }
    }

    println!("\n All v3 examples completed!");

    Ok(())
}
