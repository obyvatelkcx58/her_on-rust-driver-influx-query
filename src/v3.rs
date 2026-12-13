use std::pin::Pin;

use async_trait::async_trait;
use futures::{
    StreamExt,
    stream::{self, Stream},
};
use reqwest::Client;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;

use crate::{
    ClientConfig,
    error::{InfluxDriverError, Result},
    strategy::QueryStrategy,
    types::*,
};

/// InfluxDB v3 strategy using SQL query language (HTTP API, rows as JSON Lines)
#[derive(Clone)]
pub struct InfluxV3Strategy {
    client: Client,
    config: ClientConfig,
    database: String,
}

impl InfluxV3Strategy {
    pub fn new(config: ClientConfig, database: impl Into<String>) -> Result<Self> {
        let client = Client::builder()
            .timeout(std::time::Duration::from_secs(
                config.timeout_seconds.unwrap_or(30),
            ))
            .build()?;

        Ok(Self {
            client,
            config,
            database: database.into(),
        })
    }

    pub fn database(&self) -> &str {
        &self.database
    }

    fn build_url(&self, path: &str) -> Result<String> {
        Ok(format!("{}{}", self.config.url.trim_end_matches('/'), path))
    }

    async fn send_sql_query(&self, sql: &str, format: Option<&str>) -> Result<reqwest::Response> {
        let url = self.build_url("/api/v3/query_sql")?;

        let request_body = SqlQueryRequest {
            query: sql.to_string(),
            database: self.database.clone(),
            format: format.map(str::to_string),
        };

        // `format` of the body chooses the format of the response: InfluxDB 3 refuses
        // `Accept: application/jsonl` (400, invalid mime type).
        let mut request = self.client.post(&url).json(&request_body);

        if let Some(token) = &self.config.token {
            request = request.header("Authorization", format!("Bearer {}", token));
        }

        let response = request.send().await?;

        if !response.status().is_success() {
            let status = response.status();
            let error_text = response
                .text()
                .await
                .unwrap_or_else(|_| "Unknown error".to_string());
            return Err(InfluxDriverError::QueryExecution(format!(
                "SQL query failed with status {}: {}",
                status, error_text
            )));
        }

        Ok(response)
    }

    async fn query_sql(&self, sql: &str) -> Result<Vec<SqlRecord>> {
        let response = self.send_sql_query(sql, None).await?;

        // Parse JSON response
        let json: SqlQueryResponse = response.json().await?;
        Ok(json.into_records())
    }
}

fn has_order_by(sql: &str) -> bool {
    sql.to_ascii_lowercase().contains(" order by ")
}

fn has_limit_or_offset(sql: &str) -> bool {
    let lower = sql.to_ascii_lowercase();
    lower.contains(" limit ") || lower.contains(" offset ")
}

/// InfluxDB 3 writes the `time` column in UTC without an offset (`2026-01-01T00:00:00`): with a `Z`
/// it is RFC 3339 like `_time` of v2, so it deserializes into `DateTime<Utc>` too.
fn utc_time(mut record: SqlRecord) -> SqlRecord {
    if let Some(serde_json::Value::String(time)) = record.get_mut("time")
        && time
            .split_once('T')
            .is_some_and(|(_, clock)| !clock.contains(['Z', '+', '-']))
    {
        time.push('Z');
    }
    record
}

fn append_sql_records_from_value(
    value: serde_json::Value,
    output: &mut Vec<SqlRecord>,
) -> Result<()> {
    match value {
        serde_json::Value::Object(mut map) => {
            if map.len() == 1
                && let Some(data_value) = map.remove("data")
            {
                return append_sql_records_from_value(data_value, output);
            }
            output.push(utc_time(map));
            Ok(())
        }
        serde_json::Value::Array(values) => {
            for value in values {
                match value {
                    serde_json::Value::Object(map) => output.push(utc_time(map)),
                    _ => {
                        return Err(InfluxDriverError::QueryExecution(
                            "Expected SQL rows to be JSON objects".to_string(),
                        ));
                    }
                }
            }
            Ok(())
        }
        serde_json::Value::Null => Ok(()),
        _ => Err(InfluxDriverError::QueryExecution(
            "Expected SQL response to be a JSON object or array".to_string(),
        )),
    }
}

#[async_trait]
impl QueryStrategy for InfluxV3Strategy {
    fn version(&self) -> InfluxVersion {
        InfluxVersion::V3
    }

    async fn execute_raw(
        &self,
        query: &str,
        pagination: Option<PaginationConfig>,
    ) -> Result<Pin<Box<dyn Stream<Item = Result<Vec<u8>>> + Send>>> {
        let config = pagination.clone().unwrap_or_default();
        if config.page_size == 0 {
            return Err(InfluxDriverError::Pagination(
                "page_size must be greater than 0".to_string(),
            ));
        }
        if config.max_pages == Some(0) {
            return Ok(Box::pin(stream::empty::<Result<Vec<u8>>>()));
        }

        if pagination.is_some() {
            let sql = query.trim().trim_end_matches(';');
            if !has_order_by(sql) {
                return Err(InfluxDriverError::Pagination(
                    "Paginated SQL query requires explicit ORDER BY for deterministic ordering"
                        .to_string(),
                ));
            }
            if has_limit_or_offset(sql) {
                return Err(InfluxDriverError::Pagination(
                    "Do not include LIMIT/OFFSET in query when using query_paginated".to_string(),
                ));
            }
        }

        let response = self.send_sql_query(query, Some("jsonl")).await?;
        let mut bytes_stream = response.bytes_stream();

        let (tx, rx) = mpsc::channel(8);
        tokio::spawn(async move {
            let mut line_buffer = Vec::<u8>::new();
            let mut page: Vec<SqlRecord> = Vec::with_capacity(config.page_size);
            let mut pages_emitted = 0usize;
            let max_pages = config.max_pages;

            while let Some(chunk) = bytes_stream.next().await {
                let chunk = match chunk {
                    Ok(chunk) => chunk,
                    Err(err) => {
                        let _ = tx.send(Err(InfluxDriverError::Http(err))).await;
                        return;
                    }
                };

                line_buffer.extend_from_slice(&chunk);

                while let Some(newline_idx) = line_buffer.iter().position(|byte| *byte == b'\n') {
                    let mut line = line_buffer.drain(..=newline_idx).collect::<Vec<u8>>();
                    if line.last() == Some(&b'\n') {
                        line.pop();
                    }
                    if line.last() == Some(&b'\r') {
                        line.pop();
                    }
                    if line.is_empty() {
                        continue;
                    }

                    let value: serde_json::Value = match serde_json::from_slice(&line) {
                        Ok(value) => value,
                        Err(err) => {
                            let _ = tx.send(Err(InfluxDriverError::Json(err))).await;
                            return;
                        }
                    };

                    if let Err(err) = append_sql_records_from_value(value, &mut page) {
                        let _ = tx.send(Err(err)).await;
                        return;
                    }

                    while page.len() >= config.page_size {
                        let page_records = page.drain(..config.page_size).collect::<Vec<_>>();
                        let payload = match serde_json::to_vec(&page_records) {
                            Ok(payload) => payload,
                            Err(err) => {
                                let _ = tx.send(Err(InfluxDriverError::Json(err))).await;
                                return;
                            }
                        };
                        if tx.send(Ok(payload)).await.is_err() {
                            return;
                        }
                        pages_emitted += 1;
                        if max_pages.is_some_and(|max| pages_emitted >= max) {
                            return;
                        }
                    }
                }
            }

            if !line_buffer.is_empty() {
                let line = if line_buffer.last() == Some(&b'\r') {
                    &line_buffer[..line_buffer.len() - 1]
                } else {
                    &line_buffer
                };

                if !line.is_empty() {
                    let value: serde_json::Value = match serde_json::from_slice(line) {
                        Ok(value) => value,
                        Err(err) => {
                            let _ = tx.send(Err(InfluxDriverError::Json(err))).await;
                            return;
                        }
                    };

                    if let Err(err) = append_sql_records_from_value(value, &mut page) {
                        let _ = tx.send(Err(err)).await;
                        return;
                    }
                }
            }

            if !page.is_empty() && max_pages.is_none_or(|max| pages_emitted < max) {
                let payload = match serde_json::to_vec(&page) {
                    Ok(payload) => payload,
                    Err(err) => {
                        let _ = tx.send(Err(InfluxDriverError::Json(err))).await;
                        return;
                    }
                };
                let _ = tx.send(Ok(payload)).await;
            }
        });

        Ok(Box::pin(ReceiverStream::new(rx)))
    }

    async fn execute_typed<T>(
        &self,
        query: &str,
        pagination: Option<PaginationConfig>,
    ) -> Result<Pin<Box<dyn Stream<Item = Result<T>> + Send>>>
    where
        T: DeserializeOwned + Send + 'static,
    {
        let mut raw_stream = self.execute_raw(query, pagination).await?;
        let (tx, rx) = mpsc::channel(32);

        tokio::spawn(async move {
            while let Some(chunk) = raw_stream.next().await {
                let chunk = match chunk {
                    Ok(chunk) => chunk,
                    Err(err) => {
                        let _ = tx.send(Err(err)).await;
                        return;
                    }
                };

                let page_items: Vec<T> = match serde_json::from_slice(&chunk) {
                    Ok(items) => items,
                    Err(err) => {
                        let _ = tx.send(Err(InfluxDriverError::Json(err))).await;
                        return;
                    }
                };

                for item in page_items {
                    if tx.send(Ok(item)).await.is_err() {
                        return;
                    }
                }
            }
        });

        Ok(Box::pin(ReceiverStream::new(rx)))
    }

    async fn get_measurement_schema(&self, measurement: &str) -> Result<Measurement> {
        let sql = format!("SHOW COLUMNS FROM \"{}\"", measurement.replace('"', "\"\""));

        let records = self.query_sql(&sql).await?;

        let mut tags = Vec::new();
        let mut fields = Vec::new();

        for record in &records {
            let (Some(name), Some(type_str)) = (
                record.get("column_name").and_then(|v| v.as_str()),
                record.get("data_type").and_then(|v| v.as_str()),
            ) else {
                continue;
            };

            // InfluxDB 3 stores tags as dictionaries of strings.
            if type_str.starts_with("Dictionary(") {
                tags.push(name.to_string());
                continue;
            }

            let data_type = match type_str {
                "Int8" | "Int16" | "Int32" | "Int64" | "BIGINT" | "INTEGER" => FieldType::Integer,
                "UInt8" | "UInt16" | "UInt32" | "UInt64" => FieldType::UInteger,
                "Float16" | "Float32" | "Float64" | "DOUBLE" | "FLOAT" => FieldType::Float,
                "Boolean" | "BOOLEAN" => FieldType::Boolean,
                t if t.starts_with("Timestamp") || t == "TIMESTAMP" => FieldType::Timestamp,
                _ => FieldType::String,
            };
            fields.push(FieldSchema {
                name: name.to_string(),
                data_type,
            });
        }

        Ok(Measurement {
            name: measurement.to_string(),
            tags,
            fields,
        })
    }

    async fn list_measurements(&self) -> Result<Vec<String>> {
        let sql = "SHOW TABLES";
        let records = self.query_sql(sql).await?;

        // The tables of the data are in the schema `iox`, beside `system` and `information_schema`.
        Ok(records
            .into_iter()
            .filter(|r| r.get("table_schema").and_then(|v| v.as_str()) == Some("iox"))
            .filter_map(|r| {
                r.get("table_name")
                    .and_then(|v| v.as_str().map(String::from))
            })
            .collect())
    }

    async fn health_check(&self) -> Result<()> {
        let url = self.build_url("/health")?;
        let mut request = self.client.get(&url);
        if let Some(token) = &self.config.token {
            request = request.header("Authorization", format!("Bearer {}", token));
        }
        let response = request.send().await?;

        if response.status().is_success() {
            Ok(())
        } else {
            Err(InfluxDriverError::Custom("Health check failed".to_string()))
        }
    }
}

#[derive(Debug, Serialize, Deserialize)]
struct SqlQueryRequest {
    #[serde(rename = "q")]
    query: String,
    #[serde(rename = "db")]
    database: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    format: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(untagged)]
enum SqlQueryResponse {
    Wrapped { data: Vec<SqlRecord> },
    Rows(Vec<SqlRecord>),
}

impl SqlQueryResponse {
    fn into_records(self) -> Vec<SqlRecord> {
        match self {
            SqlQueryResponse::Wrapped { data } => data,
            SqlQueryResponse::Rows(rows) => rows,
        }
    }
}

pub type SqlRecord = serde_json::Map<String, serde_json::Value>;

#[cfg(test)]
mod tests {
    use super::{SqlRecord, append_sql_records_from_value, has_limit_or_offset, has_order_by};

    #[test]
    fn detects_order_by_clause() {
        assert!(has_order_by("SELECT * FROM cpu ORDER BY time ASC"));
        assert!(!has_order_by("SELECT * FROM cpu"));
    }

    #[test]
    fn detects_limit_clause() {
        assert!(has_limit_or_offset("SELECT * FROM cpu LIMIT 10"));
        assert!(has_limit_or_offset("SELECT * FROM cpu OFFSET 20"));
        assert!(!has_limit_or_offset("SELECT * FROM cpu ORDER BY time"));
    }

    #[test]
    fn appends_records_from_wrapped_data_value() {
        let value = serde_json::json!({
            "data": [
                {"time": "2026-01-01T00:00:00Z", "value": 1},
                {"time": "2026-01-01T00:01:00Z", "value": 2}
            ]
        });
        let mut out = Vec::<SqlRecord>::new();

        append_sql_records_from_value(value, &mut out).expect("wrapper should parse");
        assert_eq!(out.len(), 2);
        assert_eq!(out[0].get("value"), Some(&serde_json::json!(1)));
        assert_eq!(out[1].get("value"), Some(&serde_json::json!(2)));
    }

    #[test]
    fn appends_single_object_record() {
        let value = serde_json::json!({
            "time": "2026-01-01T00:00:00Z",
            "value": 7
        });
        let mut out = Vec::<SqlRecord>::new();

        append_sql_records_from_value(value, &mut out).expect("row object should parse");
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].get("value"), Some(&serde_json::json!(7)));
    }

    #[test]
    fn time_without_offset_is_utc() {
        let value = serde_json::json!([
            {"time": "2026-01-01T00:00:00.5", "value": 1},
            {"time": "2026-01-01T00:00:00+02:00", "value": 2}
        ]);
        let mut out = Vec::<SqlRecord>::new();

        append_sql_records_from_value(value, &mut out).expect("rows should parse");
        assert_eq!(
            out[0].get("time"),
            Some(&serde_json::json!("2026-01-01T00:00:00.5Z"))
        );
        assert_eq!(
            out[1].get("time"),
            Some(&serde_json::json!("2026-01-01T00:00:00+02:00"))
        );
    }
}
