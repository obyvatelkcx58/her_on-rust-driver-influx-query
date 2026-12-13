use std::{
    collections::{BTreeMap, BTreeSet},
    pin::Pin,
};

use async_trait::async_trait;
use futures::{
    StreamExt,
    stream::{self, Stream},
};
use reqwest::Client;
use serde::de::DeserializeOwned;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;

use crate::{
    ClientConfig,
    error::{InfluxDriverError, Result},
    flux::flux_string,
    flux_csv::{FluxCsvParser, FluxRow},
    strategy::QueryStrategy,
    types::*,
};

const PAGINATION_SORT_COLUMN: &str = "__lib_internal_pagination_sort_key";

/// InfluxDB v2 strategy using Flux query language
#[derive(Clone)]
pub struct InfluxV2Strategy {
    client: Client,
    config: ClientConfig,
    bucket: String,
}

impl InfluxV2Strategy {
    pub fn new(config: ClientConfig, bucket: impl Into<String>) -> Result<Self> {
        let client = Client::builder()
            .timeout(std::time::Duration::from_secs(
                config.timeout_seconds.unwrap_or(30),
            ))
            .build()?;

        Ok(Self {
            client,
            config,
            bucket: bucket.into(),
        })
    }

    pub fn bucket(&self) -> &str {
        &self.bucket
    }

    fn build_url(&self, path: &str) -> Result<String> {
        Ok(format!("{}{}", self.config.url.trim_end_matches('/'), path))
    }

    async fn send_flux_query(&self, flux: &str) -> Result<reqwest::Response> {
        // The organization is a query parameter of /api/v2/query: the server ignores it in the body.
        let mut url = url::Url::parse(&self.build_url("/api/v2/query")?)?;
        if let Some(org) = &self.config.org {
            url.query_pairs_mut().append_pair("org", org);
        }

        // The annotation `#datatype` gives the type of each column.
        let request_body = serde_json::json!({
            "query": flux,
            "type": "flux",
            "dialect": { "annotations": ["datatype"] },
        });

        let mut request = self.client.post(url).json(&request_body);

        if let Some(token) = &self.config.token {
            request = request.header("Authorization", format!("Token {}", token));
        }

        let response = request.send().await?;

        if !response.status().is_success() {
            let status = response.status();
            let error_text = response
                .text()
                .await
                .unwrap_or_else(|_| "Unknown error".to_string());
            return Err(InfluxDriverError::QueryExecution(format!(
                "Query failed with status {}: {}",
                status, error_text
            )));
        }

        Ok(response)
    }

    async fn query_flux(&self, flux: &str) -> Result<Vec<FluxRow>> {
        let body = self.send_flux_query(flux).await?.bytes().await?;

        let mut parser = FluxCsvParser::new();
        let mut rows = Vec::new();
        parser.feed(&body, &mut rows)?;
        parser.finish(&mut rows)?;
        Ok(rows)
    }
}

/// `query` sorted on all of its rows, for pages that do not overlap, unless it sorts them itself.
fn with_pagination_sort(query: &str) -> String {
    if flux_has_sort_step(query) {
        return query.to_string();
    }

    let base_query = query.trim().trim_end_matches(';');
    format!(
        r#"{base_query}
  |> map(fn: (r) => ({{
      r with {sort_column}: (
          (if exists r._time then string(v: r._time) else "") + "|" +
          (if exists r._measurement then string(v: r._measurement) else "") + "|" +
          (if exists r._field then string(v: r._field) else "") + "|" +
          (if exists r._value then string(v: r._value) else "")
      )
  }}))
  |> sort(columns: ["{sort_column}"])
  |> drop(columns: ["{sort_column}"])"#,
        base_query = base_query,
        sort_column = PAGINATION_SORT_COLUMN,
    )
}

fn flux_has_sort_step(query: &str) -> bool {
    query.to_ascii_lowercase().contains("|> sort(")
}

/// Sends `page` as a JSON array and empties it; false when the stream ends there.
async fn send_page(tx: &mpsc::Sender<Result<Vec<u8>>>, page: &mut Vec<FluxRecord>) -> bool {
    match serde_json::to_vec(page) {
        Ok(payload) => {
            page.clear();
            tx.send(Ok(payload)).await.is_ok()
        }
        Err(err) => {
            let _ = tx.send(Err(InfluxDriverError::Json(err))).await;
            false
        }
    }
}

/// The type of a field from the `#datatype` of its `_value`.
fn field_type(datatype: &str) -> FieldType {
    match datatype {
        "double" => FieldType::Float,
        "long" => FieldType::Integer,
        "unsignedLong" => FieldType::UInteger,
        "boolean" => FieldType::Boolean,
        datatype if datatype.starts_with("dateTime") => FieldType::Timestamp,
        _ => FieldType::String,
    }
}

#[async_trait]
impl QueryStrategy for InfluxV2Strategy {
    fn version(&self) -> InfluxVersion {
        InfluxVersion::V2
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

        let query = match pagination {
            Some(_) => with_pagination_sort(query),
            None => query.to_string(),
        };
        let response = self.send_flux_query(&query).await?;
        let mut bytes_stream = response.bytes_stream();

        let (tx, rx) = mpsc::channel(8);
        tokio::spawn(async move {
            let mut parser = FluxCsvParser::new();
            let mut rows = Vec::new();
            let mut page: Vec<FluxRecord> = Vec::with_capacity(config.page_size);
            let mut pages_emitted = 0usize;

            loop {
                let ended = match bytes_stream.next().await {
                    Some(Ok(bytes)) => parser.feed(&bytes, &mut rows).map(|()| false),
                    Some(Err(err)) => Err(InfluxDriverError::Http(err)),
                    None => parser.finish(&mut rows).map(|()| true),
                };
                let ended = match ended {
                    Ok(ended) => ended,
                    Err(err) => {
                        let _ = tx.send(Err(err)).await;
                        return;
                    }
                };

                for row in rows.drain(..) {
                    page.push(row.into_record());
                    if page.len() == config.page_size {
                        if !send_page(&tx, &mut page).await {
                            return;
                        }
                        pages_emitted += 1;
                        if config.max_pages.is_some_and(|max| pages_emitted >= max) {
                            return;
                        }
                    }
                }

                if ended {
                    break;
                }
            }

            if !page.is_empty() {
                send_page(&tx, &mut page).await;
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

    /// The tags and the fields of `measurement` from the last point of each of its series, of all time.
    async fn get_measurement_schema(&self, measurement: &str) -> Result<Measurement> {
        let flux = format!(
            r#"from(bucket: {bucket})
  |> range(start: 0)
  |> filter(fn: (r) => r._measurement == {measurement})
  |> last()"#,
            bucket = flux_string(&self.bucket),
            measurement = flux_string(measurement),
        );
        let rows = self.query_flux(&flux).await?;

        // The columns of a series are its tags, besides those of Flux (`_time`, `_value`, `result`, ...).
        let mut tags = BTreeSet::new();
        let mut fields = BTreeMap::new();
        for row in &rows {
            tags.extend(
                row.columns
                    .iter()
                    .map(|column| column.name.as_str())
                    .filter(|name| {
                        !name.is_empty()
                            && !name.starts_with('_')
                            && *name != "result"
                            && *name != "table"
                    })
                    .map(str::to_string),
            );
            if let (Some(field), Some(value)) = (row.value("_field"), row.column("_value")) {
                fields.insert(field.to_string(), field_type(&value.datatype));
            }
        }

        Ok(Measurement {
            name: measurement.to_string(),
            tags: tags.into_iter().collect(),
            fields: fields
                .into_iter()
                .map(|(name, data_type)| FieldSchema { name, data_type })
                .collect(),
        })
    }

    async fn list_measurements(&self) -> Result<Vec<String>> {
        let flux = format!(
            r#"import "influxdata/influxdb/schema"
schema.measurements(bucket: {}, start: 0)"#,
            flux_string(&self.bucket)
        );

        let rows = self.query_flux(&flux).await?;

        Ok(rows
            .iter()
            .filter_map(|row| row.value("_value"))
            .map(str::to_string)
            .collect())
    }

    async fn health_check(&self) -> Result<()> {
        let url = self.build_url("/health")?;
        let response = self.client.get(&url).send().await?;

        if response.status().is_success() {
            Ok(())
        } else {
            Err(InfluxDriverError::Custom("Health check failed".to_string()))
        }
    }
}

/// A row of Flux: each value of the type of its column (`double` a number, `boolean` a boolean, `dateTime` a
/// string of RFC 3339, ...).
pub type FluxRecord = serde_json::Map<String, serde_json::Value>;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn detects_flux_sort_step() {
        assert!(flux_has_sort_step(
            r#"from(bucket: "b")
  |> range(start: -1h)
  |> sort(columns: ["_time"])"#
        ));
        assert!(!flux_has_sort_step(
            r#"from(bucket: "b") |> range(start: -1h)"#
        ));
    }

    #[test]
    fn pagination_query_gets_internal_sort_when_missing() {
        let query = with_pagination_sort(r#"from(bucket: "b") |> range(start: -1h)"#);

        assert!(query.contains("|> sort(columns: [\"__lib_internal_pagination_sort_key\"])"));
        assert!(query.contains("|> drop(columns: [\"__lib_internal_pagination_sort_key\"])"));
    }

    #[test]
    fn pagination_query_keeps_existing_sort() {
        let input = r#"from(bucket: "b") |> range(start: -1h) |> sort(columns: ["_time"])"#;
        assert_eq!(with_pagination_sort(input), input);
    }

    #[test]
    fn field_types_of_datatypes() {
        assert_eq!(field_type("double"), FieldType::Float);
        assert_eq!(field_type("long"), FieldType::Integer);
        assert_eq!(field_type("unsignedLong"), FieldType::UInteger);
        assert_eq!(field_type("boolean"), FieldType::Boolean);
        assert_eq!(field_type("string"), FieldType::String);
        assert_eq!(field_type("dateTime:RFC3339"), FieldType::Timestamp);
    }
}
