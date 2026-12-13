//! The annotated CSV of Flux, parsed as the response arrives: a table of the response is its `#datatype` annotation,
//! its header row and its rows. Quoted values may hold commas, quotes and line breaks.

use std::sync::Arc;

use csv_core::{ReadRecordResult, Reader};
use serde_json::{Map, Number, Value};

use crate::error::{InfluxDriverError, Result};

/// A column of a table: its name and its type of the annotation `#datatype` (`double`, `long`, `string`, ...).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct FluxColumn {
    pub name: String,
    pub datatype: String,
}

/// A row of a table: the columns of the table and the values of the row as the CSV has them.
#[derive(Debug, Clone)]
pub(crate) struct FluxRow {
    pub columns: Arc<[FluxColumn]>,
    pub values: Vec<String>,
}

impl FluxRow {
    pub fn column(&self, name: &str) -> Option<&FluxColumn> {
        self.columns.iter().find(|column| column.name == name)
    }

    pub fn value(&self, name: &str) -> Option<&str> {
        let index = self.columns.iter().position(|column| column.name == name)?;
        self.values.get(index).map(String::as_str)
    }

    /// The row as JSON: each value of the type of its column, without the first column of the CSV, the one of the
    /// annotations.
    pub fn into_record(self) -> Map<String, Value> {
        self.columns
            .iter()
            .zip(self.values)
            .filter(|(column, _)| !column.name.is_empty())
            .map(|(column, value)| (column.name.clone(), typed_value(&column.datatype, value)))
            .collect()
    }
}

/// `value` of the type `datatype` as JSON: numbers and booleans typed; an empty value is `null`, except of a string.
fn typed_value(datatype: &str, value: String) -> Value {
    if value.is_empty() && datatype != "string" {
        return Value::Null;
    }

    let typed = match datatype {
        "double" => value
            .parse::<f64>()
            .ok()
            .and_then(Number::from_f64)
            .map(Value::Number),
        "long" => value.parse::<i64>().ok().map(Value::from),
        "unsignedLong" => value.parse::<u64>().ok().map(Value::from),
        "boolean" => value.parse::<bool>().ok().map(Value::Bool),
        _ => None,
    };
    // NaN and the infinities of a double stay strings: JSON has no number for them.
    typed.unwrap_or(Value::String(value))
}

/// `field` with its line breaks as they were: the server writes them as the `\r\n` of the lines of its CSV, as
/// `encoding/csv` of Go does.
fn line_breaks(field: &str) -> String {
    if field.contains('\r') {
        field.replace("\r\n", "\n")
    } else {
        field.to_string()
    }
}

/// The parser of a response, fed chunk after chunk.
pub(crate) struct FluxCsvParser {
    reader: Reader,
    output: Vec<u8>,
    ends: Vec<usize>,
    output_len: usize,
    ends_len: usize,
    /// `#datatype` of the next header row
    datatypes: Option<Vec<String>>,
    /// The columns of the current table, from its header row
    columns: Option<Arc<[FluxColumn]>>,
}

impl FluxCsvParser {
    pub fn new() -> Self {
        Self {
            reader: Reader::new(),
            output: vec![0; 1024],
            ends: vec![0; 32],
            output_len: 0,
            ends_len: 0,
            datatypes: None,
            columns: None,
        }
    }

    /// Parses `chunk`, the next bytes of the response, its rows into `rows`.
    pub fn feed(&mut self, chunk: &[u8], rows: &mut Vec<FluxRow>) -> Result<()> {
        // An empty input is the end of the CSV to csv-core.
        if chunk.is_empty() {
            return Ok(());
        }
        self.read(chunk, rows)
    }

    /// Parses the end of the response, the last row with no line break after it.
    pub fn finish(&mut self, rows: &mut Vec<FluxRow>) -> Result<()> {
        self.read(&[], rows)
    }

    fn read(&mut self, mut input: &[u8], rows: &mut Vec<FluxRow>) -> Result<()> {
        loop {
            let (result, read, written, ended) = self.reader.read_record(
                input,
                &mut self.output[self.output_len..],
                &mut self.ends[self.ends_len..],
            );
            input = &input[read..];
            self.output_len += written;
            self.ends_len += ended;

            match result {
                ReadRecordResult::InputEmpty | ReadRecordResult::End => return Ok(()),
                ReadRecordResult::OutputFull => self.output.resize(self.output.len() * 2, 0),
                ReadRecordResult::OutputEndsFull => self.ends.resize(self.ends.len() * 2, 0),
                ReadRecordResult::Record => {
                    let fields = self.fields()?;
                    self.output_len = 0;
                    self.ends_len = 0;
                    self.record(fields, rows)?;
                }
            }
        }
    }

    fn fields(&self) -> Result<Vec<String>> {
        let mut start = 0;
        self.ends[..self.ends_len]
            .iter()
            .map(|&end| {
                let field = std::str::from_utf8(&self.output[start..end]);
                start = end;
                field.map(line_breaks).map_err(|err| {
                    InfluxDriverError::QueryExecution(format!(
                        "Flux CSV response is not valid UTF-8: {}",
                        err
                    ))
                })
            })
            .collect()
    }

    fn record(&mut self, fields: Vec<String>, rows: &mut Vec<FluxRow>) -> Result<()> {
        // Annotations come before the header row of the tables they describe; csv-core skips the blank lines between
        // the tables.
        if fields.first().is_some_and(|first| first.starts_with('#')) {
            if fields[0] == "#datatype" {
                self.datatypes = Some(fields);
            }
            self.columns = None;
            return Ok(());
        }

        let Some(columns) = &self.columns else {
            // A table without annotations has strings only.
            let datatypes = self.datatypes.take().unwrap_or_default();
            let columns: Vec<FluxColumn> = fields
                .into_iter()
                .enumerate()
                .map(|(index, name)| FluxColumn {
                    datatype: match index {
                        0 => String::new(),
                        _ => datatypes
                            .get(index)
                            .cloned()
                            .unwrap_or_else(|| "string".to_string()),
                    },
                    name,
                })
                .collect();
            self.columns = Some(columns.into());
            return Ok(());
        };

        // Flux reports an error that happens once the response has started as a table of its own.
        if columns.len() == 3 && columns[1].name == "error" && columns[2].name == "reference" {
            return Err(InfluxDriverError::QueryExecution(
                fields.get(1).cloned().unwrap_or_default(),
            ));
        }

        // A row of other columns than its table is a broken or cut response, never a row to read.
        if fields.len() != columns.len() {
            return Err(InfluxDriverError::QueryExecution(format!(
                "Flux CSV row of {} values in a table of {} columns",
                fields.len(),
                columns.len()
            )));
        }

        rows.push(FluxRow {
            columns: Arc::clone(columns),
            values: fields,
        });
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const RESPONSE: &str = "#datatype,string,long,dateTime:RFC3339,double,long,unsignedLong,boolean,string,string\r\n\
        ,result,table,_time,usage,count,ucount,ok,note,host\r\n\
        ,_result,0,2026-01-01T00:00:00Z,50.5,3,7,true,\"a, \"\"quoted\"\"\r\nnote\",server1\r\n\
        ,_result,0,2026-01-01T00:00:01Z,,,,,,server1\r\n\
        \r\n\
        #datatype,string,long,string,string\r\n\
        ,result,table,_value,location\r\n\
        ,_result,1,cpu,room1\r\n\
        \r\n";

    fn parse(chunks: &[&[u8]]) -> Result<Vec<FluxRow>> {
        let mut parser = FluxCsvParser::new();
        let mut rows = Vec::new();
        for chunk in chunks {
            parser.feed(chunk, &mut rows)?;
        }
        parser.finish(&mut rows)?;
        Ok(rows)
    }

    #[test]
    fn values_are_of_the_types_of_their_columns() {
        let rows = parse(&[RESPONSE.as_bytes()]).expect("response should parse");
        assert_eq!(rows.len(), 3);

        let first = rows[0].clone().into_record();
        assert_eq!(first["usage"], serde_json::json!(50.5));
        assert_eq!(first["count"], serde_json::json!(3));
        assert_eq!(first["ucount"], serde_json::json!(7u64));
        assert_eq!(first["ok"], serde_json::json!(true));
        assert_eq!(first["note"], serde_json::json!("a, \"quoted\"\nnote"));
        assert_eq!(first["_time"], serde_json::json!("2026-01-01T00:00:00Z"));
        assert_eq!(first["table"], serde_json::json!(0));
        assert!(!first.contains_key(""));

        let second = rows[1].clone().into_record();
        assert_eq!(second["usage"], Value::Null);
        assert_eq!(second["ok"], Value::Null);
        assert_eq!(second["note"], serde_json::json!(""));

        let third = rows[2].clone().into_record();
        assert_eq!(third["_value"], serde_json::json!("cpu"));
        assert_eq!(third["location"], serde_json::json!("room1"));
        assert_eq!(
            rows[2].column("_value").map(|c| c.datatype.as_str()),
            Some("string")
        );
    }

    #[test]
    fn chunks_split_anywhere() {
        let whole = parse(&[RESPONSE.as_bytes()]).expect("response should parse");
        let bytes = RESPONSE.as_bytes();

        for split in 1..bytes.len() {
            let rows = parse(&[&bytes[..split], &bytes[split..]]).expect("chunks should parse");
            let records: Vec<_> = rows.into_iter().map(FluxRow::into_record).collect();
            let expected: Vec<_> = whole.iter().cloned().map(FluxRow::into_record).collect();
            assert_eq!(records, expected, "split at {split}");
        }

        let byte_by_byte: Vec<&[u8]> = bytes.chunks(1).collect();
        assert_eq!(parse(&byte_by_byte).expect("bytes should parse").len(), 3);
    }

    #[test]
    fn last_row_without_line_break() {
        let rows =
            parse(&[b"#datatype,string,double\n,result,_value\n,_result,1.5"]).expect("parse");
        assert_eq!(
            rows[0].clone().into_record()["_value"],
            serde_json::json!(1.5)
        );
    }

    #[test]
    fn table_without_annotations_is_of_strings() {
        let rows = parse(&[b",result,table,_value\r\n,_result,0,1.5\r\n"]).expect("parse");
        assert_eq!(rows[0].value("_value"), Some("1.5"));
        assert_eq!(
            rows[0].clone().into_record()["_value"],
            serde_json::json!("1.5")
        );
    }

    #[test]
    fn non_finite_double_stays_a_string() {
        let rows =
            parse(&[b"#datatype,string,double\n,result,_value\n,_result,+Inf\n"]).expect("parse");
        assert_eq!(
            rows[0].clone().into_record()["_value"],
            serde_json::json!("+Inf")
        );
    }

    #[test]
    fn cut_row_is_an_error() {
        let err = parse(&[
            b"#datatype,string,long,double\n,result,table,_value\n,_result,0,1.5\n,_result,0",
        ])
        .expect_err("a cut row");
        assert!(
            matches!(err, InfluxDriverError::QueryExecution(_)),
            "{err:?}"
        );
    }

    #[test]
    fn error_table_is_an_error() {
        let response = "#datatype,string,string\r\n#group,true,true\r\n#default,,\r\n\
                        ,error,reference\r\n,\"failed to evaluate map function\",897\r\n";
        let err = parse(&[response.as_bytes()]).expect_err("an error table");
        assert!(
            matches!(err, InfluxDriverError::QueryExecution(ref message) if message == "failed to evaluate map function"),
            "{err:?}"
        );
    }
}
