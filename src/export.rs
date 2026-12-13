//! Rows of a query as CSV.

use std::{collections::HashSet, io::Write};

use serde_json::{Map, Value};

use crate::error::Result;

/// Writes `rows` to `writer` as CSV: a header row of their columns, those of the first row and then any other in
/// the order they come, and a line per row. A missing value and `null` are empty, a string is itself and any other
/// value its JSON. No rows, nothing written.
pub fn write_csv<W: Write>(rows: &[Map<String, Value>], writer: W) -> Result<()> {
    let mut seen = HashSet::new();
    let columns: Vec<&str> = rows
        .iter()
        .flat_map(|row| row.keys())
        .map(String::as_str)
        .filter(|column| seen.insert(*column))
        .collect();
    if columns.is_empty() {
        return Ok(());
    }

    let mut csv = csv::Writer::from_writer(writer);
    csv.write_record(&columns).map_err(std::io::Error::from)?;
    for row in rows {
        let values = columns.iter().map(|column| match row.get(*column) {
            None | Some(Value::Null) => String::new(),
            Some(Value::String(text)) => text.clone(),
            Some(value) => value.to_string(),
        });
        csv.write_record(values).map_err(std::io::Error::from)?;
    }
    csv.flush()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn rows(values: Value) -> Vec<Map<String, Value>> {
        serde_json::from_value(values).expect("rows")
    }

    fn csv_of(rows: &[Map<String, Value>]) -> String {
        let mut output = Vec::new();
        write_csv(rows, &mut output).expect("csv");
        String::from_utf8(output).expect("utf-8")
    }

    #[test]
    fn values_and_columns() {
        let rows = rows(json!([
            {"host": "a", "usage": 1.5, "ok": true, "note": "x, \"y\"\nz"},
            {"host": "b", "usage": null, "count": 3},
        ]));

        assert_eq!(
            csv_of(&rows),
            "host,note,ok,usage,count\n\
             a,\"x, \"\"y\"\"\nz\",true,1.5,\n\
             b,,,,3\n"
        );
    }

    #[test]
    fn no_rows_no_header() {
        assert_eq!(csv_of(&[]), "");
    }
}
