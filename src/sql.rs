use crate::{QueryBuilder, types::*};

/// SQL query builder for InfluxDB v3
#[derive(Debug, Clone)]
pub struct SqlQueryBuilder {
    table: Option<String>,
    columns: Vec<String>,
    time_range: Option<TimeRange>,
    filters: Vec<SqlFilter>,
    group_by: Vec<String>,
    aggregations: Vec<SqlAggregation>,
    order_by: Vec<(String, SortDirection)>,
    limit: Option<usize>,
    offset: Option<usize>,
    window: Option<Window>,
}

#[derive(Debug, Clone)]
pub struct SqlFilter {
    pub field: String,
    pub op: FilterOp,
    pub value: String,
}

#[derive(Debug, Clone)]
pub struct SqlAggregation {
    pub function: AggregateFunction,
    pub column: String,
    pub alias: Option<String>,
}

impl SqlQueryBuilder {
    pub fn new() -> Self {
        Self {
            table: None,
            columns: Vec::new(),
            time_range: None,
            filters: Vec::new(),
            group_by: Vec::new(),
            aggregations: Vec::new(),
            order_by: Vec::new(),
            limit: None,
            offset: None,
            window: None,
        }
    }

    pub fn select(mut self, columns: Vec<String>) -> Self {
        self.columns = columns;
        self
    }

    pub fn select_all(mut self) -> Self {
        self.columns = vec!["*".to_string()];
        self
    }

    pub fn filter(
        mut self,
        field: impl Into<String>,
        op: FilterOp,
        value: impl Into<String>,
    ) -> Self {
        self.filters.push(SqlFilter {
            field: field.into(),
            op,
            value: value.into(),
        });
        self
    }

    pub fn where_eq(self, field: impl Into<String>, value: impl Into<String>) -> Self {
        self.filter(field, FilterOp::Equal, value)
    }

    pub fn where_gt(self, field: impl Into<String>, value: impl Into<String>) -> Self {
        self.filter(field, FilterOp::GreaterThan, value)
    }

    pub fn where_lt(self, field: impl Into<String>, value: impl Into<String>) -> Self {
        self.filter(field, FilterOp::LessThan, value)
    }

    pub fn aggregate(mut self, function: AggregateFunction, column: impl Into<String>) -> Self {
        self.aggregations.push(SqlAggregation {
            function,
            column: column.into(),
            alias: None,
        });
        self
    }

    pub fn aggregate_as(
        mut self,
        function: AggregateFunction,
        column: impl Into<String>,
        alias: impl Into<String>,
    ) -> Self {
        self.aggregations.push(SqlAggregation {
            function,
            column: column.into(),
            alias: Some(alias.into()),
        });
        self
    }

    pub fn count(self, column: impl Into<String>) -> Self {
        self.aggregate(AggregateFunction::Count, column)
    }

    pub fn count_as(self, column: impl Into<String>, alias: impl Into<String>) -> Self {
        self.aggregate_as(AggregateFunction::Count, column, alias)
    }

    pub fn sum(self, column: impl Into<String>) -> Self {
        self.aggregate(AggregateFunction::Sum, column)
    }

    pub fn avg(self, column: impl Into<String>) -> Self {
        self.aggregate(AggregateFunction::Mean, column)
    }

    pub fn min(self, column: impl Into<String>) -> Self {
        self.aggregate(AggregateFunction::Min, column)
    }

    pub fn max(self, column: impl Into<String>) -> Self {
        self.aggregate(AggregateFunction::Max, column)
    }

    pub fn group_by(mut self, columns: Vec<String>) -> Self {
        self.group_by = columns;
        self
    }

    pub fn order_by(mut self, column: impl Into<String>, direction: SortDirection) -> Self {
        self.order_by.push((column.into(), direction));
        self
    }

    pub fn limit(mut self, limit: usize) -> Self {
        self.limit = Some(limit);
        self
    }

    pub fn offset(mut self, offset: usize) -> Self {
        self.offset = Some(offset);
        self
    }

    /// Aggregates per window of time: `DATE_BIN` of `time` by `window.every`, the first column, named `time`, that
    /// the rows are grouped and, unless `order_by` says otherwise, ordered by. `window.offset` moves the windows,
    /// `window.period` is of Flux only. A query without aggregations has no windows.
    pub fn window_aggregate(mut self, window: Window) -> Self {
        self.window = Some(window);
        self
    }

    /// The window of a row, when the query aggregates per window
    fn window_bin(&self) -> Option<String> {
        let window = self
            .window
            .as_ref()
            .filter(|_| !self.aggregations.is_empty())?;
        let every = sql_interval(&window.every).unwrap_or_else(|| window.every.clone());
        let origin = match &window.offset {
            Some(offset) => {
                let (sign, magnitude) = split_sign(offset);
                let interval = sql_interval(magnitude).unwrap_or_else(|| magnitude.to_string());
                format!(
                    ", TIMESTAMP '1970-01-01T00:00:00Z' {} INTERVAL '{}'",
                    sign, interval
                )
            }
            None => String::new(),
        };
        Some(format!("DATE_BIN(INTERVAL '{}', time{})", every, origin))
    }

    fn build_select_clause(&self) -> String {
        if self.aggregations.is_empty() {
            if self.columns.is_empty() {
                "*".to_string()
            } else {
                self.columns.join(", ")
            }
        } else {
            let mut parts: Vec<String> = self
                .window_bin()
                .iter()
                .map(|window| format!("{} AS time", window))
                .collect();

            // Add non-aggregated columns from group by
            for col in &self.group_by {
                if !self.columns.is_empty() && !self.columns.contains(col) {
                    continue;
                }
                parts.push(col.clone());
            }

            // Add aggregations
            for agg in &self.aggregations {
                let func = match agg.function {
                    AggregateFunction::Mean => "AVG",
                    AggregateFunction::Median => "MEDIAN",
                    AggregateFunction::Sum => "SUM",
                    AggregateFunction::Count => "COUNT",
                    AggregateFunction::Min => "MIN",
                    AggregateFunction::Max => "MAX",
                    AggregateFunction::First => "FIRST",
                    AggregateFunction::Last => "LAST",
                    AggregateFunction::StdDev => "STDDEV",
                    AggregateFunction::Percentile => "PERCENTILE",
                };

                let agg_str = if let Some(alias) = &agg.alias {
                    format!("{}({}) AS {}", func, agg.column, alias)
                } else {
                    format!("{}({})", func, agg.column)
                };
                parts.push(agg_str);
            }

            parts.join(", ")
        }
    }

    fn build_where_clause(&self) -> Option<String> {
        let mut conditions = Vec::new();

        // Time range filter
        if let Some(range) = &self.time_range {
            match &range.start {
                TimeRangeBound::Absolute(dt) => {
                    conditions.push(format!("time >= '{}'", dt.to_rfc3339()));
                }
                TimeRangeBound::Relative(dur) => {
                    conditions.push(format!("time >= {}", relative_time(dur)));
                }
                TimeRangeBound::Now => {}
            }

            match &range.stop {
                TimeRangeBound::Absolute(dt) => {
                    conditions.push(format!("time <= '{}'", dt.to_rfc3339()));
                }
                TimeRangeBound::Relative(dur) => {
                    conditions.push(format!("time <= {}", relative_time(dur)));
                }
                TimeRangeBound::Now => {
                    conditions.push("time <= now()".to_string());
                }
            }
        }

        // Custom filters
        for filter in &self.filters {
            let value = if filter.value.parse::<f64>().is_ok() {
                filter.value.clone()
            } else {
                format!("'{}'", filter.value.replace('\'', "''"))
            };

            conditions.push(format!("{} {} {}", filter.field, filter.op.as_sql(), value));
        }

        if conditions.is_empty() {
            None
        } else {
            Some(conditions.join(" AND "))
        }
    }
}

/// A time relative to `now()` in SQL, from a duration of Flux (`-1h`, `-30m`, `-1h30m`, `-1mo`).
///
/// A duration that is not of Flux is appended to `now()` as it is (`- INTERVAL '1 hour'`).
fn relative_time(duration: &str) -> String {
    let (sign, magnitude) = split_sign(duration);
    match sql_interval(magnitude) {
        Some(interval) => format!("now() {} INTERVAL '{}'", sign, interval),
        None => format!("now() {}", duration.trim()),
    }
}

/// The sign of a duration of Flux and its magnitude: `("-", "1h")` of `-1h`, `("+", "1h")` of `1h` and `+1h`.
fn split_sign(duration: &str) -> (&'static str, &str) {
    let duration = duration.trim();
    match duration.strip_prefix('-') {
        Some(magnitude) => ("-", magnitude),
        None => ("+", duration.strip_prefix('+').unwrap_or(duration)),
    }
}

/// `1h30m` as `1 hours 30 minutes`: the SQL of InfluxDB 3 knows neither `mo` nor compound durations.
fn sql_interval(duration: &str) -> Option<String> {
    let mut parts = Vec::new();
    let mut rest = duration;

    while !rest.is_empty() {
        let digits = rest
            .find(|c: char| !c.is_ascii_digit())
            .unwrap_or(rest.len());
        if digits == 0 {
            return None;
        }
        let (amount, tail) = rest.split_at(digits);
        let unit_len = tail
            .find(|c: char| c.is_ascii_digit())
            .unwrap_or(tail.len());
        let (unit, tail) = tail.split_at(unit_len);

        let unit = match unit {
            "ns" => "nanoseconds",
            "us" | "µs" => "microseconds",
            "ms" => "milliseconds",
            "s" => "seconds",
            "m" => "minutes",
            "h" => "hours",
            "d" => "days",
            "w" => "weeks",
            "mo" => "months",
            "y" => "years",
            _ => return None,
        };
        parts.push(format!("{} {}", amount, unit));
        rest = tail;
    }

    (!parts.is_empty()).then(|| parts.join(" "))
}

impl Default for SqlQueryBuilder {
    fn default() -> Self {
        Self::new()
    }
}

impl QueryBuilder for SqlQueryBuilder {
    type Output = String;

    fn measurement(mut self, name: impl Into<String>) -> Self {
        self.table = Some(name.into());
        self
    }

    fn time_range(mut self, range: TimeRange) -> Self {
        self.time_range = Some(range);
        self
    }

    fn build(self) -> String {
        let mut query = String::from("SELECT ");

        // SELECT clause
        query.push_str(&self.build_select_clause());

        // FROM clause
        if let Some(table) = &self.table {
            query.push_str(&format!(" FROM \"{}\"", table));
        } else {
            // If no table specified, use a placeholder
            query.push_str(" FROM <table>");
        }

        // WHERE clause
        if let Some(where_clause) = self.build_where_clause() {
            query.push_str(&format!(" WHERE {}", where_clause));
        }

        // GROUP BY clause, the window first
        let window = self.window_bin();
        let mut group_by: Vec<String> = Vec::new();
        if window.is_some() {
            group_by.push("1".to_string());
        }
        group_by.extend(self.group_by.iter().cloned());
        if !group_by.is_empty() {
            query.push_str(&format!(" GROUP BY {}", group_by.join(", ")));
        }

        // ORDER BY clause, the windows in time unless said otherwise
        if self.order_by.is_empty() && window.is_some() {
            query.push_str(&format!(" ORDER BY {}", group_by.join(", ")));
        }
        if !self.order_by.is_empty() {
            let order_parts: Vec<String> = self
                .order_by
                .iter()
                .map(|(col, dir)| {
                    let dir_str = match dir {
                        SortDirection::Asc => "ASC",
                        SortDirection::Desc => "DESC",
                    };
                    format!("{} {}", col, dir_str)
                })
                .collect();
            query.push_str(&format!(" ORDER BY {}", order_parts.join(", ")));
        }

        // LIMIT clause
        if let Some(limit) = self.limit {
            query.push_str(&format!(" LIMIT {}", limit));
        }

        // OFFSET clause
        if let Some(offset) = self.offset {
            query.push_str(&format!(" OFFSET {}", offset));
        }

        query
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_simple_select() {
        let query = SqlQueryBuilder::new()
            .measurement("cpu")
            .select_all()
            .build();

        assert_eq!(query, "SELECT * FROM \"cpu\"");
    }

    #[test]
    fn test_select_with_filter() {
        let query = SqlQueryBuilder::new()
            .measurement("cpu")
            .select(vec!["time".to_string(), "usage".to_string()])
            .where_eq("host", "server1")
            .build();

        assert!(query.contains("SELECT time, usage"));
        assert!(query.contains("FROM \"cpu\""));
        assert!(query.contains("WHERE host = 'server1'"));
    }

    #[test]
    fn test_aggregation() {
        let query = SqlQueryBuilder::new()
            .measurement("temperature")
            .avg("value")
            .group_by(vec!["location".to_string()])
            .build();

        assert!(query.contains("AVG(value)"));
        assert!(query.contains("GROUP BY location"));
    }

    #[test]
    fn test_time_range() {
        let query = SqlQueryBuilder::new()
            .measurement("metrics")
            .select_all()
            .time_range(TimeRange::last_hour())
            .build();

        assert!(query.contains("time >= now() - INTERVAL '1 hours'"));
        assert!(query.contains("time <= now()"));
    }

    #[test]
    fn window_aggregation() {
        let query = SqlQueryBuilder::new()
            .measurement("cpu")
            .avg("usage_idle")
            .group_by(vec!["host".to_string()])
            .window_aggregate(Window::every("5m"))
            .build();

        assert!(
            query.starts_with(
                "SELECT DATE_BIN(INTERVAL '5 minutes', time) AS time, host, AVG(usage_idle) FROM \"cpu\""
            ),
            "{query}"
        );
        assert!(
            query.ends_with(" GROUP BY 1, host ORDER BY 1, host"),
            "{query}"
        );

        let query = SqlQueryBuilder::new()
            .measurement("cpu")
            .max("usage_idle")
            .window_aggregate(Window::every("1h30m").with_offset("-15m"))
            .order_by("time", SortDirection::Desc)
            .build();
        assert!(
            query.contains(
                "DATE_BIN(INTERVAL '1 hours 30 minutes', time, TIMESTAMP '1970-01-01T00:00:00Z' - INTERVAL '15 minutes') AS time"
            ),
            "{query}"
        );
        assert!(query.ends_with(" GROUP BY 1 ORDER BY time DESC"), "{query}");

        let query = SqlQueryBuilder::new()
            .measurement("cpu")
            .select_all()
            .window_aggregate(Window::every("5m"))
            .build();
        assert_eq!(query, "SELECT * FROM \"cpu\"", "no aggregation, no window");
    }

    #[test]
    fn test_relative_time() {
        assert_eq!(relative_time("-30m"), "now() - INTERVAL '30 minutes'");
        assert_eq!(
            relative_time("-1h30m"),
            "now() - INTERVAL '1 hours 30 minutes'"
        );
        assert_eq!(relative_time("-1mo"), "now() - INTERVAL '1 months'");
        assert_eq!(relative_time("2d"), "now() + INTERVAL '2 days'");
        assert_eq!(
            relative_time("- INTERVAL '1 hour'"),
            "now() - INTERVAL '1 hour'"
        );
    }
}
