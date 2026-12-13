use crate::{QueryBuilder, types::*};

/// Flux query builder for InfluxDB v2
#[derive(Debug, Clone)]
pub struct FluxQueryBuilder {
    bucket: String,
    measurement: Option<String>,
    time_range: Option<TimeRange>,
    filters: Vec<FluxFilter>,
    aggregations: Vec<FluxAggregation>,
    pivot: bool,
    group_by: Vec<String>,
    window: Option<Window>,
    limit: Option<usize>,
    sort: Option<(String, SortDirection)>,
}

#[derive(Debug, Clone)]
pub struct FluxFilter {
    pub field: String,
    pub op: FilterOp,
    pub value: String,
}

#[derive(Debug, Clone)]
pub struct FluxAggregation {
    pub function: AggregateFunction,
    pub column: Option<String>,
}

impl FluxQueryBuilder {
    pub fn new(bucket: impl Into<String>) -> Self {
        Self {
            bucket: bucket.into(),
            measurement: None,
            time_range: None,
            filters: Vec::new(),
            aggregations: Vec::new(),
            pivot: false,
            group_by: Vec::new(),
            window: None,
            limit: None,
            sort: None,
        }
    }

    /// A condition on a column. `_value` is compared as a number or a boolean when `value` is one; `=~` and `!~`
    /// take a regular expression.
    pub fn filter(
        mut self,
        field: impl Into<String>,
        op: FilterOp,
        value: impl Into<String>,
    ) -> Self {
        self.filters.push(FluxFilter {
            field: field.into(),
            op,
            value: value.into(),
        });
        self
    }

    pub fn filter_measurement(self, measurement: impl Into<String>) -> Self {
        self.filter("_measurement", FilterOp::Equal, measurement)
    }

    pub fn filter_field(self, field: impl Into<String>) -> Self {
        self.filter("_field", FilterOp::Equal, field)
    }

    pub fn aggregate(mut self, function: AggregateFunction) -> Self {
        self.aggregations.push(FluxAggregation {
            function,
            column: None,
        });
        self
    }

    pub fn aggregate_column(
        mut self,
        function: AggregateFunction,
        column: impl Into<String>,
    ) -> Self {
        self.aggregations.push(FluxAggregation {
            function,
            column: Some(column.into()),
        });
        self
    }

    pub fn mean(self) -> Self {
        self.aggregate(AggregateFunction::Mean)
    }

    pub fn sum(self) -> Self {
        self.aggregate(AggregateFunction::Sum)
    }

    pub fn count(self) -> Self {
        self.aggregate(AggregateFunction::Count)
    }

    pub fn min(self) -> Self {
        self.aggregate(AggregateFunction::Min)
    }

    pub fn max(self) -> Self {
        self.aggregate(AggregateFunction::Max)
    }

    /// Aggregates each window of time with the first aggregation, `mean` without one; the other aggregations
    /// follow over the windows.
    pub fn window_aggregate(mut self, window: Window) -> Self {
        self.window = Some(window);
        self
    }

    /// One row per time with the fields as columns, as a struct of a measurement has them: `pivot()` of `_field`
    /// over `_time`, after the aggregations. The rows need `_time`: raw rows, `min`, `max`, `first`, `last` and
    /// windows have it, `mean` without a window has not.
    pub fn pivot(mut self) -> Self {
        self.pivot = true;
        self
    }

    pub fn group_by(mut self, columns: Vec<String>) -> Self {
        self.group_by = columns;
        self
    }

    pub fn limit(mut self, limit: usize) -> Self {
        self.limit = Some(limit);
        self
    }

    pub fn sort(mut self, column: impl Into<String>, direction: SortDirection) -> Self {
        self.sort = Some((column.into(), direction));
        self
    }

    fn build_time_range(&self) -> String {
        match &self.time_range {
            Some(range) => {
                let start = match &range.start {
                    TimeRangeBound::Absolute(dt) => format!("time(v: \"{}\")", dt.to_rfc3339()),
                    TimeRangeBound::Relative(dur) => dur.clone(),
                    TimeRangeBound::Now => "now()".to_string(),
                };
                let stop = match &range.stop {
                    TimeRangeBound::Absolute(dt) => format!("time(v: \"{}\")", dt.to_rfc3339()),
                    TimeRangeBound::Relative(dur) => dur.clone(),
                    TimeRangeBound::Now => "now()".to_string(),
                };
                format!("range(start: {}, stop: {})", start, stop)
            }
            None => "range(start: -1h)".to_string(),
        }
    }

    fn build_filters(&self) -> Vec<String> {
        let measurement = self.measurement.as_ref().map(|name| FluxFilter {
            field: "_measurement".to_string(),
            op: FilterOp::Equal,
            value: name.clone(),
        });
        measurement
            .iter()
            .chain(&self.filters)
            .map(flux_filter)
            .collect()
    }

    fn build_window(&self, window: &Window) -> String {
        let aggregation = self.aggregations.first();
        let function = aggregation.map_or("mean", |agg| flux_function(agg.function));
        let column = aggregation
            .and_then(|agg| agg.column.as_ref())
            .map(|column| format!(", column: {}", flux_string(column)))
            .unwrap_or_default();
        let period = window
            .period
            .as_ref()
            .map(|p| format!(", period: {}", p))
            .unwrap_or_default();
        let offset = window
            .offset
            .as_ref()
            .map(|o| format!(", offset: {}", o))
            .unwrap_or_default();
        format!(
            "aggregateWindow(every: {}{}{}, fn: {}{})",
            window.every, period, offset, function, column
        )
    }

    fn build_aggregations(&self) -> Vec<String> {
        self.aggregations
            .iter()
            .map(|agg| {
                let func = flux_function(agg.function);
                if let Some(col) = &agg.column {
                    format!("{}(column: {})", func, flux_string(col))
                } else {
                    format!("{}()", func)
                }
            })
            .collect()
    }
}

fn flux_function(function: AggregateFunction) -> &'static str {
    match function {
        AggregateFunction::Mean => "mean",
        AggregateFunction::Median => "median",
        AggregateFunction::Sum => "sum",
        AggregateFunction::Count => "count",
        AggregateFunction::Min => "min",
        AggregateFunction::Max => "max",
        AggregateFunction::First => "first",
        AggregateFunction::Last => "last",
        AggregateFunction::StdDev => "stddev",
        AggregateFunction::Percentile => "percentile",
    }
}

/// `filter()` of one condition: the tags, `_field` and `_measurement` are strings, `_value` may be a number or a
/// boolean too.
fn flux_filter(filter: &FluxFilter) -> String {
    let value = match filter.op {
        FilterOp::Regex | FilterOp::NotRegex => format!("/{}/", filter.value.replace('/', "\\/")),
        _ if filter.field == "_value" && is_flux_scalar(&filter.value) => filter.value.clone(),
        _ => flux_string(&filter.value),
    };
    format!(
        "filter(fn: (r) => {} {} {})",
        flux_column(&filter.field),
        filter.op.as_flux(),
        value
    )
}

/// `true`, `false` or a number as Flux writes it (`42`, `-1.5`: no exponent).
fn is_flux_scalar(value: &str) -> bool {
    let number = value.strip_prefix('-').unwrap_or(value);
    let (integer, fraction) = number.split_once('.').unwrap_or((number, "0"));
    let digits = |part: &str| !part.is_empty() && part.bytes().all(|byte| byte.is_ascii_digit());
    value == "true" || value == "false" || (digits(integer) && digits(fraction))
}

/// The keywords of Flux that cannot follow `r.`
const FLUX_KEYWORDS: [&str; 12] = [
    "and", "builtin", "else", "exists", "if", "import", "not", "option", "or", "package", "return",
    "then",
];

/// The column `name` of the row `r`: `r.name`, or `r["name"]` when `name` is not an identifier of Flux.
fn flux_column(name: &str) -> String {
    let mut chars = name.chars();
    let identifier = chars
        .next()
        .is_some_and(|first| first == '_' || first.is_ascii_alphabetic())
        && chars.all(|c| c == '_' || c.is_ascii_alphanumeric())
        && !FLUX_KEYWORDS.contains(&name);
    if identifier {
        format!("r.{}", name)
    } else {
        format!("r[{}]", flux_string(name))
    }
}

/// `value` as a string literal of Flux.
pub(crate) fn flux_string(value: &str) -> String {
    let escaped = value
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace("${", "\\${");
    format!("\"{}\"", escaped)
}

impl QueryBuilder for FluxQueryBuilder {
    type Output = String;

    fn measurement(mut self, name: impl Into<String>) -> Self {
        self.measurement = Some(name.into());
        self
    }

    fn time_range(mut self, range: TimeRange) -> Self {
        self.time_range = Some(range);
        self
    }

    fn build(self) -> String {
        let mut query = format!("from(bucket: {})", flux_string(&self.bucket));

        // Time range
        query.push_str(&format!("\n  |> {}", self.build_time_range()));

        // Filters
        for filter in self.build_filters() {
            query.push_str(&format!("\n  |> {}", filter));
        }

        // Aggregations, the first one of each window when there are windows
        let mut aggregations = self.build_aggregations().into_iter();
        if let Some(window) = &self.window {
            query.push_str(&format!("\n  |> {}", self.build_window(window)));
            aggregations.next();
        }
        for agg in aggregations {
            query.push_str(&format!("\n  |> {}", agg));
        }

        if self.pivot {
            query.push_str(
                "\n  |> pivot(rowKey: [\"_time\"], columnKey: [\"_field\"], valueColumn: \"_value\")",
            );
        }

        // Group by
        if !self.group_by.is_empty() {
            let columns = self
                .group_by
                .iter()
                .map(|c| flux_string(c))
                .collect::<Vec<_>>()
                .join(", ");
            query.push_str(&format!("\n  |> group(columns: [{}])", columns));
        }

        // Sort
        if let Some((col, dir)) = &self.sort {
            let desc = matches!(dir, SortDirection::Desc);
            query.push_str(&format!(
                "\n  |> sort(columns: [{}], desc: {})",
                flux_string(col),
                desc
            ));
        }

        // Limit
        if let Some(limit) = self.limit {
            query.push_str(&format!("\n  |> limit(n: {})", limit));
        }

        query
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_simple_query() {
        let query = FluxQueryBuilder::new("my-bucket")
            .time_range(TimeRange::last_hour())
            .filter_measurement("cpu")
            .filter_field("usage_idle")
            .mean()
            .build();

        assert!(query.contains("from(bucket: \"my-bucket\")"));
        assert!(query.contains("range(start: -1h"));
        assert!(query.contains("filter(fn: (r) => r._measurement == \"cpu\")"));
        assert!(query.contains("mean()"));
    }

    #[test]
    fn test_window_aggregation() {
        let query = FluxQueryBuilder::new("my-bucket")
            .time_range(TimeRange::last_day())
            .filter_measurement("temperature")
            .window_aggregate(Window::every("1h"))
            .mean()
            .build();

        assert!(query.contains("aggregateWindow(every: 1h, fn: mean)"));
        assert!(!query.contains("|> mean()"), "{query}");

        let query = FluxQueryBuilder::new("b")
            .window_aggregate(Window::every("5m").with_offset("1m"))
            .aggregate_column(AggregateFunction::Max, "temperature")
            .count()
            .build();
        assert!(query.contains(
            "|> aggregateWindow(every: 5m, offset: 1m, fn: max, column: \"temperature\")\n  |> count()"
        ));

        let query = FluxQueryBuilder::new("b")
            .window_aggregate(Window::every("1h"))
            .build();
        assert!(query.contains("aggregateWindow(every: 1h, fn: mean)"));
    }

    #[test]
    fn pivot_comes_after_the_aggregations() {
        let query = FluxQueryBuilder::new("b")
            .filter_measurement("cpu")
            .max()
            .pivot()
            .group_by(vec!["host".to_string()])
            .sort("_time", SortDirection::Desc)
            .limit(5)
            .build();

        let position = |step: &str| {
            query
                .find(step)
                .unwrap_or_else(|| panic!("{step} in {query}"))
        };
        assert!(
            position("|> max()")
                < position("|> pivot(rowKey: [\"_time\"], columnKey: [\"_field\"]")
        );
        assert!(position("|> pivot(") < position("|> group(columns: [\"host\"])"));
        assert!(position("|> group(") < position("|> sort(columns: [\"_time\"], desc: true)"));
        assert!(position("|> sort(") < position("|> limit(n: 5)"));
    }

    #[test]
    fn measurement_is_a_filter() {
        let query = FluxQueryBuilder::new("b").measurement("cpu").build();
        assert!(query.contains("|> filter(fn: (r) => r._measurement == \"cpu\")"));
    }

    #[test]
    fn strings_are_escaped() {
        let query = FluxQueryBuilder::new("my\"bucket")
            .filter("host", FilterOp::Equal, r#"a"b\c ${x}"#)
            .build();

        assert!(query.contains(r#"from(bucket: "my\"bucket")"#), "{query}");
        assert!(query.contains(r#"r.host == "a\"b\\c \${x}""#), "{query}");
    }

    #[test]
    fn columns_that_are_no_identifiers() {
        let query = FluxQueryBuilder::new("b")
            .filter("my-tag", FilterOp::Equal, "x")
            .filter("or", FilterOp::Equal, "y")
            .filter("test", FilterOp::Equal, "z")
            .build();

        assert!(query.contains(r#"r["my-tag"] == "x""#), "{query}");
        assert!(query.contains(r#"r["or"] == "y""#), "{query}");
        assert!(query.contains(r#"r.test == "z""#), "{query}");
    }

    #[test]
    fn value_may_be_a_number_or_a_boolean() {
        let query = FluxQueryBuilder::new("b")
            .filter("_value", FilterOp::GreaterThan, "50")
            .filter("_value", FilterOp::LessThan, "-1.5")
            .filter("_value", FilterOp::Equal, "true")
            .filter("_value", FilterOp::NotEqual, "1e5")
            .filter("host", FilterOp::Equal, "1")
            .build();

        assert!(query.contains("r._value > 50)"), "{query}");
        assert!(query.contains("r._value < -1.5)"), "{query}");
        assert!(query.contains("r._value == true)"), "{query}");
        assert!(query.contains("r._value != \"1e5\")"), "{query}");
        assert!(query.contains("r.host == \"1\")"), "{query}");
    }

    #[test]
    fn regex_is_a_regular_expression() {
        let query = FluxQueryBuilder::new("b")
            .filter("host", FilterOp::Regex, "^server/[12]$")
            .filter("host", FilterOp::NotRegex, "3$")
            .build();

        assert!(query.contains(r"r.host =~ /^server\/[12]$/)"), "{query}");
        assert!(query.contains("r.host !~ /3$/)"), "{query}");
    }
}
