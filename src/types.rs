use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InfluxVersion {
    V2,
    V3,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Measurement {
    pub name: String,
    pub tags: Vec<String>,
    pub fields: Vec<FieldSchema>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FieldSchema {
    pub name: String,
    pub data_type: FieldType,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum FieldType {
    Float,
    Integer,
    UInteger,
    String,
    Boolean,
    Timestamp,
}

#[derive(Debug, Clone)]
pub struct TimeRange {
    pub start: TimeRangeBound,
    pub stop: TimeRangeBound,
}

#[derive(Debug, Clone)]
pub enum TimeRangeBound {
    Absolute(DateTime<Utc>),
    Relative(String), // e.g., "-1h", "-30d"
    Now,
}

impl TimeRange {
    pub fn last_hour() -> Self {
        Self {
            start: TimeRangeBound::Relative("-1h".to_string()),
            stop: TimeRangeBound::Now,
        }
    }

    pub fn last_day() -> Self {
        Self {
            start: TimeRangeBound::Relative("-1d".to_string()),
            stop: TimeRangeBound::Now,
        }
    }

    pub fn last_week() -> Self {
        Self {
            start: TimeRangeBound::Relative("-7d".to_string()),
            stop: TimeRangeBound::Now,
        }
    }

    pub fn absolute(start: DateTime<Utc>, stop: DateTime<Utc>) -> Self {
        Self {
            start: TimeRangeBound::Absolute(start),
            stop: TimeRangeBound::Absolute(stop),
        }
    }

    pub fn relative(duration: impl Into<String>) -> Self {
        Self {
            start: TimeRangeBound::Relative(duration.into()),
            stop: TimeRangeBound::Now,
        }
    }
}

/// Aggregation functions
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum AggregateFunction {
    Mean,
    Median,
    Sum,
    Count,
    Min,
    Max,
    First,
    Last,
    StdDev,
    Percentile,
}

/// Window duration for aggregations
#[derive(Debug, Clone)]
pub struct Window {
    pub every: String,          // e.g., "1m", "5m", "1h"
    pub period: Option<String>, // Optional period
    pub offset: Option<String>, // Optional offset
}

impl Window {
    pub fn every(duration: impl Into<String>) -> Self {
        Self {
            every: duration.into(),
            period: None,
            offset: None,
        }
    }

    pub fn with_period(mut self, period: impl Into<String>) -> Self {
        self.period = Some(period.into());
        self
    }

    pub fn with_offset(mut self, offset: impl Into<String>) -> Self {
        self.offset = Some(offset.into());
        self
    }
}

/// Pagination configuration
#[derive(Debug, Clone)]
pub struct PaginationConfig {
    pub page_size: usize,
    pub max_pages: Option<usize>,
}

impl Default for PaginationConfig {
    fn default() -> Self {
        Self {
            page_size: 1000,
            max_pages: None,
        }
    }
}

impl PaginationConfig {
    pub fn new(page_size: usize) -> Self {
        Self {
            page_size,
            max_pages: None,
        }
    }

    pub fn with_max_pages(mut self, max_pages: usize) -> Self {
        self.max_pages = Some(max_pages);
        self
    }
}

/// Query result metadata
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QueryMetadata {
    pub rows_returned: usize,
    pub execution_time_ms: Option<u64>,
    pub has_more: bool,
}

/// Filter operators
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FilterOp {
    Equal,
    NotEqual,
    GreaterThan,
    LessThan,
    GreaterThanOrEqual,
    LessThanOrEqual,
    Regex,
    NotRegex,
}

impl FilterOp {
    pub fn as_flux(&self) -> &str {
        match self {
            FilterOp::Equal => "==",
            FilterOp::NotEqual => "!=",
            FilterOp::GreaterThan => ">",
            FilterOp::LessThan => "<",
            FilterOp::GreaterThanOrEqual => ">=",
            FilterOp::LessThanOrEqual => "<=",
            FilterOp::Regex => "=~",
            FilterOp::NotRegex => "!~",
        }
    }

    pub fn as_sql(&self) -> &str {
        match self {
            FilterOp::Equal => "=",
            FilterOp::NotEqual => "!=",
            FilterOp::GreaterThan => ">",
            FilterOp::LessThan => "<",
            FilterOp::GreaterThanOrEqual => ">=",
            FilterOp::LessThanOrEqual => "<=",
            FilterOp::Regex => "~",
            FilterOp::NotRegex => "!~",
        }
    }
}

/// Sort direction
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SortDirection {
    Asc,
    Desc,
}
