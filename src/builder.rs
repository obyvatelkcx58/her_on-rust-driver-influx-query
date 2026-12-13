use crate::TimeRange;

/// Query builder trait - allows building queries in a version-agnostic way
pub trait QueryBuilder {
    type Output;

    fn measurement(self, name: impl Into<String>) -> Self;
    fn time_range(self, range: TimeRange) -> Self;
    fn build(self) -> Self::Output;
}
