use polars::prelude::{
    Column, DataFrame, DataType, Expr, Field, IntoColumn, IntoSeries, JsonFormat, JsonWriter,
    LazyFrame, PolarsResult, QuantileMethod, SchemaRef, SerWriter, StringChunked, TimeUnit, col,
    lit, when,
};
use serde_json::Value;

use crate::error::{ChapatyError, ChapatyResult, DataError, IoError};

/// A column with the same value in every row, so all rows form one group.
/// Grouping, joins and window functions then always have a key, with or
/// without group keys.
///
/// Temporary columns start with `_`. The prefix `__` is reserved for group
/// keys.
pub(super) const DEFAULT_GROUP_COL: &str = "_default_group";

#[expect(
    clippy::needless_pass_by_value,
    reason = "error-mapping helper consumes the owned error to convert it into a ChapatyError"
)]
pub(super) fn polars_to_chapaty_error(report: &str, e: polars::error::PolarsError) -> ChapatyError {
    ChapatyError::Data(DataError::DataFrame(format!(
        "Error while building {report} from journal DataFrame: {e}"
    )))
}

/// The group keys followed by [`DEFAULT_GROUP_COL`].
pub(super) fn keys_with_default_group(group_keys: &[Expr]) -> Vec<Expr> {
    group_keys
        .iter()
        .cloned()
        .chain([col(DEFAULT_GROUP_COL)])
        .collect()
}

pub trait ExprExt {
    /// Safely divides two expressions, protecting against division-by-zero.
    ///
    /// If the denominator is zero, returns `fallback` (default:
    /// `f64::INFINITY`).
    ///
    /// # Parameters
    /// - `numerator`: The `Expr` for the numerator.
    /// - `denominator`: The `Expr` for the denominator.
    /// - `fallback`: Optional fallback expression to use if denominator == 0.
    ///   If `None`, defaults to `lit(f64::INFINITY)`.
    fn safe_div(self, other: Expr, fallback: Option<f64>) -> Expr;

    /// Formats a Duration column into a human-readable string (e.g., "2h 30m").
    /// Returns null if the duration is negative or null.
    fn human_duration(self) -> Expr;

    /// Trims both tails: removes about the lowest and the highest `proportion`
    /// of the values, such as `0.02` for 2% per side.
    ///
    /// The number of values removed per side is rounded down, so a few values
    /// stay complete. `proportion` must be below `0.5`.
    fn trim_tails(self, proportion: f64) -> Expr;
}

impl ExprExt for Expr {
    fn safe_div(self, other: Expr, fallback: Option<f64>) -> Expr {
        let fallback_val = fallback.unwrap_or(f64::INFINITY);
        when(other.clone().eq(lit(0.0)))
            .then(lit(fallback_val))
            .otherwise(self / other)
    }

    fn human_duration(self) -> Expr {
        self.map(fmt_duration_udf, |_, _| {
            Ok(Field {
                name: "tmp".into(),
                dtype: DataType::String,
            })
        })
    }

    fn trim_tails(self, proportion: f64) -> Expr {
        // `Lower` and `Higher` round towards keeping a value.
        let low = self
            .clone()
            .quantile(lit(proportion), QuantileMethod::Lower);
        let high = self
            .clone()
            .quantile(lit(1.0 - proportion), QuantileMethod::Higher);

        self.clone()
            .filter(self.clone().gt_eq(low).and(self.lt_eq(high)))
    }
}

pub trait DataFrameExt {
    /// Converts each `DataFrame` row into a JSON object map.
    ///
    /// # Errors
    /// Returns an error if intermediate serialization or JSON parsing fails.
    fn to_json_rows(&self) -> ChapatyResult<Vec<serde_json::Map<String, Value>>>;
}

impl DataFrameExt for DataFrame {
    fn to_json_rows(&self) -> ChapatyResult<Vec<serde_json::Map<String, Value>>> {
        let height = self.height();
        if height == 0 {
            return Ok(Vec::new());
        }

        // 1. Pre-allocate buffer (Heuristic: approx 2^6 bytes per row)
        let estimated_row_size = self.width() * (1 << 6);
        let mut buf = Vec::with_capacity(height * estimated_row_size);

        // 2. Serialize to memory
        JsonWriter::new(&mut buf)
            .with_json_format(JsonFormat::Json)
            .finish(&mut self.clone())
            .map_err(|e| DataError::DataFrame(e.to_string()))?;

        // 3. Parse back to Value
        let json_val: Value = serde_json::from_slice(&buf).map_err(IoError::Json)?;

        // 4. Transform to Vec<Map> with exact capacity
        match json_val {
            Value::Array(rows) => {
                // We know exactly how many rows we have
                let mut out_vec = Vec::with_capacity(rows.len());

                for v in rows {
                    if let Value::Object(map) = v {
                        out_vec.push(map);
                    }
                }
                Ok(out_vec)
            }
            _ => {
                Err(DataError::DataFrame("Polars JSON output was not an array".to_string()).into())
            }
        }
    }
}

pub trait LazyFrameExt {
    #[must_use]
    fn with_human_durations(self, schema: SchemaRef) -> Self;

    /// Adds [`DEFAULT_GROUP_COL`].
    #[must_use]
    fn with_default_group(self) -> Self;
}

impl LazyFrameExt for LazyFrame {
    fn with_human_durations(self, schema: SchemaRef) -> Self {
        let duration_exprs = schema
            .iter()
            .filter_map(|(name, dtype)| {
                if matches!(dtype, DataType::Duration(_)) {
                    Some(col(name.as_str()).human_duration().alias(name.as_str()))
                } else {
                    None
                }
            })
            .collect::<Vec<_>>();

        if duration_exprs.is_empty() {
            return self;
        }

        self.with_columns(duration_exprs)
    }

    fn with_default_group(self) -> Self {
        self.with_column(lit(true).alias(DEFAULT_GROUP_COL))
    }
}

// ================================================================================================
// Helper Functions
// ================================================================================================

#[expect(
    clippy::needless_pass_by_value,
    reason = "Polars elementwise UDF signature requires taking the Column by value"
)]
fn fmt_duration_udf(c: Column) -> PolarsResult<Column> {
    let ca = c.duration()?;
    let unit = ca.time_unit();

    let out = ca
        .physical()
        .iter()
        .map(|opt_val| {
            opt_val.and_then(|v| {
                let val = u64::try_from(v).ok()?;
                let duration = match unit {
                    TimeUnit::Microseconds => std::time::Duration::from_micros(val),
                    TimeUnit::Milliseconds => std::time::Duration::from_millis(val),
                    TimeUnit::Nanoseconds => std::time::Duration::from_nanos(val),
                };
                Some(humantime::format_duration(duration).to_string())
            })
        })
        .collect::<StringChunked>()
        .into_series()
        .into_column();
    Ok(out)
}

#[cfg(test)]
mod tests {
    use polars::{df, prelude::IntoLazy};

    use super::*;

    fn trimmed(count: i32, proportion: f64) -> Vec<i32> {
        // Largest first, so the order of the values is checked too.
        let values = (1..=count).rev().collect::<Vec<_>>();
        df!["values" => values]
            .unwrap()
            .lazy()
            .select([col("values").trim_tails(proportion)])
            .collect()
            .unwrap()
            .column("values")
            .unwrap()
            .i32()
            .unwrap()
            .into_no_null_iter()
            .collect()
    }

    #[test]
    fn test_trim_tails_removes_the_same_share_from_both_ends() {
        assert_eq!(trimmed(101, 0.02), (3..=99).rev().collect::<Vec<_>>());
    }

    #[test]
    fn test_trim_tails_rounds_towards_keeping_values() {
        // 2% of the 49 steps between 50 values is less than one value.
        assert_eq!(trimmed(50, 0.02).len(), 50);
        assert_eq!(trimmed(51, 0.02).len(), 49);
    }
}
