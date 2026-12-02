use std::sync::Arc;

use polars::{
    frame::DataFrame,
    prelude::{
        DataType, ExplodeOptions, Expr, Field, IntoLazy, LazyFrame, PlSmallStr, Schema, SchemaRef,
        col, cols, len, lit,
    },
};
use serde::{Deserialize, Serialize};
use strum::{Display, EnumCount, EnumIter, EnumString, IntoEnumIterator, IntoStaticStr};

use crate::{
    error::{ChapatyError, ChapatyResult},
    gym::trading::StateKind,
    report::{
        grouped::{GroupedFrameExt, GroupedJournal},
        io::{Report, ReportName, ToSchema, generate_dynamic_base_name},
        journal::{Journal, JournalCol, JournalExprExt},
        polars_ext::{ExprExt, LazyFrameExt, keys_with_default_group, polars_to_chapaty_error},
    },
};

/// A histogram of the realized profit of the closed trades, in dollars.
///
/// One row per bin, from low to high profit. The bins are Polars' histogram:
/// 20 bins of equal width from the smallest to the largest profit. Each bin
/// includes its upper edge, and the first one its lower edge too. A bin can
/// hold both wins and losses.
///
/// | `breakpoint` | `category`         | `count` |
/// |-------------:|--------------------|--------:|
/// |       -100.0 | `[-200.0, -100.0]` |       1 |
/// |          0.0 | `(-100.0, 0.0]`    |       4 |
/// |        100.0 | `(0.0, 100.0]`     |       6 |
///
/// Outliers are left out of the bins: about the worst and the best 2% of the
/// trades, rounded down to whole trades, so that up to 50 trades none is left
/// out.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReturnHistogram {
    pub df: DataFrame,
}

impl Default for ReturnHistogram {
    fn default() -> Self {
        let df = DataFrame::empty_with_schema(&Self::to_schema());
        Self { df }
    }
}

impl ReportName for ReturnHistogram {
    fn base_name(&self) -> String {
        generate_dynamic_base_name(&self.df, "return_histogram")
    }
}

impl Report for ReturnHistogram {
    fn as_df(&self) -> &DataFrame {
        &self.df
    }

    fn as_df_mut(&mut self) -> &mut DataFrame {
        &mut self.df
    }
}

impl ToSchema for ReturnHistogram {
    fn to_schema() -> SchemaRef {
        let fields = ReturnHistogramCol::iter()
            .map(|col| {
                let dtype = match col {
                    ReturnHistogramCol::Category => DataType::String,
                    ReturnHistogramCol::Count | ReturnHistogramCol::TotalTradeCount => {
                        DataType::UInt32
                    }
                    ReturnHistogramCol::Breakpoint
                    | ReturnHistogramCol::WinRate
                    | ReturnHistogramCol::AverageReturn
                    | ReturnHistogramCol::MedianReturn => DataType::Float64,
                };
                Field::new(col.into(), dtype)
            })
            .collect::<Vec<_>>();

        Arc::new(Schema::from_iter(fields))
    }
}

/// The number of bins of every histogram.
const BIN_COUNT: usize = 20;
/// The share of trades trimmed from each tail of a histogram.
const TRIM_PROPORTION: f64 = 0.02;
/// The temporary column that holds the bins of a group.
const HISTOGRAM: &str = "_histogram";

#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Hash,
    Serialize,
    Deserialize,
    EnumString,
    Display,
    PartialOrd,
    Ord,
    EnumIter,
    IntoStaticStr,
    EnumCount,
)]
#[strum(serialize_all = "snake_case")]
pub enum ReturnHistogramCol {
    /// The upper edge of the bin, included.
    Breakpoint,
    /// The range of the bin as text, such as `(-100.0, 0.0]`.
    Category,
    /// The number of trades in the bin.
    Count,
    /// The number of closed trades, outliers included. The same in every row
    /// of a group.
    TotalTradeCount,
    /// The share of closed trades with a profit. The same in every row of a
    /// group.
    WinRate,
    /// The average profit per closed trade. The same in every row of a group.
    AverageReturn,
    /// The median profit per closed trade. The same in every row of a group.
    MedianReturn,
}

impl From<ReturnHistogramCol> for PlSmallStr {
    fn from(value: ReturnHistogramCol) -> Self {
        value.as_str().into()
    }
}

impl ReturnHistogramCol {
    #[must_use]
    pub fn name(&self) -> PlSmallStr {
        (*self).into()
    }

    #[must_use]
    pub fn as_str(&self) -> &'static str {
        self.into()
    }
}

impl TryFrom<&Journal> for ReturnHistogram {
    type Error = ChapatyError;

    fn try_from(j: &Journal) -> ChapatyResult<Self> {
        if j.as_df().height() == 0 {
            return Ok(Self::default());
        }

        let df = j
            .as_df()
            .clone()
            .lazy()
            .histogram(&[])
            .collect()
            .map_err(convert_err)?;

        Ok(Self { df })
    }
}

impl TryFrom<&GroupedJournal<'_>> for ReturnHistogram {
    type Error = ChapatyError;

    fn try_from(gj: &GroupedJournal) -> ChapatyResult<Self> {
        let df = gj
            .lazy_with_key_cols()
            .histogram(&gj.key_cols())
            .collect()
            .map_err(convert_err)?;

        Ok(Self { df })
    }
}

// ================================================================================================
// Helper
// ================================================================================================

trait HistogramFrameExt: Sized {
    /// The histogram of the closed trades, per group if there are
    /// `group_keys`, sorted by the group keys, then by bin.
    fn histogram(self, group_keys: &[Expr]) -> Self;
}

impl HistogramFrameExt for LazyFrame {
    fn histogram(self, group_keys: &[Expr]) -> Self {
        let returns = col(JournalCol::RealizedReturnDollars);
        self.with_default_group()
            .filter(
                col(JournalCol::TradeState)
                    .trade_in_state(StateKind::Closed)
                    .and(returns.clone().is_not_null()),
            )
            .group_by_stable(keys_with_default_group(group_keys))
            .agg([
                returns
                    .clone()
                    .trim_tails(TRIM_PROPORTION)
                    .hist(None, Some(BIN_COUNT), true, true)
                    .alias(HISTOGRAM),
                len().alias(ReturnHistogramCol::TotalTradeCount),
                returns
                    .clone()
                    .gt(lit(0.0))
                    .mean()
                    .alias(ReturnHistogramCol::WinRate),
                returns
                    .clone()
                    .mean()
                    .alias(ReturnHistogramCol::AverageReturn),
                returns.median().alias(ReturnHistogramCol::MedianReturn),
            ])
            // One row per bin, with the fields of the histogram as columns.
            .explode(
                cols([HISTOGRAM]),
                ExplodeOptions {
                    empty_as_null: false,
                    keep_nulls: false,
                },
            )
            .unnest(cols([HISTOGRAM]), None)
            .sort_by_group_keys(group_keys)
            .select_report_cols::<ReturnHistogram>(group_keys)
    }
}

fn convert_err(e: polars::error::PolarsError) -> ChapatyError {
    polars_to_chapaty_error("return histogram report", e)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::report::{grouped::GroupCol, test_support::load_journal_fixture};

    #[test]
    fn test_histogram_has_the_columns_of_its_schema() {
        let filled = load_journal_fixture().return_histogram().unwrap();
        let empty = Journal::default().return_histogram().unwrap();

        assert_eq!(filled.as_df().schema(), &ReturnHistogram::to_schema());
        assert_eq!(empty.as_df().schema(), &ReturnHistogram::to_schema());
        assert_eq!(empty.as_df().height(), 0);
        assert_eq!(filled.base_name(), "return_histogram");
    }

    #[test]
    fn test_grouped_histogram_of_empty_journal_keeps_its_columns() {
        let filled = load_journal_fixture();
        let empty = Journal::default();
        let keys = [GroupCol::Symbol, GroupCol::ValuationYear];

        let filled = filled.group_by(keys).return_histogram().unwrap();
        let empty = empty.group_by(keys).return_histogram().unwrap();

        assert_eq!(empty.as_df().height(), 0);
        assert_eq!(empty.as_df().schema(), filled.as_df().schema());
    }
}
