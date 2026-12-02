use std::sync::Arc;

use polars::{
    chunked_array::ops::SortMultipleOptions,
    datatypes::{DataType, Field, PlSmallStr},
    frame::DataFrame,
    lazy::frame::IntoLazy,
    prelude::{Expr, LazyFrame, Schema, SchemaRef, col, len},
};
use serde::{Deserialize, Serialize};
use strum::{Display, EnumCount, EnumIter, EnumString, IntoEnumIterator, IntoStaticStr};

use crate::{
    error::{ChapatyError, ChapatyResult},
    report::{
        grouped::{GroupedFrameExt, GroupedJournal},
        io::{Report, ReportName, ToSchema, generate_dynamic_base_name},
        journal::{ExprDefineExt, Journal, JournalCol, JournalExprExt},
        polars_ext::polars_to_chapaty_error,
    },
};

/// The profit and the number of executed trades per valuation month.
///
/// A trade counts in the month of its [`JournalCol::ValuationTimestamp`], in
/// UTC. A value at 00:00 describes everything up to that instant and counts for
/// the date that starts there. So a trade still open at the end of an episode
/// that ends with a month counts in the following month. Active trades count
/// with their result at their last valuation.
///
/// One row per month with an executed trade, oldest first. Grouped, the group
/// keys come first and each group has its own months.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MonthlyReturns {
    pub df: DataFrame,
}

impl Default for MonthlyReturns {
    fn default() -> Self {
        let df = DataFrame::empty_with_schema(&Self::to_schema());
        Self { df }
    }
}

impl ReportName for MonthlyReturns {
    fn base_name(&self) -> String {
        generate_dynamic_base_name(&self.df, "monthly_returns")
    }
}

impl Report for MonthlyReturns {
    fn as_df(&self) -> &DataFrame {
        &self.df
    }

    fn as_df_mut(&mut self) -> &mut DataFrame {
        &mut self.df
    }
}

impl ToSchema for MonthlyReturns {
    fn to_schema() -> SchemaRef {
        let fields = MonthlyReturnCol::iter()
            .map(|col| {
                let dtype = match col {
                    MonthlyReturnCol::Year => DataType::Int32,
                    MonthlyReturnCol::Month | MonthlyReturnCol::TradeCount => DataType::UInt32,
                    MonthlyReturnCol::NetProfit => DataType::Float64,
                };
                Field::new(col.into(), dtype)
            })
            .collect::<Vec<_>>();

        Arc::new(Schema::from_iter(fields))
    }
}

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
pub enum MonthlyReturnCol {
    /// The year the trades were valued, in UTC.
    Year,
    /// The month the trades were valued, 1 to 12.
    Month,
    /// The profit of the trades valued in this month.
    NetProfit,
    /// The number of trades valued in this month.
    TradeCount,
}

impl From<MonthlyReturnCol> for PlSmallStr {
    fn from(value: MonthlyReturnCol) -> Self {
        value.as_str().into()
    }
}

impl MonthlyReturnCol {
    #[must_use]
    pub fn name(&self) -> PlSmallStr {
        (*self).into()
    }

    #[must_use]
    pub fn as_str(&self) -> &'static str {
        self.into()
    }
}

impl TryFrom<&Journal> for MonthlyReturns {
    type Error = ChapatyError;

    fn try_from(j: &Journal) -> ChapatyResult<Self> {
        if j.as_df().height() == 0 {
            return Ok(Self::default());
        }

        let df = j
            .as_df()
            .clone()
            .lazy()
            .returns_per_month(&[])
            .collect()
            .map_err(convert_err)?;

        Ok(Self { df })
    }
}

impl TryFrom<&GroupedJournal<'_>> for MonthlyReturns {
    type Error = ChapatyError;

    fn try_from(gj: &GroupedJournal) -> ChapatyResult<Self> {
        let df = gj
            .lazy_with_key_cols()
            .returns_per_month(&gj.key_cols())
            .collect()
            .map_err(convert_err)?;

        Ok(Self { df })
    }
}

// ================================================================================================
// Helper
// ================================================================================================

trait MonthlyReturnFrameExt: Sized {
    /// Adds up the executed trades per valuation month, and per group if there
    /// are `group_keys`. Rows are sorted by the group keys, then by month.
    fn returns_per_month(self, group_keys: &[Expr]) -> Self;
}

impl MonthlyReturnFrameExt for LazyFrame {
    fn returns_per_month(self, group_keys: &[Expr]) -> Self {
        let valuation = col(JournalCol::ValuationTimestamp);
        let year = valuation
            .clone()
            .dt()
            .year()
            .define_as(MonthlyReturnCol::Year, DataType::Int32);
        let month = valuation
            .dt()
            .month()
            .define_as(MonthlyReturnCol::Month, DataType::UInt32);
        let keys = group_keys
            .iter()
            .cloned()
            .chain([year, month])
            .collect::<Vec<_>>();

        self.filter(col(JournalCol::TradeState).trade_executed())
            .group_by_stable(keys)
            .agg([
                col(JournalCol::RealizedReturnDollars)
                    .sum()
                    .define_as(MonthlyReturnCol::NetProfit, DataType::Float64),
                len().define_as(MonthlyReturnCol::TradeCount, DataType::UInt32),
            ])
            .sort_by_exprs(
                [col(MonthlyReturnCol::Year), col(MonthlyReturnCol::Month)],
                stable_sort(),
            )
            .sort_by_group_keys(group_keys)
    }
}

fn stable_sort() -> SortMultipleOptions {
    SortMultipleOptions::default().with_maintain_order(true)
}

fn convert_err(e: polars::error::PolarsError) -> ChapatyError {
    polars_to_chapaty_error("monthly return report", e)
}

#[cfg(test)]
mod tests {
    use chrono::DateTime;
    use polars::df;

    use super::*;
    use crate::{
        data::{common::RiskMetricsConfig, domain::utc_datetime_dtype},
        report::{grouped::GroupCol, test_support::load_journal_fixture},
    };

    #[test]
    fn test_monthly_returns_have_the_columns_of_their_schema() {
        let filled = load_journal_fixture().monthly_returns().unwrap();
        let empty = Journal::default().monthly_returns().unwrap();

        assert_eq!(filled.as_df().schema(), &MonthlyReturns::to_schema());
        assert_eq!(empty.as_df().schema(), &MonthlyReturns::to_schema());
        assert_eq!(empty.as_df().height(), 0);
        assert_eq!(filled.base_name(), "monthly_returns");
    }

    #[test]
    fn test_grouped_monthly_returns_of_empty_journal_keep_their_columns() {
        let filled = load_journal_fixture();
        let empty = Journal::default();
        let keys = [GroupCol::Symbol, GroupCol::ValuationYear];

        let filled = filled.group_by(keys).monthly_returns().unwrap();
        let empty = empty.group_by(keys).monthly_returns().unwrap();

        assert_eq!(empty.as_df().height(), 0);
        assert_eq!(empty.as_df().schema(), filled.as_df().schema());
    }

    /// Chapaty's accounting model, not a bug: a result counts in the calendar
    /// month of its valuation timestamp, so 00:00 on the first belongs to the
    /// month that starts there. A trade still open at the end of an episode
    /// that ends with a month counts in the following month. The `Valuation*`
    /// group keys follow the same rule, so both always agree.
    ///
    /// Do not shift timestamps or use right-closed windows to move it back.
    #[test]
    fn test_accounting_model_midnight_counts_for_the_month_that_starts() {
        // The last instant of a year, then a closed and an open trade at the
        // midnight that ends it.
        let valuations = [
            "2025-12-31T23:59:59.999999Z",
            "2026-01-01T00:00:00Z",
            "2026-01-01T00:00:00Z",
        ]
        .map(|time| {
            DateTime::parse_from_rfc3339(time)
                .unwrap()
                .timestamp_micros()
        });
        let trades = df![
            JournalCol::TradeState.as_str() => ["closed", "closed", "active"],
            JournalCol::EntryTimestamp.as_str() => valuations,
            JournalCol::ValuationTimestamp.as_str() => valuations,
            JournalCol::RealizedReturnDollars.as_str() => [1.0, 2.0, 4.0],
        ]
        .unwrap()
        .lazy()
        .with_columns([
            col(JournalCol::EntryTimestamp).cast(utc_datetime_dtype()),
            col(JournalCol::ValuationTimestamp).cast(utc_datetime_dtype()),
        ])
        .collect()
        .unwrap();
        let journal = Journal::new(&trades, RiskMetricsConfig::default()).unwrap();

        let returns = journal.monthly_returns().unwrap();
        let by_year = journal
            .group_by([GroupCol::ValuationYear])
            .monthly_returns()
            .unwrap();

        let expected = df![
            MonthlyReturnCol::Year.as_str() => [2025, 2026],
            MonthlyReturnCol::Month.as_str() => [12_u32, 1],
            MonthlyReturnCol::NetProfit.as_str() => [1.0, 6.0],
            MonthlyReturnCol::TradeCount.as_str() => [1_u32, 2],
        ]
        .unwrap();
        assert_eq!(returns.as_df(), &expected);
        assert_eq!(
            by_year
                .as_df()
                .column(GroupCol::ValuationYear.as_str())
                .unwrap(),
            &by_year
                .as_df()
                .column(MonthlyReturnCol::Year.as_str())
                .unwrap()
                .clone()
                .with_name(GroupCol::ValuationYear.into()),
        );
    }
}
