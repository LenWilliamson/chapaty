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

/// The profit and the number of executed trades per valuation day.
///
/// A trade counts on the date of its [`JournalCol::ValuationTimestamp`], in
/// UTC. A value at 00:00 describes everything up to that instant and counts for
/// the date that starts there. So a trade still open at the end of a daily
/// episode counts on the following day. Active trades count with their result
/// at their last valuation.
///
/// One row per day with an executed trade, oldest first. Grouped, the group
/// keys come first and each group has its own days.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DailyReturns {
    pub df: DataFrame,
}

impl Default for DailyReturns {
    fn default() -> Self {
        let df = DataFrame::empty_with_schema(&Self::to_schema());
        Self { df }
    }
}

impl ReportName for DailyReturns {
    fn base_name(&self) -> String {
        generate_dynamic_base_name(&self.df, "daily_returns")
    }
}

impl Report for DailyReturns {
    fn as_df(&self) -> &DataFrame {
        &self.df
    }

    fn as_df_mut(&mut self) -> &mut DataFrame {
        &mut self.df
    }
}

impl ToSchema for DailyReturns {
    fn to_schema() -> SchemaRef {
        let fields = DailyReturnCol::iter()
            .map(|col| {
                let dtype = match col {
                    DailyReturnCol::Date => DataType::Date,
                    DailyReturnCol::NetProfit => DataType::Float64,
                    DailyReturnCol::TradeCount => DataType::UInt32,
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
pub enum DailyReturnCol {
    /// The day the trades were valued, in UTC.
    Date,
    /// The profit of the trades valued on this day.
    NetProfit,
    /// The number of trades valued on this day.
    TradeCount,
}

impl From<DailyReturnCol> for PlSmallStr {
    fn from(value: DailyReturnCol) -> Self {
        value.as_str().into()
    }
}

impl DailyReturnCol {
    #[must_use]
    pub fn name(&self) -> PlSmallStr {
        (*self).into()
    }

    #[must_use]
    pub fn as_str(&self) -> &'static str {
        self.into()
    }
}

impl TryFrom<&Journal> for DailyReturns {
    type Error = ChapatyError;

    fn try_from(j: &Journal) -> ChapatyResult<Self> {
        if j.as_df().height() == 0 {
            return Ok(Self::default());
        }

        let df = j
            .as_df()
            .clone()
            .lazy()
            .returns_per_day(&[])
            .collect()
            .map_err(convert_err)?;

        Ok(Self { df })
    }
}

impl TryFrom<&GroupedJournal<'_>> for DailyReturns {
    type Error = ChapatyError;

    fn try_from(gj: &GroupedJournal) -> ChapatyResult<Self> {
        let df = gj
            .lazy_with_key_cols()
            .returns_per_day(&gj.key_cols())
            .collect()
            .map_err(convert_err)?;

        Ok(Self { df })
    }
}

// ================================================================================================
// Helper
// ================================================================================================

trait DailyReturnFrameExt: Sized {
    /// Adds up the executed trades per valuation day, and per group if there
    /// are `group_keys`. Rows are sorted by the group keys, then by day.
    fn returns_per_day(self, group_keys: &[Expr]) -> Self;
}

impl DailyReturnFrameExt for LazyFrame {
    fn returns_per_day(self, group_keys: &[Expr]) -> Self {
        let day = col(JournalCol::ValuationTimestamp)
            .dt()
            .date()
            .alias(DailyReturnCol::Date);
        let keys = group_keys.iter().cloned().chain([day]).collect::<Vec<_>>();

        self.filter(col(JournalCol::TradeState).trade_executed())
            .group_by_stable(keys)
            .agg([
                col(JournalCol::RealizedReturnDollars)
                    .sum()
                    .define_as(DailyReturnCol::NetProfit, DataType::Float64),
                len().define_as(DailyReturnCol::TradeCount, DataType::UInt32),
            ])
            .sort_by_exprs([col(DailyReturnCol::Date)], stable_sort())
            .sort_by_group_keys(group_keys)
    }
}

fn stable_sort() -> SortMultipleOptions {
    SortMultipleOptions::default().with_maintain_order(true)
}

fn convert_err(e: polars::error::PolarsError) -> ChapatyError {
    polars_to_chapaty_error("daily return report", e)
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
    fn test_daily_returns_have_the_columns_of_their_schema() {
        let filled = load_journal_fixture().daily_returns().unwrap();
        let empty = Journal::default().daily_returns().unwrap();

        assert_eq!(filled.as_df().schema(), &DailyReturns::to_schema());
        assert_eq!(empty.as_df().schema(), &DailyReturns::to_schema());
        assert_eq!(empty.as_df().height(), 0);
        assert_eq!(filled.base_name(), "daily_returns");
    }

    #[test]
    fn test_grouped_daily_returns_of_empty_journal_keep_their_columns() {
        let filled = load_journal_fixture();
        let empty = Journal::default();
        let keys = [GroupCol::Symbol, GroupCol::ValuationYear];

        let filled = filled.group_by(keys).daily_returns().unwrap();
        let empty = empty.group_by(keys).daily_returns().unwrap();

        assert_eq!(empty.as_df().height(), 0);
        assert_eq!(empty.as_df().schema(), filled.as_df().schema());
    }

    /// Chapaty's accounting model, not a bug: a result counts on the calendar
    /// date of its valuation timestamp, so 00:00 belongs to the day that
    /// starts there. A trade still open at the end of a daily episode is valued
    /// at that midnight and counts on the following day.
    ///
    /// Do not shift timestamps or use right-closed windows to move it back.
    /// `EquityCurveReport::into_eod` answers another question: it picks the
    /// value at the end of a day and keeps its timestamp.
    #[test]
    fn test_accounting_model_midnight_counts_for_the_day_that_starts() {
        // The last instant of a day, then a closed and an open trade at the
        // midnight that ends it.
        let valuations = [
            "2026-01-05T23:59:59.999999Z",
            "2026-01-06T00:00:00Z",
            "2026-01-06T00:00:00Z",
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

        let returns = journal.daily_returns().unwrap();

        let expected = df![
            DailyReturnCol::Date.as_str() => ["2026-01-05", "2026-01-06"],
            DailyReturnCol::NetProfit.as_str() => [1.0, 6.0],
            DailyReturnCol::TradeCount.as_str() => [1_u32, 2],
        ]
        .unwrap()
        .lazy()
        .with_column(col(DailyReturnCol::Date).cast(DataType::Date))
        .collect()
        .unwrap();
        assert_eq!(returns.as_df(), &expected);
    }
}
