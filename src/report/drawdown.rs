use std::sync::Arc;

use polars::{
    chunked_array::ops::SortMultipleOptions,
    frame::DataFrame,
    prelude::{
        DataType, Expr, Field, IntoLazy, LazyFrame, PlSmallStr, PolarsResult, Schema, SchemaRef,
        col, lit, when,
    },
};
use serde::{Deserialize, Serialize};
use strum::{Display, EnumCount, EnumIter, EnumString, IntoEnumIterator, IntoStaticStr};

use crate::{
    data::domain::utc_datetime_dtype,
    error::{ChapatyError, ChapatyResult},
    report::{
        cumulative_returns::account_value_expr,
        equity_curve::{EquityCurveCol, EquityCurveReport},
        grouped::{GroupedFrameExt, GroupedJournal},
        io::{Report, ReportName, ToSchema, generate_dynamic_base_name},
        journal::{Journal, JournalCol, JournalExprExt},
        polars_ext::{LazyFrameExt, keys_with_default_group, polars_to_chapaty_error},
    },
};

/// Every drawdown of a series of portfolio values, one row each.
///
/// A drawdown starts when the value falls below its high and ends when the
/// value is back at that high.
///
/// Rows are sorted by [`DrawdownCol::DepthPct`], largest first, and ties keep
/// their order in time. [`DrawdownCol::DepthUsd`] is not sorted, so its
/// largest value can be in a later row. Grouped, the group keys come first and
/// each group has its own drawdowns and ranks.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Drawdowns {
    pub df: DataFrame,
}

impl Default for Drawdowns {
    fn default() -> Self {
        let df = DataFrame::empty_with_schema(&Self::to_schema());
        Self { df }
    }
}

impl ReportName for Drawdowns {
    fn base_name(&self) -> String {
        generate_dynamic_base_name(&self.df, "drawdowns")
    }
}

impl Report for Drawdowns {
    fn as_df(&self) -> &DataFrame {
        &self.df
    }

    fn as_df_mut(&mut self) -> &mut DataFrame {
        &mut self.df
    }
}

impl ToSchema for Drawdowns {
    fn to_schema() -> SchemaRef {
        let fields = DrawdownCol::iter()
            .map(|col| {
                let dtype = match col {
                    DrawdownCol::Rank => DataType::UInt64,
                    DrawdownCol::StartTimestamp
                    | DrawdownCol::TroughTimestamp
                    | DrawdownCol::RecoveryTimestamp => utc_datetime_dtype(),
                    DrawdownCol::DepthUsd | DrawdownCol::DepthPct => DataType::Float64,
                    DrawdownCol::DurationDays | DrawdownCol::RecoveryDays => DataType::Int64,
                };
                Field::new(col.into(), dtype)
            })
            .collect::<Vec<_>>();

        Arc::new(Schema::from_iter(fields))
    }
}

/// Temporary columns of the report, never part of its output.
///
/// They start with `_`. The prefix `__` is reserved for group keys, see
/// `GroupCol`.
#[derive(Debug, Clone, Copy, IntoStaticStr)]
#[strum(serialize_all = "snake_case", prefix = "_")]
enum TempCol {
    /// The time of a portfolio value.
    Time,
    /// The `AccountValue`: the portfolio value at [`TempCol::Time`].
    AccountValue,
    /// The time of the first high.
    Start,
    /// The highest value so far.
    Peak,
    /// The time of the value before, or [`TempCol::Start`] for the first one.
    PreviousTime,
    /// The number of the segment within its group. A segment ends with a value
    /// at its high, so it holds at most one drawdown and its recovery.
    Segment,
}

impl From<TempCol> for PlSmallStr {
    fn from(value: TempCol) -> Self {
        <&str>::from(value).into()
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
pub enum DrawdownCol {
    /// The position of the drawdown by [`DrawdownCol::DepthPct`], starting at
    /// 1 for the largest.
    Rank,
    /// The time of the high before the drop.
    StartTimestamp,
    /// The time of the lowest point.
    TroughTimestamp,
    /// The time the value was back at the high. Null if it did not get back.
    RecoveryTimestamp,
    /// The depth in money, positive.
    DepthUsd,
    /// The depth as a share of the high.
    DepthPct,
    /// Whole days from the high to the lowest point.
    DurationDays,
    /// Whole days from the lowest point back to the high.
    RecoveryDays,
}

impl From<DrawdownCol> for PlSmallStr {
    fn from(value: DrawdownCol) -> Self {
        value.as_str().into()
    }
}

impl DrawdownCol {
    #[must_use]
    pub fn name(&self) -> PlSmallStr {
        (*self).into()
    }

    #[must_use]
    pub fn as_str(&self) -> &'static str {
        self.into()
    }
}

/// The drawdowns of the account value at each valuation time of the executed
/// trades, see [`Journal`]. Active trades count with their result at their last
/// valuation.
impl TryFrom<&Journal> for Drawdowns {
    type Error = ChapatyError;

    fn try_from(j: &Journal) -> ChapatyResult<Self> {
        if j.as_df().height() == 0 {
            return Ok(Self::default());
        }

        let capital = j.risk_metrics_config().initial_portfolio_value();
        let df = j
            .as_df()
            .clone()
            .lazy()
            .trade_values(capital, &[])
            .and_then(|values| values.drawdowns(capital, &[]))
            .and_then(LazyFrame::collect)
            .map_err(convert_err)?;

        Ok(Self { df })
    }
}

impl TryFrom<&GroupedJournal<'_>> for Drawdowns {
    type Error = ChapatyError;

    fn try_from(gj: &GroupedJournal) -> ChapatyResult<Self> {
        let capital = gj.source().risk_metrics_config().initial_portfolio_value();
        let group_keys = gj.key_cols();
        let df = gj
            .lazy_with_key_cols()
            .trade_values(capital, &group_keys)
            .and_then(|values| values.drawdowns(capital, &group_keys))
            .and_then(LazyFrame::collect)
            .map_err(convert_err)?;

        Ok(Self { df })
    }
}

/// The drawdowns of an equity curve, open positions included.
impl TryFrom<&EquityCurveReport> for Drawdowns {
    type Error = ChapatyError;

    fn try_from(curve: &EquityCurveReport) -> ChapatyResult<Self> {
        let capital = curve.risk_metrics_config().initial_portfolio_value();
        let timestamp = col(EquityCurveCol::Timestamp);
        let df = curve
            .as_df()
            .clone()
            .lazy()
            .select([
                timestamp.clone().alias(TempCol::Time),
                (lit(f64::from(capital)) + col(EquityCurveCol::PortfolioValue))
                    .alias(TempCol::AccountValue),
                timestamp.first().alias(TempCol::Start),
            ])
            .drawdowns(capital, &[])
            .and_then(LazyFrame::collect)
            .map_err(convert_err)?;

        Ok(Self { df })
    }
}

// ================================================================================================
// Helper
// ================================================================================================

trait DrawdownFrameExt: Sized {
    /// The `AccountValue` at the valuation time of each executed trade, per
    /// group if there are `group_keys`, as the input of [`Self::drawdowns`].
    fn trade_values(self, capital: u32, group_keys: &[Expr]) -> PolarsResult<Self>;

    /// Every drawdown of the portfolio values, per group if there are
    /// `group_keys`, sorted by the group keys, then by
    /// [`DrawdownCol::DepthPct`].
    fn drawdowns(self, capital: u32, group_keys: &[Expr]) -> PolarsResult<Self>;
}

impl DrawdownFrameExt for LazyFrame {
    fn trade_values(self, capital: u32, group_keys: &[Expr]) -> PolarsResult<Self> {
        let keys = keys_with_default_group(group_keys);

        Ok(self
            .filter(col(JournalCol::TradeState).trade_executed())
            .with_default_group()
            .with_columns([
                col(JournalCol::ValuationTimestamp).alias(TempCol::Time),
                account_value_expr(capital)
                    .over(&keys)?
                    .alias(TempCol::AccountValue),
                // The capital is the high since the first entry.
                col(JournalCol::EntryTimestamp)
                    .min()
                    .over(&keys)?
                    .alias(TempCol::Start),
            ]))
    }

    fn drawdowns(self, capital: u32, group_keys: &[Expr]) -> PolarsResult<Self> {
        let keys = keys_with_default_group(group_keys);
        // The highest value so far, but never below the starting capital.
        let high_so_far = col(TempCol::AccountValue).cum_max(false).over(&keys)?;
        let starting_capital = lit(f64::from(capital));
        let peak = when(high_so_far.clone().gt(starting_capital.clone()))
            .then(high_so_far)
            .otherwise(starting_capital)
            .alias(TempCol::Peak);

        // A segment's number counts the earlier values at their peak, so a
        // value that gets back to the peak still belongs to the drawdown it
        // ends.
        let is_at_peak = col(TempCol::AccountValue).gt_eq(col(TempCol::Peak));
        let segment = is_at_peak
            .cast(DataType::UInt32)
            .cum_sum(false)
            .shift(lit(1))
            .fill_null(lit(0))
            .over(&keys)?
            .alias(TempCol::Segment);

        let previous_time = col(TempCol::Time)
            .shift(lit(1))
            .over(&keys)?
            .fill_null(col(TempCol::Start))
            .alias(TempCol::PreviousTime);

        let segmented_values = self
            .with_default_group()
            .with_column(peak)
            // A second step, because the segment reads the peak column.
            .with_columns([segment, previous_time]);

        let segment_keys = keys
            .iter()
            .cloned()
            .chain([col(TempCol::Segment)])
            .collect::<Vec<_>>();

        let drawdowns = segmented_values
            .group_by_stable(segment_keys)
            .agg(drawdown_exprs())
            // A segment that never falls below its high is no drawdown.
            .filter(col(DrawdownCol::DepthUsd).gt(lit(0.0)))
            .with_columns([
                days_between_expr(DrawdownCol::StartTimestamp, DrawdownCol::TroughTimestamp)
                    .alias(DrawdownCol::DurationDays),
                days_between_expr(DrawdownCol::TroughTimestamp, DrawdownCol::RecoveryTimestamp)
                    .alias(DrawdownCol::RecoveryDays),
            ])
            // Stable, so equal percentages keep their order in time.
            .sort_by_exprs(
                [col(DrawdownCol::DepthPct)],
                stable_sort().with_order_descending(true),
            )
            .sort_by_group_keys(group_keys)
            .with_column(
                col(DrawdownCol::DepthPct)
                    .cum_count(false)
                    .over(&keys)?
                    .alias(DrawdownCol::Rank),
            );

        Ok(drawdowns.select_report_cols::<Drawdowns>(group_keys))
    }
}

/// Combines the values of one segment into the start, trough, recovery and
/// depth of its drawdown.
fn drawdown_exprs() -> [Expr; 5] {
    let depth = col(TempCol::Peak) - col(TempCol::AccountValue);
    let max_depth = depth.clone().max();
    let peak = col(TempCol::Peak).first();

    [
        col(TempCol::PreviousTime)
            .first()
            .alias(DrawdownCol::StartTimestamp),
        // The first lowest point, if there are equal ones.
        col(TempCol::Time)
            .filter(depth.eq(max_depth.clone()))
            .first()
            .alias(DrawdownCol::TroughTimestamp),
        col(TempCol::Time)
            .filter(col(TempCol::AccountValue).gt_eq(col(TempCol::Peak)))
            .first()
            .alias(DrawdownCol::RecoveryTimestamp),
        max_depth.clone().alias(DrawdownCol::DepthUsd),
        when(peak.clone().gt(lit(0.0)))
            .then(max_depth / peak)
            .otherwise(lit(0.0))
            .alias(DrawdownCol::DepthPct),
    ]
}

/// The whole days from the time in `from` to the time in `to`, rounded down.
/// Null if one of the times is null, such as without a recovery.
fn days_between_expr(from: DrawdownCol, to: DrawdownCol) -> Expr {
    (col(to) - col(from)).dt().total_days(false)
}

fn stable_sort() -> SortMultipleOptions {
    SortMultipleOptions::default().with_maintain_order(true)
}

fn convert_err(e: polars::error::PolarsError) -> ChapatyError {
    polars_to_chapaty_error("drawdown report", e)
}

#[cfg(test)]
mod tests {
    use chrono::TimeDelta;
    use polars::df;

    use super::*;
    use crate::{
        data::common::RiskMetricsConfig,
        report::{grouped::GroupCol, test_support::load_journal_fixture},
    };

    #[test]
    fn test_drawdowns_have_the_columns_of_their_schema() {
        let filled = load_journal_fixture().drawdowns().unwrap();
        let empty = Journal::default().drawdowns().unwrap();
        let curve = EquityCurveReport::default().drawdowns().unwrap();

        assert_eq!(filled.as_df().schema(), &Drawdowns::to_schema());
        assert_eq!(empty.as_df().schema(), &Drawdowns::to_schema());
        assert_eq!(curve.as_df().schema(), &Drawdowns::to_schema());
        assert_eq!(empty.as_df().height(), 0);
        assert_eq!(filled.base_name(), "drawdowns");
    }

    #[test]
    fn test_grouped_drawdowns_of_empty_journal_keep_their_columns() {
        let filled = load_journal_fixture();
        let empty = Journal::default();
        let keys = [GroupCol::Symbol, GroupCol::ValuationYear];

        let filled = filled.group_by(keys).drawdowns().unwrap();
        let empty = empty.group_by(keys).drawdowns().unwrap();

        assert_eq!(empty.as_df().height(), 0);
        assert_eq!(empty.as_df().schema(), filled.as_df().schema());
    }

    #[test]
    fn test_drawdown_of_overlapping_trades_follows_the_valuation_order() {
        // The trade entered first is valued last, after a losing trade.
        // The time `day` days after the epoch, in the unit of
        // `utc_datetime_dtype`.
        let at = |day: i64| TimeDelta::days(day).num_microseconds().unwrap();
        let trades = df![
            JournalCol::TradeState.as_str() => ["closed", "closed"],
            JournalCol::EntryTimestamp.as_str() => [at(0), at(1)],
            JournalCol::ValuationTimestamp.as_str() => [at(4), at(2)],
            JournalCol::RealizedReturnDollars.as_str() => [500.0, -200.0],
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

        let drawdowns = journal.drawdowns().unwrap();

        let value = |col: DrawdownCol| {
            drawdowns
                .as_df()
                .column(col.as_str())
                .unwrap()
                .cast(&DataType::Int64)
                .unwrap()
                .i64()
                .unwrap()
                .get(0)
        };
        assert_eq!(drawdowns.as_df().height(), 1);
        assert_eq!(value(DrawdownCol::StartTimestamp), Some(at(0)));
        assert_eq!(value(DrawdownCol::TroughTimestamp), Some(at(2)));
        assert_eq!(value(DrawdownCol::RecoveryTimestamp), Some(at(4)));
        assert_eq!(value(DrawdownCol::DepthUsd), Some(200));
        assert_eq!(value(DrawdownCol::DurationDays), Some(2));
        assert_eq!(value(DrawdownCol::RecoveryDays), Some(2));
    }

    #[test]
    fn test_trades_valued_at_the_same_time_cause_no_drawdown() {
        let trades = df![
            JournalCol::TradeState.as_str() => ["closed", "closed"],
            JournalCol::EntryTimestamp.as_str() => [0_i64, 1],
            JournalCol::ValuationTimestamp.as_str() => [2_i64, 2],
            JournalCol::RealizedReturnDollars.as_str() => [500.0, -500.0],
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

        let drawdowns = journal.drawdowns().unwrap();

        assert_eq!(drawdowns.as_df().height(), 0);
    }

    #[test]
    fn test_drawdown_above_the_capital_is_measured_from_the_peak() {
        // From 10,000 to 10,500 and down to 10,300, never below the capital.
        let trades = df![
            JournalCol::TradeState.as_str() => ["closed", "closed"],
            JournalCol::EntryTimestamp.as_str() => [0_i64, 1],
            JournalCol::ValuationTimestamp.as_str() => [2_i64, 3],
            JournalCol::RealizedReturnDollars.as_str() => [500.0, -200.0],
        ]
        .unwrap()
        .lazy()
        .with_columns([
            col(JournalCol::EntryTimestamp).cast(utc_datetime_dtype()),
            col(JournalCol::ValuationTimestamp).cast(utc_datetime_dtype()),
        ])
        .collect()
        .unwrap();
        let journal = Journal::new(&trades, RiskMetricsConfig::new(10_000).unwrap()).unwrap();

        let drawdowns = journal.drawdowns().unwrap();

        let depth = |col: DrawdownCol| {
            drawdowns
                .as_df()
                .column(col.as_str())
                .unwrap()
                .f64()
                .unwrap()
                .get(0)
        };
        assert_eq!(drawdowns.as_df().height(), 1);
        assert_eq!(depth(DrawdownCol::DepthUsd), Some(200.0));
        assert_eq!(depth(DrawdownCol::DepthPct), Some(200.0 / 10_500.0));
    }
}
